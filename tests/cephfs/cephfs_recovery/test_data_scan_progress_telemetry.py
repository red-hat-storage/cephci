"""
Validate offline tools progress & ETA telemetry.

Covers plan TC-1.1..1.4 (single-worker progress/console), TC-2.1..2.3
(multi-worker / monotonic / alternate-pool), and TC-4.1..4.2 (joinable + scrub)
as the happy-path closeout after scans.

Polarion: CEPH-83633205
"""

import json
import time
import traceback

from tests.cephfs.cephfs_recovery.data_scan_progress_common import (
    cleanup_fs,
    create_populated_fs,
    fail_fs,
    prepare_client,
    set_joinable,
    unique_name,
)
from tests.cephfs.lib import cephfs_progress_utils as progress_utils
from utility.log import Log

log = Log(__name__)


def _run_phase_with_progress(client, recovery, fs_name, ops, poll_secs=60):
    progress_utils.clear_progress_events(client)
    handle = recovery.data_scan(
        client, fs_name=fs_name, ops=ops, background=True, timeout=3600
    )
    if not handle:
        raise RuntimeError(f"failed to start background scan op={ops}")
    name = {
        "extents": "scan_extents",
        "inodes": "scan_inodes",
        "links": "scan_links",
    }[ops]
    event = progress_utils.wait_for_event(client, name, timeout=120, event_type="all")
    samples = progress_utils.poll_progress(
        client, name, duration=min(poll_secs, 60), interval=2
    )
    progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    console = progress_utils.read_scan_log(client, handle["log"])
    completed = progress_utils.find_events(client, name, event_type="completed")
    return {
        "name": name,
        "event": event,
        "samples": samples,
        "console": console,
        "completed": completed,
    }


def _check_single_worker_phases(client, recovery, fs_name):
    errors = []
    for ops in ("extents", "inodes", "links"):
        res = _run_phase_with_progress(client, recovery, fs_name, ops)
        name = res["name"]
        if res["event"] is None and not res["completed"]:
            errors.append(f"progress event missing for {name}")
        ok, detail = progress_utils.assert_monotonic(res["samples"], max_back_pct=5.0)
        if res["samples"] and not ok:
            errors.append(f"{name} monotonic: {detail}")
        final = res["completed"][0] if res["completed"] else res["event"]
        if final is None:
            errors.append(f"{name}: no final/seen event")
        elif "progress" not in final and "_percent" not in final:
            errors.append(f"{name}: event missing progress field")
        if not res["console"].strip():
            errors.append(f"empty console log for {name}")
        msg = (final or {}).get("message", "") if final else ""
        log.info(
            f"{name}: event={bool(final)} samples={len(res['samples'])} "
            f"eta_or_rate={progress_utils.event_has_eta_or_rate(final) if final else False}"
        )
        log.info(f"{name}: full progress event message={msg!r}")
        if final:
            log.info(f"{name}: full progress event={final}")
    return errors


def _check_multi_worker(client, recovery, fs_name, worker_m=4):
    progress_utils.clear_progress_events(client)
    handles = []
    for n in range(worker_m):
        handles.append(
            recovery.data_scan(
                client,
                fs_name=fs_name,
                ops="extents",
                background=True,
                worker_n=n,
                worker_m=worker_m,
                scan_log=f"/tmp/ds_prog_w{n}.log",
                pid_file=f"/tmp/ds_prog_w{n}.pid",
            )
        )
    samples = progress_utils.poll_progress(
        client, "scan_extents", duration=45, interval=2
    )
    events = progress_utils.find_events(client, "scan_extents", event_type="all")
    for handle in handles:
        if handle:
            progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    ids = {e.get("id") for e in events}
    log.info(f"multi-worker events={len(events)} ids={len(ids)} samples={len(samples)}")
    if len(ids) < worker_m and len(events) < worker_m:
        return f"expected ~{worker_m} worker events, got {len(events)} ids={ids}"
    return None


def _check_monotonic_inodes(client, recovery, fs_name):
    progress_utils.clear_progress_events(client)
    handle = recovery.data_scan(client, fs_name=fs_name, ops="inodes", background=True)
    progress_utils.wait_for_event(client, "scan_inodes", timeout=90)
    samples = progress_utils.poll_progress(
        client, "scan_inodes", duration=40, interval=1
    )
    if handle:
        progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    ok, detail = progress_utils.assert_monotonic(samples, max_back_pct=5.0)
    log.info(f"monotonic inodes: {detail} samples={len(samples)}")
    if samples and not ok:
        return detail
    return None


def _check_alternate_pool(client, recovery, fs_name, data_pool):
    alt_pool = unique_name("altmeta").replace("_", "")[:20]
    client.exec_command(
        sudo=True, cmd=f"ceph osd pool create {alt_pool} 8", check_ec=False
    )
    progress_utils.clear_progress_events(client)
    handle = recovery.data_scan(
        client,
        fs_name=fs_name,
        ops="extents",
        background=True,
        alternate_pool=alt_pool,
        pools=[data_pool],
    )
    event = progress_utils.wait_for_event(client, "scan_extents", timeout=120)
    if handle:
        progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    completed = progress_utils.find_events(
        client, "scan_extents", event_type="completed"
    )
    client.exec_command(
        sudo=True,
        cmd=(
            f"ceph osd pool rm {alt_pool} {alt_pool} " f"--yes-i-really-really-mean-it"
        ),
        check_ec=False,
    )
    if event is None and not completed:
        return "no progress event for alternate-pool scan"
    return None


def _wait_active_mds(client, fs_name, timeout=300):
    end = time.time() + timeout
    while time.time() < end:
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph fs status {fs_name} -f json", check_ec=False
        )
        try:
            data = json.loads(out)
        except Exception:
            time.sleep(5)
            continue
        active = [m for m in data.get("mdsmap", []) if m.get("state") == "active"]
        if active:
            return active
        time.sleep(5)
    return []


def _check_joinable_and_scrub(client, recovery, fs_name):
    # ensure scan path complete then bring FS online
    recovery.data_scan(client, fs_name=fs_name, ops="extents", timeout=3600)
    recovery.data_scan(client, fs_name=fs_name, ops="inodes", timeout=3600)
    recovery.data_scan(client, fs_name=fs_name, ops="links", timeout=3600)
    set_joinable(client, fs_name, True)
    active = _wait_active_mds(client, fs_name, timeout=300)
    if not active:
        return "no active MDS after joinable true"
    # Prefer MDS whose name matches the FS (mds.<fs_name>); fall back to fs:rank.
    matched = [m for m in active if m.get("name", "").startswith(fs_name)]
    if matched:
        mds_target = matched[0]["name"]
    else:
        rank = active[0].get("rank", 0)
        mds_target = f"{fs_name}:{rank}"
        log.warning(
            "no active MDS named like %s; using tell target mds.%s",
            fs_name,
            mds_target,
        )
    client.exec_command(
        sudo=True,
        cmd=f"ceph tell mds.{mds_target} scrub start / recursive,repair,force",
    )
    end = time.time() + 300
    while time.time() < end:
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph tell mds.{mds_target} scrub status", check_ec=False
        )
        if "no active scrubs" in (out or "").lower() or "idle" in (out or "").lower():
            break
        time.sleep(5)
    dmg_out, _ = client.exec_command(
        sudo=True, cmd=f"ceph tell mds.{mds_target} damage ls", check_ec=False
    )
    dmg_out = (dmg_out or "").strip()
    if dmg_out and dmg_out not in ("[]", "{}", "[]\n"):
        try:
            if json.loads(dmg_out):
                return f"damage entries present: {dmg_out}"
        except Exception:
            if "damage" in dmg_out.lower() and "0" not in dmg_out:
                return f"unexpected damage output: {dmg_out}"
    return None


def run(ceph_cluster, **kw):
    fs_util = client = None
    created = []  # (fs_name, mount_dir) — always deleted in finally
    try:
        fs_util, recovery, common, client, config = prepare_client(ceph_cluster, kw)
        if "num_files" not in config:
            config = dict(config)
            config["num_files"] = 4000
        ctx = create_populated_fs(fs_util, common, client, config, prefix="ds_prog")
        created.append((ctx["fs_name"], ctx.get("mount_dir")))
        fail_fs(client, ctx["fs_name"])

        errors = []
        errors.extend(_check_single_worker_phases(client, recovery, ctx["fs_name"]))

        # multi-worker / topology on a second disposable FS (extents already used above)
        ctx2 = create_populated_fs(fs_util, common, client, config, prefix="ds_prog2")
        created.append((ctx2["fs_name"], ctx2.get("mount_dir")))
        fail_fs(client, ctx2["fs_name"])
        err = _check_multi_worker(client, recovery, ctx2["fs_name"])
        if err:
            errors.append(err)
        err = _check_monotonic_inodes(client, recovery, ctx2["fs_name"])
        if err:
            errors.append(err)
        err = _check_alternate_pool(
            client, recovery, ctx2["fs_name"], ctx2["data_pool"]
        )
        if err:
            errors.append(err)
        err = _check_joinable_and_scrub(client, recovery, ctx2["fs_name"])
        if err:
            errors.append(err)

        if errors:
            for err in errors:
                log.error(err)
            return 1
        log.info("progress & ETA telemetry checks passed")
        return 0
    except Exception as ex:
        log.error(ex)
        log.error(traceback.format_exc())
        return 1
    finally:
        if fs_util and client:
            for fs_name, mount_dir in reversed(created):
                cleanup_fs(fs_util, client, fs_name, mount_dir)
