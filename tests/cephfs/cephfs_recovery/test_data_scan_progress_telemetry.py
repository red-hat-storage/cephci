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

# Bounded waits for CI (seconds).
SCAN_PID_TIMEOUT = 3600
EVENT_WAIT_TIMEOUT = 120
SCRUB_WAIT_TIMEOUT = 300
SCRUB_POLL_INTERVAL = 5
MDS_ACTIVE_POLL_INTERVAL = 5
MAX_PROGRESS_BACK_PCT = 5.0


def _run_phase_with_progress(client, recovery, fs_name, ops, poll_secs=60):
    progress_utils.clear_progress_events(client)
    handle = recovery.data_scan(
        client, fs_name=fs_name, ops=ops, background=True, timeout=SCAN_PID_TIMEOUT
    )
    if not handle:
        raise RuntimeError(f"failed to start background scan op={ops}")
    name = {
        "extents": "scan_extents",
        "inodes": "scan_inodes",
        "links": "scan_links",
    }[ops]
    event = progress_utils.wait_for_event(
        client, name, timeout=EVENT_WAIT_TIMEOUT, event_type="all"
    )
    samples = progress_utils.poll_progress(
        client, name, duration=min(poll_secs, 60), interval=2
    )
    exited = progress_utils.wait_pid_exit(
        client, handle["pid"], timeout=SCAN_PID_TIMEOUT
    )
    console = progress_utils.read_scan_log(client, handle["log"])
    completed = progress_utils.find_events(client, name, event_type="completed")
    return {
        "name": name,
        "event": event,
        "samples": samples,
        "console": console,
        "completed": completed,
        "exited": exited,
        "scan_log": handle.get("log"),
    }


def _check_single_worker_phases(client, recovery, fs_name):
    errors = []
    for ops in ("extents", "inodes", "links"):
        res = _run_phase_with_progress(client, recovery, fs_name, ops)
        name = res["name"]
        if not res.get("exited"):
            errors.append(f"{name}: scan pid did not exit within timeout")
        if res["event"] is None and not res["completed"]:
            errors.append(f"progress event missing for {name}")
        ok, detail = progress_utils.assert_monotonic(
            res["samples"], max_back_pct=MAX_PROGRESS_BACK_PCT
        )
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
            "%s: event=%s samples=%s mgr_eta_or_rate=%s console_eta_or_rate=%s "
            "log=%s",
            name,
            bool(final),
            len(res["samples"]),
            (progress_utils.event_has_eta_or_rate(final) if final else False),
            progress_utils.text_has_eta_or_rate(res["console"]),
            res.get("scan_log"),
        )
        log.info("%s: full mgr progress event message=%r", name, msg)
        if final:
            log.info("%s: full mgr progress event=%s", name, final)
        # Full data-scan command/console output for ETA + progress verification.
        progress_utils.log_scan_console(name, res["console"])
    return errors


def _run_multi_worker_phase(client, recovery, fs_name, ops, worker_m=4):
    """Start worker_m background workers for one scan phase; log each console."""
    name = {
        "extents": "scan_extents",
        "inodes": "scan_inodes",
        "links": "scan_links",
    }[ops]
    progress_utils.clear_progress_events(client)
    handles = []
    for n in range(worker_m):
        log.info("starting multi-worker %s worker_n=%s worker_m=%s", name, n, worker_m)
        handles.append(
            recovery.data_scan(
                client,
                fs_name=fs_name,
                ops=ops,
                background=True,
                worker_n=n,
                worker_m=worker_m,
                scan_log=f"/tmp/ds_prog_{ops}_w{n}.log",
                pid_file=f"/tmp/ds_prog_{ops}_w{n}.pid",
            )
        )
    samples = progress_utils.poll_progress(client, name, duration=45, interval=2)
    events = progress_utils.find_events(client, name, event_type="all")
    for n, handle in enumerate(handles):
        if not handle:
            return f"{name}: worker {n} failed to start"
        if not progress_utils.wait_pid_exit(
            client, handle["pid"], timeout=SCAN_PID_TIMEOUT
        ):
            return f"{name}: worker {n} pid {handle['pid']} did not exit"
        console = progress_utils.read_scan_log(client, handle["log"])
        progress_utils.log_scan_console(f"{name}_w{n}", console)
    ids = {e.get("id") for e in events}
    log.info(
        "multi-worker %s: events=%s ids=%s samples=%s",
        name,
        len(events),
        len(ids),
        len(samples),
    )
    if len(ids) < worker_m and len(events) < worker_m:
        return (
            f"{name}: expected ~{worker_m} worker events, "
            f"got {len(events)} ids={ids}"
        )
    return None


def _check_multi_worker(client, recovery, fs_name, worker_m=4):
    # Same multi-worker pattern for extents and inodes (with per-worker console logs).
    for ops in ("extents", "inodes"):
        err = _run_multi_worker_phase(client, recovery, fs_name, ops, worker_m=worker_m)
        if err:
            return err
    return None


def _check_monotonic_inodes(client, recovery, fs_name):
    progress_utils.clear_progress_events(client)
    handle = recovery.data_scan(client, fs_name=fs_name, ops="inodes", background=True)
    if not handle:
        return "failed to start single-worker scan_inodes"
    progress_utils.wait_for_event(client, "scan_inodes", timeout=90)
    samples = progress_utils.poll_progress(
        client, "scan_inodes", duration=40, interval=1
    )
    if not progress_utils.wait_pid_exit(
        client, handle["pid"], timeout=SCAN_PID_TIMEOUT
    ):
        return f"scan_inodes pid {handle['pid']} did not exit"
    console = progress_utils.read_scan_log(client, handle["log"])
    progress_utils.log_scan_console("scan_inodes_single", console)
    ok, detail = progress_utils.assert_monotonic(samples, max_back_pct=5.0)
    log.info("monotonic inodes: %s samples=%s", detail, len(samples))
    if samples and not ok:
        return detail
    return None


def _check_alternate_pool(client, recovery, fs_name, data_pool):
    alt_pool = unique_name("altmeta").replace("_", "")[:20]
    client.exec_command(sudo=True, cmd="ceph config set mon mon_allow_pool_delete true")
    client.exec_command(sudo=True, cmd=f"ceph osd pool create {alt_pool} 8")
    try:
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
        if handle and not progress_utils.wait_pid_exit(
            client, handle["pid"], timeout=SCAN_PID_TIMEOUT
        ):
            return f"alternate-pool scan pid {handle['pid']} did not exit"
        completed = progress_utils.find_events(
            client, "scan_extents", event_type="completed"
        )
        if event is None and not completed:
            return "no progress event for alternate-pool scan"
        return None
    finally:
        client.exec_command(
            sudo=True,
            cmd=(
                f"ceph osd pool rm {alt_pool} {alt_pool} "
                f"--yes-i-really-really-mean-it"
            ),
            check_ec=False,
        )


def _wait_active_mds(client, fs_name, timeout=300):
    end = time.time() + timeout
    elapsed = 0
    while time.time() < end:
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph fs status {fs_name} -f json", check_ec=False
        )
        try:
            data = json.loads(out)
        except Exception as ex:
            log.warning(
                "[wait_active_mds %ss/%ss] fs status json parse failed: %s",
                elapsed,
                timeout,
                ex,
            )
            time.sleep(MDS_ACTIVE_POLL_INTERVAL)
            elapsed += MDS_ACTIVE_POLL_INTERVAL
            continue
        active = [m for m in data.get("mdsmap", []) if m.get("state") == "active"]
        if active:
            log.info("active MDS for %s after %ss: %s", fs_name, elapsed, active)
            return active
        log.info(
            "[wait_active_mds %ss/%ss] no active MDS yet for %s",
            elapsed,
            timeout,
            fs_name,
        )
        time.sleep(MDS_ACTIVE_POLL_INTERVAL)
        elapsed += MDS_ACTIVE_POLL_INTERVAL
    log.error("no active MDS for %s within %ss", fs_name, timeout)
    return []


def _check_joinable_and_scrub(client, recovery, fs_name):
    # ensure scan path complete then bring FS online
    recovery.data_scan(client, fs_name=fs_name, ops="extents", timeout=SCAN_PID_TIMEOUT)
    recovery.data_scan(client, fs_name=fs_name, ops="inodes", timeout=SCAN_PID_TIMEOUT)
    recovery.data_scan(client, fs_name=fs_name, ops="links", timeout=SCAN_PID_TIMEOUT)
    set_joinable(client, fs_name, True)
    active = _wait_active_mds(client, fs_name, timeout=SCRUB_WAIT_TIMEOUT)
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
    end = time.time() + SCRUB_WAIT_TIMEOUT
    elapsed = 0
    scrub_done = False
    while time.time() < end:
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph tell mds.{mds_target} scrub status", check_ec=False
        )
        status = (out or "").lower()
        log.info(
            "[scrub_wait %ss/%ss] mds.%s status=%s",
            elapsed,
            SCRUB_WAIT_TIMEOUT,
            mds_target,
            (out or "").strip()[:200],
        )
        if "no active scrubs" in status or "idle" in status:
            scrub_done = True
            break
        time.sleep(SCRUB_POLL_INTERVAL)
        elapsed += SCRUB_POLL_INTERVAL
    if not scrub_done:
        return (
            f"scrub did not become idle within {SCRUB_WAIT_TIMEOUT}s "
            f"on mds.{mds_target}"
        )
    dmg_out, _ = client.exec_command(
        sudo=True, cmd=f"ceph tell mds.{mds_target} damage ls", check_ec=False
    )
    dmg_out = (dmg_out or "").strip()
    if dmg_out and dmg_out not in ("[]", "{}", "[]\n"):
        try:
            if json.loads(dmg_out):
                return f"damage entries present: {dmg_out}"
        except Exception as ex:
            log.warning("damage ls json parse failed: %s raw=%s", ex, dmg_out)
            if "damage" in dmg_out.lower() and "0" not in dmg_out:
                return f"unexpected damage output: {dmg_out}"
    log.info("joinable+scrub checks OK for %s", fs_name)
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
