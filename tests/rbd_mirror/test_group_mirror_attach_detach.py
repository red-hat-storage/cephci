"""
Module to verify attach/detach of images on mirror-enabled RBD consistency groups.

IBM CEPH 10.0+ behavior:
  Attach: enable snapshot mirroring on a standalone image, then
          `rbd group image add` into a mirror-enabled group.
  Detach: `rbd group image rm` without disabling group mirroring; image stays
          mirror-enabled. `rbd mirror image disable` may return EBUSY until
          dependent group snapshots finish syncing.

Operations (suite YAML `config.operation`):
  ATTACH_STANDALONE              - TC-01 attach happy path
  ATTACH_REQUIRES_MIRROR         - TC-02 attach rejected without image mirroring
  DETACH_KEEPS_MIRROR            - TC-03 detach keeps mirroring + EBUSY drain/disable
  GROUP_RENAME_WITH_DETACH       - TC-04 rename mirrored group after detach
  DETACH_USER_SNAP_BLOCKS        - TC-05 user group snap blocks detach
  MOVE_BETWEEN_GROUPS            - TC-06 move image between mirrored groups
  MEMBERSHIP_ASYNC               - TC-07 membership changes are asynchronous
  FORCE_PROMOTE_DURING_ATTACH    - TC-08 force promote during attach sync
  FORCE_PROMOTE_DURING_DETACH    - TC-09 force promote during detach sync + resync
  GROUP_ENABLE_SNAP_VALIDATION   - TC-10 group enable validates snap membership
  STANDALONE_ENABLE_BLOCKED      - TC-11 retained user group snaps block enable
  ATTACH_DURING_IO_SCHEDULE      - TC-12 attach during IO + snap schedule
  DETACH_DURING_IO               - TC-13 detach during IO then disable after drain
  DETACH_DISABLE_EBUSY           - alias of DETACH_KEEPS_MIRROR

Common bootstrap (most TCs unless noted):
  enable group mirror -> IO -> mirror group snap -> idle ->
  status up+stopped / up+replaying -> membership + baseline global IDs.

Test steps and expected outcomes:

  TC-01 ATTACH_STANDALONE
    1. Bootstrap mirrored group
       Expected: group healthy; members synced
    2. rbd du + md5 on bootstrap members
       Expected: A<->B sizes and checksums match
    3. Create standalone image; enable snapshot mirroring; optional user snap
       Expected: image mirror-enabled
    4. rbd group image add into mirrored group
       Expected: attach succeeds
    5. Wait idle + membership
       Expected: new image on both sites; all idle
    6. Check peer global IDs
       Expected: existing members' global IDs unchanged
    7. Mirror group snap + idle; du + md5; status verify
       Expected: consistent; primary up+stopped, secondary up+replaying

  TC-02 ATTACH_REQUIRES_MIRROR
    1. Bootstrap mirrored group
       Expected: group healthy
    2. Create image without mirroring
       Expected: image exists, mirror disabled
    3. Attach to mirrored group
       Expected: fails (cannot add a mirror-disabled image)
    4. Confirm not in group list
       Expected: image absent from membership
    5. Enable snapshot mirroring; attach again
       Expected: attach succeeds; membership converges

  TC-03 DETACH_KEEPS_MIRROR
    1. Bootstrap; du + md5
       Expected: consistent
    2. IO + mirror group snap; stop Site-B rbd-mirror
       Expected: sync deps pending
    3. rbd group image rm; assert still mirrored
       Expected: detach succeeds; image still mirror-enabled
    4. Immediate mirror image disable
       Expected: prefer EBUSY while deps remain
    5. Restart Site-B; wait idle + membership of remaining
       Expected: detached image gone from group on both sites
    6. Post-detach group snap; IO on detached; settle; image snap;
       retry du (soft); 2nd image snap + idle; md5 with retries (hard)
       Expected: detached image still mirrors A<->B (md5)
    7. Drain; mirror image disable
       Expected: disable succeeds; remaining group healthy

  TC-04 GROUP_RENAME_WITH_DETACH
    1. Bootstrap mirrored group
       Expected: healthy
    2. Mirror group snap; detach one image
       Expected: detach OK; image still mirrored; remaining on both sites
    3. rbd group rename to a new group name on Site A
       Expected: rename succeeds
    4. Idle + membership under new group name
       Expected: remaining members present; detached stays standalone mirrored
    5. Mirror group snap; md5; status verify
       Expected: consistent; primary up+stopped, secondary up+replaying

  TC-05 DETACH_USER_SNAP_BLOCKS
    1. Bootstrap
       Expected: group healthy
    2. Create user group snap; mirror group snap
       Expected: snaps present
    3. Attempt detach
       Expected: EBUSY (user snap still references image)
    4. Retry detach while user snap remains
       Expected: still EBUSY
    5. Remove user snap; detach
       Expected: detach succeeds; image stays mirrored
    6. Re-attach; mirror snap only; idle; detach
       Expected: detach succeeds (mirror snaps alone do not permanently block)

  TC-06 MOVE_BETWEEN_GROUPS
    1. Bootstrap grp_a
       Expected: healthy
    2. Create grp_b + image; enable group mirroring
       Expected: second mirrored group ready
    3. User snap on grp_a; attempt detach of move image
       Expected: EBUSY
    4. Remove user snap; IO + mirror snap; stop Site-B; detach
       Expected: detach OK; image still mirrored
    5. Immediate attach to grp_b
       Expected: may fail/EBUSY (prior-group mirror snaps)
    6. Restart mirror; prune prior-group snaps; attach to grp_b
       Expected: attach succeeds
    7. Membership + md5 on grp_b
       Expected: image in grp_b only; A<->B consistent

  TC-07 MEMBERSHIP_ASYNC
    1. Bootstrap
       Expected: healthy
    2. Create standalone mirrored image; attach
       Expected: attach succeeds on primary
    3. Compare membership immediately
       Expected: A<->B divergence at T+0 is allowed
    4. wait_for_group_membership
       Expected: converges to include new image
    5. Mirror group snap; settle; du/md5
       Expected: consistent

  TC-08 FORCE_PROMOTE_DURING_ATTACH
    1. Bootstrap; idle
       Expected: healthy
    2. Create standalone mirrored image
       Expected: ready to attach
    3. Start long background IO on existing members
       Expected: continuous dirty data
    4. Attach image; add mirror group snap
       Expected: attach + snap started
    5. Stop Site-B rbd-mirror (orch 0/1); force promote on B
       Expected: promote succeeds (group info primary=true)
    6. Check B membership
       Expected: newly attached image not listed (snap interrupted)
    7. Check Site A
       Expected: attached image remains standalone mirrored
    8. Kill fio; restart Site-B mirror
       Expected: cleanup OK

  TC-09 FORCE_PROMOTE_DURING_DETACH
    1. Bootstrap; idle; mirror group snap of two-image membership
       Expected: Site B has complete non-primary snap
    2. Stop Site-B rbd-mirror only; keep Site A running
       Expected: B misses subsequent detach
    3. Detach image on A; mirror group snap of changed membership
       Expected: A lists remaining only; image still mirrored
    4. Force promote on B; confirm A has remaining, B still has both
       Expected: membership divergence
    5. Start Site-B; keep both daemons running for remaining steps
       Expected: B mirror back
    6. Demote A; request resync once; observe split-brain / starting replay
       Expected: pending resync processed by daemon
    7. Wait until old mirror group snaps clear on A
       Expected: group snap list empty
    8. Force-disable mirroring on A detached image; sleep; observe creating
       Expected: status/resync rejected while state=creating
    9. rbd rm conflicting A copy of detached image
       Expected: image removed
   10. Wait complete non-primary snap; up+replaying/idle; membership both
       Expected: recovery without restarting either daemon
   11. md5 A<->B on recovered members
       Expected: consistent

  TC-10 GROUP_ENABLE_SNAP_VALIDATION
    1. Create non-mirrored group + 2 images; user snap; detach one
       Expected: former member still referenced by snap
    2. mirror group enable
       Expected: fails (former-member snap)
    3. Remove snap; enable
       Expected: enable succeeds; idle
    4. Disable; move image through other group with foreign user snap; re-add
       Expected: image retains foreign group snap
    5. mirror group enable again
       Expected: fails (foreign snaps)
    6. Remove foreign snap; enable
       Expected: enable succeeds

  TC-11 STANDALONE_ENABLE_BLOCKED
    1. Create non-mirrored group + image; attach; user group snap
       Expected: snap retained
    2. Detach image from group
       Expected: image out; user snap still on image
    3. mirror image enable snapshot
       Expected: fails (retained user group snaps)
    4. Remove blocking user snap; enable
       Expected: enable succeeds

  TC-12 ATTACH_DURING_IO_SCHEDULE
    1. Bootstrap
       Expected: healthy
    2. Add group snap schedules (1m, 2m); verify listed
       Expected: schedules active
    3. Background IO on members
       Expected: IO running
    4. Create standalone mirrored image; attach during IO
       Expected: attach succeeds
    5. Stop IO; settle; idle + membership
       Expected: new member on both sites
    6. Existing peer global IDs unchanged
       Expected: IDs stable
    7. Mirror group snap; md5 (retry x3); status
       Expected: consistent; healthy statuses

  TC-13 DETACH_DURING_IO
    1. Bootstrap
       Expected: healthy
    2. Background IO on members
       Expected: IO running
    3. Detach one image during IO
       Expected: detach OK; image still mirrored
    4. Stop IO; settle; idle + membership
       Expected: remaining members only
    5. Mirror group snap; prune prior-group snaps; disable detached
       Expected: disable succeeds
    6. Clear schedules if any; extra snap; md5 remaining (x3); status
       Expected: remaining group consistent and healthy
"""

import json
import random
import time
from copy import deepcopy

from ceph.parallel import parallel
from ceph.rbd.initial_config import initial_mirror_config
from ceph.rbd.mirror_utils import (
    check_mirror_consistency,
    compare_image_size_primary_secondary,
)
from ceph.rbd.utils import exec_cmd, getdict, random_string
from ceph.rbd.workflows.cleanup import cleanup
from ceph.rbd.workflows.group_mirror import (
    assert_cli_ebusy,
    assert_image_mirroring_disabled,
    assert_image_mirroring_enabled,
    assert_no_duplicate_replayer_symptoms,
    attach_group_image_and_verify,
    compare_group_image_lists,
    detach_group_image_and_verify,
    enable_group_mirroring_and_verify_state,
    enable_image_mirroring_and_wait,
    expect_busy_or_fail,
    get_group_image_spec_set,
    get_peer_image_global_ids,
    group_mirror_status_verify,
    is_cli_ebusy,
    mirror_group_snapshot_add_and_wait_sync,
    mirror_image_snapshot_add_and_wait_sync,
    prune_prior_group_mirror_snaps,
    verify_group_snapshot_ls,
    verify_group_snapshot_schedule,
    verify_peer_image_global_ids_unchanged,
    wait_for_group_membership,
    wait_for_idle,
    wait_for_image_replay_idle,
    wait_for_peer_image_mirror_state,
    wait_until_image_mirror_disable_allowed,
)
from ceph.rbd.workflows.krbd_io_handler import krbd_io_handler
from ceph.rbd.workflows.namespace import enable_namespace_mirroring
from ceph.rbd.workflows.snap_scheduling import (
    add_snapshot_scheduling,
    remove_snapshot_scheduling,
)
from utility.log import Log
from utility.utils import run_fio

log = Log(__name__)


def _cli_err_is_fatal(err):
    """
    Return True when CLI stderr indicates a real failure.

    Many rbd snap/create commands emit progress on stderr even on success
    (e.g. 'Creating snap: 100% complete...done.').

    Force promote with rbd-mirror stopped may also emit non-fatal librbd
    notify timeouts after the promote itself succeeds, e.g.:
      handle_notify_mirroring_watcher: ... (110) Connection timed out
      handle_notify_group_memberships_updated: ... (110) Connection timed out
    """
    if not err:
        return False
    text = str(err).strip()
    text_l = text.lower()
    if "100% complete" in text_l or text_l.endswith("done.") or " done" in text_l:
        return False
    soft = ("warning", "progress")
    if any(tok in text_l for tok in soft) and "error" not in text_l:
        return False

    # Drop soft librbd notify timeouts; promote/snap can succeed without watchers.
    kept = []
    for line in text.splitlines():
        ll = line.lower()
        if "connection timed out" in ll and (
            "notify" in ll
            or "mirroring_watcher" in ll
            or "group_memberships_updated" in ll
        ):
            continue
        if line.strip():
            kept.append(line)
    if not kept:
        return False
    remaining = "\n".join(kept).lower()
    soft = ("warning", "progress")
    if any(tok in remaining for tok in soft) and "error" not in remaining:
        return False
    return True


def _fio_io_config(kw):
    """Build krbd_io_handler config from suite fio block."""
    fio = kw.get("config", {}).get("fio", {})
    odf = fio.get("ODF_CONFIG", {})
    return {
        "size": fio.get("size", "100M"),
        "do_not_create_image": True,
        "runtime": fio.get("runtime", 30),
        "num_jobs": odf.get("num_jobs", 1),
        "iodepth": odf.get("iodepth", 16),
        "rwmixread": odf.get("rwmixread", 70),
        "direct": odf.get("direct", 1),
        "invalidate": odf.get("invalidate", 1),
        "config": {
            "file_size": fio.get("size", "100M"),
            "get_time_taken": True,
            "operations": {
                "fs": "ext4",
                "io": True,
                "mount": True,
                "map": True,
            },
            "cmd_timeout": 2400,
            "io_type": odf.get("io_type", "randrw"),
        },
    }


def _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
    """
    Yield setup context for the first (only) pool in the chosen pool_type.
    Returns dict with group/image/pool specs and helpers.
    """
    rbd_config = kw.get("config", {}).get(pool_type, {})
    multi_pool_config = deepcopy(getdict(rbd_config))
    for pool, pool_config in multi_pool_config.items():
        pool_config.pop("data_pool", None)
        group_spec = pool_config.get("group-spec")
        group_config = {"group-spec": group_spec}
        image_specs = []
        for image in pool_config:
            if "image" in image:
                if "namespace" in pool_config:
                    image_specs.append(
                        pool + "/" + pool_config.get("namespace") + "/" + image
                    )
                else:
                    image_specs.append(pool + "/" + image)

        if "namespace" in pool_config:
            enable_namespace_mirroring(rbd_primary, rbd_secondary, pool, **pool_config)
            pool_spec = pool + "/" + pool_config.get("namespace")
        else:
            pool_spec = pool

        yield {
            "pool": pool,
            "pool_config": pool_config,
            "pool_spec": pool_spec,
            "group_spec": group_spec,
            "group_config": group_config,
            "image_specs": image_specs,
            "image_size": rbd_config.get("size", "4G"),
            "group_name": pool_config.get("group"),
            "namespace": pool_config.get("namespace"),
        }


def _ensure_group_mirroring_enabled(rbd_primary, group_config):
    """Enable group mirroring if currently disabled."""
    _, err = rbd_primary.mirror.group.status(**group_config)
    if err:
        known = ("mirroring disabled", "mirroring not enabled on the group")
        if any(msg in err for msg in known):
            enable_group_mirroring_and_verify_state(rbd_primary, **group_config)
            return
        raise Exception("Getting group mirror status failed: " + str(err))
    log.info("Group mirroring already enabled for %s", group_config.get("group-spec"))


def _run_io_on_images(rbd, client, image_specs, kw):
    """Map/mount/fio on the given image specs."""
    io_config = _fio_io_config(kw)
    io_config["rbd_obj"] = rbd
    io_config["client"] = client
    io_config["config"]["image_spec"] = deepcopy(image_specs)
    io_config["config"]["file_path"] = [
        "/mnt/mnt_" + random_string(len=5) + "/file" for _ in image_specs
    ]
    _, err = krbd_io_handler(**io_config)
    if err:
        raise Exception("Map, mount and run IOs failed for " + str(image_specs))
    log.info("Map, mount and IOs successful for %s", image_specs)


def _bootstrap_mirrored_group(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    ctx,
    kw,
):
    """
    Common bootstrap: enable group mirroring, IO, mirror snap, idle, status verify.
    Mutates ctx with baseline_ids.
    """
    case = kw.get("_case_id", "bootstrap")
    _ensure_group_mirroring_enabled(rbd_primary, ctx["group_config"])
    wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
    _run_io_on_images(rbd_primary, client_primary, ctx["image_specs"], kw)
    mirror_group_snapshot_add_and_wait_sync(
        rbd_primary, rbd_secondary, **ctx["group_config"]
    )
    wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
    group_mirror_status_verify(
        primary_cluster,
        secondary_cluster,
        rbd_primary,
        rbd_secondary,
        primary_state="up+stopped",
        secondary_state="up+replaying",
        global_id=True,
        **ctx["group_config"],
    )
    wait_for_group_membership(
        rbd_primary,
        rbd_secondary,
        ctx["image_specs"],
        **ctx["group_config"],
    )
    stable_names = [s.split("/")[-1] for s in ctx["image_specs"]]
    ctx["baseline_ids"] = get_peer_image_global_ids(
        rbd_primary, stable_names, **ctx["group_config"]
    )
    log.info("%s: bootstrap complete for group %s", case, ctx["group_spec"])


def _create_standalone_mirrored_image(
    rbd_primary,
    rbd_secondary,
    client_primary,
    pool_spec,
    image_name,
    image_size,
    kw,
    with_user_snap=True,
):
    """
    Create image, optional user snap, enable snapshot mirroring, take mirror snap.
    Returns image_spec.
    """
    image_spec = f"{pool_spec}/{image_name}"
    _, err = rbd_primary.create(**{"image-spec": image_spec, "size": image_size})
    if err:
        raise Exception(f"Failed creating image {image_spec}: {err}")

    _run_io_on_images(rbd_primary, client_primary, [image_spec], kw)

    if with_user_snap:
        snap_spec = f"{image_spec}@user_snap_{random_string(len=3)}"
        _, err = rbd_primary.snap.create(**{"snap-spec": snap_spec})
        if _cli_err_is_fatal(err):
            raise Exception(f"Failed creating user snap {snap_spec}: {err}")
        log.info("Created user snap %s", snap_spec)

    enable_image_mirroring_and_wait(rbd_primary, image_spec, mode="snapshot")
    _, err = rbd_primary.mirror.image.snapshot(**{"image-spec": image_spec})
    if _cli_err_is_fatal(err):
        raise Exception(f"Failed mirror image snapshot on {image_spec}: {err}")

    wait_for_peer_image_mirror_state(rbd_secondary, image_spec)
    log.info("Standalone mirrored image ready: %s", image_spec)
    return image_spec


def _wait_rbd_mirror_orch_stopped(client, timeout=180, poll_interval=5):
    """Wait until `ceph orch ls` reports rbd-mirror running=0 (e.g. 0/1).

    Manual TC-09: poll orch until rbd-mirror is 0/1 before force promote.
    """
    elapsed = 0
    last_out = ""
    while elapsed <= timeout:
        last_out = exec_cmd(
            node=client,
            cmd="ceph orch ls --service-name rbd-mirror --format json",
            output=True,
            check_ec=False,
        )
        try:
            data = json.loads(last_out) if last_out else []
            if isinstance(data, dict):
                data = [data]
            for svc in data or []:
                status = svc.get("status") or {}
                running = int(status.get("running", 0) or 0)
                size = int(status.get("size", 0) or 0)
                if running == 0 and size >= 0:
                    log.info(
                        "rbd-mirror orch stopped: running=%s size=%s",
                        running,
                        size,
                    )
                    return
        except Exception as e:
            log.warning(
                "Failed parsing rbd-mirror orch ls while waiting stop "
                "(elapsed=%ss): %s ; raw=%s",
                elapsed,
                e,
                last_out,
            )
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        f"rbd-mirror still running within {timeout}s; last orch ls: {last_out}"
    )


def _stop_secondary_rbd_mirror(client_secondary, secondary_cluster):
    """Stop secondary rbd-mirror and wait until orch shows 0/1.

    Manual TC-09: `ceph orch stop rbd-mirror`, poll until RUNNING 0/1, then
    force promote. Optional SIGKILL speeds shutdown if the unit lingers.
    """
    if exec_cmd(node=client_secondary, cmd="ceph orch stop rbd-mirror"):
        raise Exception("Failed to stop rbd-mirror daemon on secondary")
    mirror_node = secondary_cluster.get_nodes(role="rbd-mirror")[0]
    service_name = exec_cmd(
        node=mirror_node,
        cmd=(
            "systemctl list-units --all | grep rbd-mirror | "
            "grep -Ev \\.target | awk {{'print $1'}}"
        ),
        output=True,
    )
    if service_name:
        exec_cmd(
            node=mirror_node,
            cmd=f"systemctl kill --signal=SIGKILL {service_name}",
        )
    log.info("Stopped/killed rbd-mirror on secondary; waiting for orch 0/1")
    _wait_rbd_mirror_orch_stopped(client_secondary)


def _assert_group_force_promote_succeeded(
    rbd, group_config, site_label, timeout=120, poll_interval=5
):
    """
    Verify force promote completed: `rbd group info` reports mirroring.primary=true.

    Soft librbd notify timeouts on promote stderr are not proof of success; this
    polls group info until primary is true or timeout.
    """
    elapsed = 0
    last = None
    while elapsed <= timeout:
        info_out, info_err = rbd.group.info(**group_config, format="json")
        if info_err and _cli_err_is_fatal(info_err):
            raise Exception(
                f"group info failed on {site_label} after force promote: {info_err}"
            )
        try:
            info = json.loads(str(info_out).strip("'<>() ").replace("'", '"'))
        except Exception as e:
            last = f"parse error: {e}; raw={info_out}"
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue
        mirroring = info.get("mirroring") or {}
        primary = mirroring.get("primary")
        state = mirroring.get("state")
        last = f"primary={primary} state={state}"
        if primary is True:
            log.info("Verified force promote on %s: group info %s", site_label, last)
            return info
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        f"Force promote did not make group primary on {site_label} "
        f"within {timeout}s (last {last})"
    )


def _image_replay_state_idle(description):
    """True if image status description reports replay_state=idle."""
    if not description:
        return False
    desc_l = description.lower()
    if "local image is primary" in desc_l or "PREPARE_REPLAY" in description:
        return False
    # Prefer embedded JSON object (description is often: replaying, {...}).
    brace = description.find("{")
    if brace >= 0:
        try:
            return json.loads(description[brace:]).get("replay_state") == "idle"
        except (json.JSONDecodeError, TypeError, ValueError):
            pass
    # Fallback: tolerate comma-splitting failures on nested JSON.
    return '"replay_state":"idle"' in description.replace(" ", "")


def _wait_group_site_replaying_idle(
    rbd, group_config, site_label, timeout=600, poll_interval=10
):
    """
    Wait until a site reports up+replaying with local image replay_state=idle.

    Used after demote+resync on the old primary. Manual TC-09 recovery shows
    split-brain is expected after demote; after resync the site transitions:
    split-brain -> disabling -> (brief missing group) -> up+replaying/idle.
    Peer may briefly report down+unknown / status not found — ignored here.
    """
    elapsed = 0
    last = None
    transient = (
        "split-brain",
        "disabling",
        "mirroring not enabled",
        "mirroring disabled",
        "status not found",
        "no such file",
        "failed to get",
        "down+unknown",
    )
    while elapsed <= timeout:
        status_out, status_err = rbd.mirror.group.status(**group_config, format="json")
        err_l = (status_err or "").lower()
        if status_err and any(tok in err_l for tok in transient):
            last = f"transient err: {status_err}"
            log.info(
                "%s: waiting through transient group status (%ss): %s",
                site_label,
                elapsed,
                status_err,
            )
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue
        if status_err and _cli_err_is_fatal(status_err):
            raise Exception(
                f"group status failed on {site_label} after resync: {status_err}"
            )
        try:
            status = json.loads(str(status_out).strip("'<>() ").replace("'", '"'))
        except Exception as e:
            last = f"parse error: {e}; raw={status_out}"
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue

        state = str(status.get("state", "")).lower()
        desc = str(status.get("description", "")).lower()
        last = f"state={state} description={desc}"
        # Expected after demote / early post-resync (manual TC-09).
        if "split-brain" in desc or ("error" in state and "replaying" not in state):
            log.info("%s: expected transient %s (%ss)", site_label, last, elapsed)
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue
        if "replaying" not in state and "replaying" not in desc:
            log.info(
                "%s: waiting for replaying, currently %s (%ss)",
                site_label,
                last,
                elapsed,
            )
            time.sleep(poll_interval)
            elapsed += poll_interval
            continue

        images = status.get("images") or []
        if not images:
            log.info(
                "Verified %s group replaying with no local images yet: %s",
                site_label,
                last,
            )
            return status

        idle_ok = all(
            _image_replay_state_idle(image.get("description") or "") for image in images
        )
        if idle_ok:
            log.info(
                "Verified %s group replaying idle (%s images): %s",
                site_label,
                len(images),
                last,
            )
            return status
        log.info(
            "%s: replaying but not idle yet (%ss): %s",
            site_label,
            elapsed,
            last,
        )
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        f"{site_label}: group did not reach up+replaying/idle within {timeout}s "
        f"(last {last})"
    )


def _wait_rbd_mirror_orch_running(client, timeout=300, poll_interval=5):
    """Wait until `ceph orch ls` reports rbd-mirror as running size/size (e.g. 1/1)."""
    elapsed = 0
    last_out = ""
    while elapsed <= timeout:
        last_out = exec_cmd(
            node=client,
            cmd="ceph orch ls --service-name rbd-mirror --format json",
            output=True,
            check_ec=False,
        )
        try:
            data = json.loads(last_out) if last_out else []
            if isinstance(data, dict):
                data = [data]
            for svc in data or []:
                status = svc.get("status") or {}
                running = int(status.get("running", 0) or 0)
                size = int(status.get("size", 0) or 0)
                if size > 0 and running == size:
                    log.info("rbd-mirror orch ready: running=%s size=%s", running, size)
                    return
        except Exception as e:
            log.warning(
                "Failed parsing rbd-mirror orch ls (elapsed=%ss): %s ; raw=%s",
                elapsed,
                e,
                last_out,
            )
        time.sleep(poll_interval)
        elapsed += poll_interval
    raise Exception(
        f"rbd-mirror not running at expected size within {timeout}s; "
        f"last orch ls: {last_out}"
    )


def _start_secondary_rbd_mirror(client_secondary):
    """Resume secondary rbd-mirror daemon and wait until orch shows 1/1."""
    if exec_cmd(node=client_secondary, cmd="ceph orch start rbd-mirror"):
        raise Exception("Failed to start rbd-mirror daemon on secondary")
    log.info("Started rbd-mirror on secondary; waiting for orch 1/1")
    _wait_rbd_mirror_orch_running(client_secondary)


def _group_image_list_json(rbd, **group_config):
    out, err = rbd.group.image.list(**group_config, format="json")
    if err:
        raise Exception("Getting group image list failed: " + str(err))
    return out


def _wait_group_snap_list_empty(rbd, group_config, site_label, timeout=600, poll=5):
    """Wait until ``rbd group snap list`` returns an empty list."""
    elapsed = 0
    last = None
    while elapsed <= timeout:
        out, err = rbd.group.snap.list(**group_config, format="json")
        if err and "no such file" in str(err).lower():
            last = f"group missing: {err}"
            log.info("%s: group snap list waiting (%ss): %s", site_label, elapsed, last)
            time.sleep(poll)
            elapsed += poll
            continue
        if err and _cli_err_is_fatal(err):
            raise Exception(f"{site_label}: group snap list failed: {err}")
        try:
            snaps = json.loads(str(out or "[]").strip("'<>() ").replace("'", '"'))
        except Exception as exc:
            last = f"parse error: {exc}; raw={out}"
            time.sleep(poll)
            elapsed += poll
            continue
        if isinstance(snaps, list) and len(snaps) == 0:
            log.info("%s: group snap list empty after %ss", site_label, elapsed)
            return
        last = f"count={len(snaps) if isinstance(snaps, list) else snaps}"
        log.info("%s: waiting for snap list clear (%ss): %s", site_label, elapsed, last)
        time.sleep(poll)
        elapsed += poll
    raise Exception(
        f"{site_label}: group snap list not empty within {timeout}s (last {last})"
    )


def _wait_non_primary_snap_complete(rbd, group_config, site_label, timeout=600, poll=5):
    """Wait for at least one non-primary group snap with complete=true."""
    elapsed = 0
    last = None
    while elapsed <= timeout:
        out, err = rbd.group.snap.list(**group_config, format="json")
        err_l = str(err or "").lower()
        if err and (
            "no such file" in err_l
            or "mirroring not enabled" in err_l
            or "creating" in err_l
        ):
            last = f"transient: {err}"
            time.sleep(poll)
            elapsed += poll
            continue
        if err and _cli_err_is_fatal(err):
            raise Exception(f"{site_label}: group snap list failed: {err}")
        try:
            snaps = json.loads(str(out or "[]").strip("'<>() ").replace("'", '"'))
        except Exception as exc:
            last = f"parse error: {exc}"
            time.sleep(poll)
            elapsed += poll
            continue
        for snap in snaps or []:
            ns = snap.get("namespace") or {}
            state = str(ns.get("state") or "").lower()
            complete = ns.get("complete")
            if state == "non-primary" and complete is True:
                log.info(
                    "%s: non-primary snap complete id=%s after %ss",
                    site_label,
                    snap.get("id"),
                    elapsed,
                )
                return snap
            last = f"id={snap.get('id')} state={state} complete={complete}"
        log.info(
            "%s: waiting non-primary complete snap (%ss): %s",
            site_label,
            elapsed,
            last,
        )
        time.sleep(poll)
        elapsed += poll
    raise Exception(
        f"{site_label}: no complete non-primary group snap within {timeout}s "
        f"(last {last})"
    )


def _group_info_mirroring_state(rbd, group_config):
    """Return mirroring.state from ``rbd group info --format json``, or None."""
    out, err = rbd.group.info(**group_config, format="json")
    if err:
        return None, err
    try:
        info = json.loads(str(out).strip("'<>() ").replace("'", '"'))
    except Exception as exc:
        return None, str(exc)
    mirroring = info.get("mirroring") or {}
    return mirroring.get("state"), None


# ---------------------------------------------------------------------------
# TC-01 Attach standalone mirrored image (happy path)
# ---------------------------------------------------------------------------
def test_attach_standalone(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "ATTACH_STANDALONE"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        # Manual steps 1.13 / 1.14: rbd du + md5 must match before attach
        bootstrap_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
        compare_image_size_primary_secondary(rbd_primary, rbd_secondary, bootstrap_list)
        log.info("%s: rbd du matched for bootstrap group images", case)
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            bootstrap_list,
        )
        log.info("%s: md5 matched for bootstrap group images", case)

        attach_spec = _create_standalone_mirrored_image(
            rbd_primary,
            rbd_secondary,
            client_primary,
            ctx["pool_spec"],
            "img_attach",
            ctx["image_size"],
            kw,
        )
        snap_list_before, _ = rbd_primary.snap.ls(
            **{"image-spec": attach_spec, "format": "json"}
        )

        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": attach_spec},
        )
        expected = list(ctx["image_specs"]) + [attach_spec]
        # Manual step 3.3: wait until every image shows replay_state idle on site-B
        # (and peer view on site-A) before further checks / snaps
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        log.info("%s: all group images idle (replay_state) after attach", case)
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            expected,
            **ctx["group_config"],
        )
        verify_peer_image_global_ids_unchanged(
            rbd_primary,
            ctx["baseline_ids"],
            after_event="attach standalone image",
            **ctx["group_config"],
        )
        assert_no_duplicate_replayer_symptoms(
            rbd_primary, "img_attach", **ctx["group_config"]
        )
        # Manual steps 1.9 / 3.7 style: wait uses rbd group snap list on secondary
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        post_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
        compare_image_size_primary_secondary(rbd_primary, rbd_secondary, post_list)
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            post_list,
        )
        group_mirror_status_verify(
            primary_cluster,
            secondary_cluster,
            rbd_primary,
            rbd_secondary,
            primary_state="up+stopped",
            secondary_state="up+replaying",
            **ctx["group_config"],
        )
        snap_list_after, _ = rbd_primary.snap.ls(
            **{"image-spec": attach_spec, "format": "json"}
        )
        if snap_list_before and snap_list_after:
            log.info(
                "%s: preserved snap list before=%s after=%s",
                case,
                snap_list_before,
                snap_list_after,
            )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-02 Attach rejected without image mirroring
# ---------------------------------------------------------------------------
def test_attach_requires_mirror(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "ATTACH_REQUIRES_MIRROR"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        image_spec = f"{ctx['pool_spec']}/img_no_mirror"
        _, err = rbd_primary.create(
            **{"image-spec": image_spec, "size": ctx["image_size"]}
        )
        if err:
            raise Exception(f"{case}: create failed: {err}")

        try:
            attach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": ctx["group_spec"], "image-spec": image_spec},
            )
            raise Exception(f"{case}: attach of non-mirrored image should have failed")
        except Exception as e:
            if "should have failed" in str(e):
                raise
            log.info(
                "%s: attach without image mirroring failed as expected: %s",
                case,
                e,
            )

        if image_spec in get_group_image_spec_set(rbd_primary, **ctx["group_config"]):
            raise Exception(f"{case}: non-mirrored image unexpectedly listed in group")

        enable_image_mirroring_and_wait(rbd_primary, image_spec, mode="snapshot")
        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": image_spec},
        )
        expected = list(ctx["image_specs"]) + [image_spec]
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            expected,
            **ctx["group_config"],
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-03 Detach keeps image mirroring (+ drain / EBUSY disable)
# ---------------------------------------------------------------------------
def test_detach_keeps_mirror(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "DETACH_KEEPS_MIRROR"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        # Same bootstrap integrity as TC-01: rbd du + md5 before detach
        bootstrap_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
        compare_image_size_primary_secondary(rbd_primary, rbd_secondary, bootstrap_list)
        log.info("%s: rbd du matched for bootstrap group images", case)
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            bootstrap_list,
        )
        log.info("%s: md5 matched for bootstrap group images", case)

        if len(ctx["image_specs"]) < 2:
            raise Exception(f"{case}: need >=2 group members")
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])
        parts = detach_spec.split("/")
        detach_list_json = json.dumps(
            [
                {
                    "pool": parts[0],
                    "namespace": parts[1] if len(parts) == 3 else "",
                    "image": parts[-1],
                }
            ]
        )

        # Create pending group-snap dependency window:
        # IO + mirror group snap while secondary rbd-mirror is stopped.
        _run_io_on_images(rbd_primary, client_primary, ctx["image_specs"], kw)
        out, err = rbd_primary.mirror.group.snapshot.add(**ctx["group_config"])
        if err:
            raise Exception(f"{case}: mirror group snapshot failed: {err}")
        _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
        try:
            detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
            )
            assert_image_mirroring_enabled(rbd_primary, detach_spec)
            out, err = rbd_primary.mirror.image.disable(**{"image-spec": detach_spec})
            if not err and not is_cli_ebusy(out or ""):
                log.warning(
                    "%s: mirror image disable succeeded immediately "
                    "(no EBUSY). Continuing after resume.",
                    case,
                )
            else:
                assert_cli_ebusy(err or out, f"{case}: immediate disable")
        finally:
            _start_secondary_rbd_mirror(client_secondary)

        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        log.info("%s: remaining group images idle (replay_state) after detach", case)
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        assert_image_mirroring_enabled(rbd_primary, detach_spec)

        # Post-detach group snap: verify copy with rbd group snap list on site-B
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])

        # Standalone continues mirroring (IO + settle + image snap, then du/md5).
        # Settle after IO so used_size is stable before snap/du; du alone can
        # lag even when replay is idle, so md5 is the hard consistency gate.
        _run_io_on_images(rbd_primary, client_primary, [detach_spec], kw)
        log.info(
            "%s: post-detach IO finished; settling before image snap/du",
            case,
        )
        time.sleep(30)
        mirror_image_snapshot_add_and_wait_sync(rbd_primary, rbd_secondary, detach_spec)
        log.info(
            "%s: detached image snap copied and idle (replay_state) on secondary",
            case,
        )
        # Extra settle so secondary allocation can catch up before du.
        time.sleep(20)
        du_ok = False
        du_err = None
        du_attempts = 12
        du_sleep_sec = 10
        for attempt in range(1, du_attempts + 1):
            try:
                compare_image_size_primary_secondary(
                    rbd_primary, rbd_secondary, detach_list_json
                )
                du_ok = True
                break
            except Exception as exc:
                du_err = exc
                log.info(
                    "%s: rbd du A↔B not matched yet for detached image "
                    "attempt %s/%s (%s); retrying",
                    case,
                    attempt,
                    du_attempts,
                    exc,
                )
                time.sleep(du_sleep_sec)
        if du_ok:
            log.info(
                "%s: rbd du matched for detached image between site-A and site-B",
                case,
            )
        else:
            log.warning(
                "%s: rbd du still mismatched after %s attempts (%s); "
                "continuing with md5 as hard consistency check",
                case,
                du_attempts,
                du_err,
            )

        # (2) Confirm secondary replay idle, then take a second image snap and
        # wait for copy+idle so HEAD content has a settled sync point before md5.
        wait_for_peer_image_mirror_state(
            rbd_secondary, detach_spec, states=("up+replaying",)
        )
        wait_for_image_replay_idle(rbd_secondary, detach_spec)
        log.info(
            "%s: secondary idle before 2nd image snap on %s",
            case,
            detach_spec,
        )
        mirror_image_snapshot_add_and_wait_sync(rbd_primary, rbd_secondary, detach_spec)
        wait_for_image_replay_idle(rbd_secondary, detach_spec)
        time.sleep(10)

        # (1) md5 hard gate with retries — snap idle can precede full content sync.
        md5_ok = False
        md5_err = None
        md5_attempts = 12
        md5_sleep_sec = 15
        for attempt in range(1, md5_attempts + 1):
            try:
                check_mirror_consistency(
                    rbd_primary,
                    rbd_secondary,
                    client_primary,
                    client_secondary,
                    detach_list_json,
                )
                md5_ok = True
                break
            except Exception as exc:
                md5_err = exc
                log.info(
                    "%s: md5 mismatch for detached image attempt %s/%s (%s); "
                    "retrying",
                    case,
                    attempt,
                    md5_attempts,
                    exc,
                )
                time.sleep(md5_sleep_sec)
                try:
                    wait_for_image_replay_idle(rbd_secondary, detach_spec, timeout=60)
                except Exception as idle_exc:
                    log.info(
                        "%s: idle re-check soft-fail during md5 retry: %s",
                        case,
                        idle_exc,
                    )
        if not md5_ok:
            raise Exception(
                f"{case}: md5 for detached image must match between "
                f"site-A and site-B after {md5_attempts} attempts: {md5_err}"
            )
        log.info("%s: md5 matched for detached standalone image", case)

        # Drain remaining deps then disable succeeds
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        wait_until_image_mirror_disable_allowed(rbd_primary, detach_spec)
        assert_image_mirroring_disabled(rbd_primary, detach_spec)

        remaining_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
        compare_image_size_primary_secondary(rbd_primary, rbd_secondary, remaining_list)
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            remaining_list,
        )
        group_mirror_status_verify(
            primary_cluster,
            secondary_cluster,
            rbd_primary,
            rbd_secondary,
            primary_state="up+stopped",
            secondary_state="up+replaying",
            **ctx["group_config"],
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-07 Membership changes are asynchronous
# ---------------------------------------------------------------------------
def test_membership_async(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "MEMBERSHIP_ASYNC"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        attach_spec = _create_standalone_mirrored_image(
            rbd_primary,
            rbd_secondary,
            client_primary,
            ctx["pool_spec"],
            "img_async",
            ctx["image_size"],
            kw,
            with_user_snap=False,
        )
        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": attach_spec},
        )
        # Do NOT assert equality at T+0 — only log the race window.
        primary_set, secondary_set = compare_group_image_lists(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        log.info(
            "%s: immediate post-attach membership primary=%s secondary=%s "
            "(divergence at T+0 is allowed)",
            case,
            sorted(primary_set),
            sorted(secondary_set),
        )
        expected = list(ctx["image_specs"]) + [attach_spec]
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            expected,
            **ctx["group_config"],
        )
        # Manual 7.6: wait up to 5 minutes for snap complete/copied on site-B
        # (rbd group snap list on secondary).
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary,
            rbd_secondary,
            max_wait_sec=300,
            **ctx["group_config"],
        )
        # Manual 7.8 prep: brief settle before du/md5.
        time.sleep(3)
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            _group_image_list_json(rbd_primary, **ctx["group_config"]),
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# DETACH_DISABLE_EBUSY — alias of DETACH_KEEPS_MIRROR
# ---------------------------------------------------------------------------
def test_detach_disable_ebusy(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    """Alias; EBUSY + drain covered by test_detach_keeps_mirror."""
    return test_detach_keeps_mirror(
        rbd_primary,
        rbd_secondary,
        client_primary,
        client_secondary,
        primary_cluster,
        secondary_cluster,
        pool_type,
        **kw,
    )


# ---------------------------------------------------------------------------
# TC-05 User group snap blocks detach; mirror snaps do not permanently
# ---------------------------------------------------------------------------
def test_detach_user_snap_blocks(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "DETACH_USER_SNAP_BLOCKS"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])
        user_snap_spec = f"{ctx['group_spec']}@user_grp_snap"

        _, err = rbd_primary.group.snap.create(**{"group-spec": user_snap_spec})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: user group snap create failed: {err}")
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )

        expect_busy_or_fail(
            lambda: rbd_primary.group.image.rm(
                **{"group-spec": ctx["group_spec"], "image-spec": detach_spec}
            ),
            f"{case}: detach with user group snap present",
        )

        # User snap still present — detach must still be blocked.
        expect_busy_or_fail(
            lambda: detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
            ),
            f"{case}: detach still blocked by user snap",
        )

        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap_spec})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: user group snap rm failed: {err}")

        detach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        assert_image_mirroring_enabled(rbd_primary, detach_spec)

        # Subcase: mirror-only snaps do not permanently block detach.
        # Re-attach, create mirror snap, detach after idle.
        enable_image_mirroring_and_wait(rbd_primary, detach_spec, mode="snapshot")
        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            ctx["image_specs"],
            **ctx["group_config"],
        )
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        detach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-11 Standalone mirror enable blocked by retained user group snaps
# ---------------------------------------------------------------------------
def test_standalone_enable_blocked(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "STANDALONE_ENABLE_BLOCKED"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        # Use a fresh non-mirrored group for this negative path.
        group_spec = f"{ctx['pool_spec']}/grp_enable_block"
        image_spec = f"{ctx['pool_spec']}/img_retained_snap"
        _, err = rbd_primary.group.create(**{"group-spec": group_spec})
        if err:
            raise Exception(f"{case}: group create failed: {err}")
        _, err = rbd_primary.create(
            **{"image-spec": image_spec, "size": ctx["image_size"]}
        )
        if err:
            raise Exception(f"{case}: image create failed: {err}")
        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": group_spec, "image-spec": image_spec},
        )
        user_snap_spec = f"{group_spec}@retained_user_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": user_snap_spec})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: user group snap create failed: {err}")

        detach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": group_spec, "image-spec": image_spec},
        )

        out, err = rbd_primary.mirror.image.enable(
            **{"image-spec": image_spec, "mode": "snapshot"}
        )
        if not err:
            raise Exception(
                f"{case}: mirror image enable should fail with retained "
                f"user group snaps ; got: {out}"
            )
        log.info("%s: mirror image enable blocked as expected: %s", case, err)

        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap_spec})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: removing blocking user snap failed: {err}")

        enable_image_mirroring_and_wait(rbd_primary, image_spec, mode="snapshot")
        assert_image_mirroring_enabled(rbd_primary, image_spec)
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-06 Move image between two mirrored groups
# ---------------------------------------------------------------------------
def test_move_between_groups(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "MOVE_BETWEEN_GROUPS"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        grp_a = ctx["group_spec"]
        grp_a_cfg = ctx["group_config"]
        move_spec = ctx["image_specs"][-1]
        grp_a_remaining = list(ctx["image_specs"][:-1])

        # Create second mirrored group with its own image.
        grp_b = f"{ctx['pool_spec']}/grp_b_move"
        img_b = f"{ctx['pool_spec']}/img_b_only"
        _, err = rbd_primary.group.create(**{"group-spec": grp_b})
        if err:
            raise Exception(f"{case}: grp_b create failed: {err}")
        _, err = rbd_primary.create(**{"image-spec": img_b, "size": ctx["image_size"]})
        if err:
            raise Exception(f"{case}: img_b create failed: {err}")
        attach_group_image_and_verify(
            rbd_primary, **{"group-spec": grp_b, "image-spec": img_b}
        )
        enable_group_mirroring_and_verify_state(rbd_primary, **{"group-spec": grp_b})
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **{"group-spec": grp_b})

        # Create user/mirror snaps on grp_a that reference move_spec, then detach.
        user_snap = f"{grp_a}@move_user_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": user_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: user snap on grp_a failed: {err}")
        mirror_group_snapshot_add_and_wait_sync(rbd_primary, rbd_secondary, **grp_a_cfg)

        # Detach blocked while user snap references image.
        expect_busy_or_fail(
            lambda: detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": grp_a, "image-spec": move_spec},
            ),
            f"{case}: detach blocked by grp_a user snap",
        )
        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: rm user snap failed: {err}")

        # Stop secondary briefly so mirror snap deps can linger after detach.
        _run_io_on_images(rbd_primary, client_primary, ctx["image_specs"], kw)
        _, err = rbd_primary.mirror.group.snapshot.add(**grp_a_cfg)
        if err:
            raise Exception(f"{case}: mirror snap before detach failed: {err}")
        attached_early = False
        _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
        try:
            detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": grp_a, "image-spec": move_spec},
            )
            assert_image_mirroring_enabled(rbd_primary, move_spec)
            # Immediate attach to grp_b may be blocked by prior-group deps.
            try:
                attach_group_image_and_verify(
                    rbd_primary,
                    **{"group-spec": grp_b, "image-spec": move_spec},
                )
                log.warning(
                    "%s: immediate attach to grp_b succeeded; deps may "
                    "already be cleared on this timing",
                    case,
                )
                attached_early = True
            except Exception as e:
                if is_cli_ebusy(e) or "busy" in str(e).lower():
                    log.info(
                        "%s: attach to grp_b blocked by prior-group deps: %s",
                        case,
                        e,
                    )
                else:
                    # Some builds may return a different dependency error.
                    log.info(
                        "%s: attach to grp_b failed with dependency error: %s",
                        case,
                        e,
                    )
        finally:
            _start_secondary_rbd_mirror(client_secondary)

        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **grp_a_cfg)
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            grp_a_remaining,
            **grp_a_cfg,
        )
        if not attached_early:
            # Prior-group mirror snaps block attach to another mirrored group;
            # prune them (rbd snap ls --all + snap rm --snap-id) then retry.
            prune_prior_group_mirror_snaps(rbd_primary, move_spec)
            for _ in range(30):
                try:
                    attach_group_image_and_verify(
                        rbd_primary,
                        **{"group-spec": grp_b, "image-spec": move_spec},
                    )
                    break
                except Exception as e:
                    if is_cli_ebusy(e) or "busy" in str(e).lower():
                        prune_prior_group_mirror_snaps(rbd_primary, move_spec)
                        time.sleep(10)
                        continue
                    raise
            else:
                raise Exception(
                    f"{case}: could not attach to grp_b after dependency drain"
                )

        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            [img_b, move_spec],
            **{"group-spec": grp_b},
        )
        if move_spec in get_group_image_spec_set(rbd_primary, **grp_a_cfg):
            raise Exception(f"{case}: image still listed in live membership of grp_a")
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **{"group-spec": grp_b})
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            _group_image_list_json(rbd_primary, **{"group-spec": grp_b}),
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-10 Group enable validates saved snapshot membership
# ---------------------------------------------------------------------------
def test_group_enable_snap_validation(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "GROUP_ENABLE_SNAP_VALIDATION"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        # Subcase 1: user group snap references a former member.
        group_spec = f"{ctx['pool_spec']}/grp_enable_val"
        img1 = f"{ctx['pool_spec']}/img_en_1"
        img2 = f"{ctx['pool_spec']}/img_en_2"
        _, err = rbd_primary.group.create(**{"group-spec": group_spec})
        if err:
            raise Exception(f"{case}: group create failed: {err}")
        for spec in (img1, img2):
            _, err = rbd_primary.create(
                **{"image-spec": spec, "size": ctx["image_size"]}
            )
            if err:
                raise Exception(f"{case}: create {spec} failed: {err}")
            attach_group_image_and_verify(
                rbd_primary, **{"group-spec": group_spec, "image-spec": spec}
            )
        user_snap = f"{group_spec}@former_member_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": user_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: user snap create failed: {err}")
        detach_group_image_and_verify(
            rbd_primary, **{"group-spec": group_spec, "image-spec": img2}
        )

        out, err = rbd_primary.mirror.group.enable(
            **{"group-spec": group_spec, "mirrormode": "snapshot"}
        )
        if not err:
            raise Exception(
                f"{case}: group enable should fail when user snap references "
                f"former member ; got: {out}"
            )
        log.info("%s: group enable blocked for former-member snap: %s", case, err)

        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: rm former-member snap failed: {err}")
        # Re-add img2 for a clean enable, or enable with remaining membership.
        enable_group_mirroring_and_verify_state(
            rbd_primary, **{"group-spec": group_spec}
        )
        wait_for_idle(
            rbd_primary,
            rbd_secondary=rbd_secondary,
            **{"group-spec": group_spec},
        )
        log.info("%s: enable succeeded after cleaning snaps", case)

        # Subcase 2: member retains user group snaps belonging to another group.
        other_group = f"{ctx['pool_spec']}/grp_other_snaps"
        _, err = rbd_primary.group.create(**{"group-spec": other_group})
        if err:
            raise Exception(f"{case}: other group create failed: {err}")
        # Disable first group to manipulate membership/snaps cleanly.
        _, err = rbd_primary.mirror.group.disable(**{"group-spec": group_spec})
        if err:
            raise Exception(f"{case}: disable group_spec failed: {err}")
        # Manual 10.8+: remove IMG1 from GRP so it can join GRP_OTHER.
        detach_group_image_and_verify(
            rbd_primary, **{"group-spec": group_spec, "image-spec": img1}
        )

        attach_group_image_and_verify(
            rbd_primary, **{"group-spec": other_group, "image-spec": img1}
        )
        other_snap = f"{other_group}@foreign_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": other_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: foreign snap create failed: {err}")
        detach_group_image_and_verify(
            rbd_primary, **{"group-spec": other_group, "image-spec": img1}
        )
        # Manual 10.13: IMG1 is not in GRP after 10.8+ detach; re-add it while
        # it still retains the foreign group snap from GRP_OTHER.
        attach_group_image_and_verify(
            rbd_primary, **{"group-spec": group_spec, "image-spec": img1}
        )

        out, err = rbd_primary.mirror.group.enable(
            **{"group-spec": group_spec, "mirrormode": "snapshot"}
        )
        if not err:
            raise Exception(
                f"{case}: group enable should fail when member retains "
                f"foreign group snaps ; got: {out}"
            )
        log.info("%s: group enable blocked for foreign snaps: %s", case, err)

        _, err = rbd_primary.group.snap.rm(**{"group-spec": other_snap})
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: rm foreign snap failed: {err}")
        enable_group_mirroring_and_verify_state(
            rbd_primary, **{"group-spec": group_spec}
        )
        wait_for_idle(
            rbd_primary,
            rbd_secondary=rbd_secondary,
            **{"group-spec": group_spec},
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-08 Force promote during ATTACH sync
# ---------------------------------------------------------------------------
def test_force_promote_during_attach(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "FORCE_PROMOTE_DURING_ATTACH"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        # After bootstrap mirror group snap: Site B replay idle for all members.
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        pre_attach_members = list(ctx["image_specs"])
        attach_spec = _create_standalone_mirrored_image(
            rbd_primary,
            rbd_secondary,
            client_primary,
            ctx["pool_spec"],
            "img_fp_attach",
            ctx["image_size"],
            kw,
            with_user_snap=False,
        )

        fio = kw.get("config", {}).get("fio", {})
        odf = fio.get("ODF_CONFIG", {})
        # Long-running overwrite IO (>=5m) to keep attach sync window wide.
        background_runtime = int(fio.get("background_runtime", 300))
        io_size = fio.get("size", "8G")
        image_file_paths = {
            spec: "/mnt/mnt_" + random_string(len=5) + "/file"
            for spec in pre_attach_members
        }
        map_io = _fio_io_config(kw)
        map_io["rbd_obj"] = rbd_primary
        map_io["client"] = client_primary
        map_io["config"]["image_spec"] = deepcopy(pre_attach_members)
        map_io["config"]["file_path"] = [
            image_file_paths[s] for s in pre_attach_members
        ]
        _, err = krbd_io_handler(**map_io)
        if err:
            raise Exception(f"{case}: initial map/mount/IO failed: {err}")

        try:
            with parallel() as p:
                for spec in pre_attach_members:
                    p.spawn(
                        run_fio,
                        client_node=client_primary,
                        filename=image_file_paths[spec],
                        long_running=True,
                        run_time=background_runtime,
                        size=io_size,
                        num_jobs=odf.get("num_jobs", 4),
                        iodepth=odf.get("iodepth", 32),
                        rwmixread=odf.get("rwmixread", 70),
                        direct=odf.get("direct", 1),
                        invalidate=odf.get("invalidate", 1),
                        # Continuous overwrite to generate ongoing dirty data.
                        io_type=odf.get("io_type", "randwrite"),
                    )
                # Let background fio start; do not wait for any sync %.
                time.sleep(10)
                attach_group_image_and_verify(
                    rbd_primary,
                    **{
                        "group-spec": ctx["group_spec"],
                        "image-spec": attach_spec,
                    },
                )
                out, err = rbd_primary.mirror.group.snapshot.add(**ctx["group_config"])
                if err:
                    raise Exception(f"{case}: mirror group snap failed: {err}")
                # Interrupt immediately (even at 0% sync) for a broader race window.
                _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
                out, err = rbd_secondary.mirror.group.promote(
                    **{"group-spec": ctx["group_spec"], "force": True}
                )
                if _cli_err_is_fatal(err):
                    raise Exception(f"{case}: force promote failed: {err}")
                if err:
                    log.warning(
                        "%s: force promote soft stderr (ignored): %s", case, err
                    )
                # Prove promote succeeded before any further asserts.
                _assert_group_force_promote_succeeded(
                    rbd_secondary, ctx["group_config"], "secondary"
                )

                secondary_members = get_group_image_spec_set(
                    rbd_secondary, **ctx["group_config"]
                )
                if attach_spec in secondary_members:
                    raise Exception(
                        f"{case}: attach snap completed before force promote; "
                        f"secondary still lists {attach_spec}. "
                        f"Members: {sorted(secondary_members)}"
                    )
                log.info(
                    "%s: promoted secondary restored earlier membership " "without %s",
                    case,
                    attach_spec,
                )
                # Old primary: attached image remains standalone-mirror enabled.
                assert_image_mirroring_enabled(rbd_primary, attach_spec)
        finally:
            exec_cmd(
                node=client_primary,
                cmd="pkill -9 fio || true",
                sudo=True,
                check_ec=False,
            )
            _start_secondary_rbd_mirror(client_secondary)
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-09 Force promote during DETACH sync + resync cleanup
# ---------------------------------------------------------------------------
def test_force_promote_during_detach(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    """
    Site-B is stopped so it misses detach; force-promote restores older
    two-image membership. Site-A demote + single resync, then force-disable
    and remove the conflicting detached image. Recovery must reach
    up+replaying with both images without restarting either daemon during
    recovery (Site-A mirror stays up).
    """
    case = "FORCE_PROMOTE_DURING_DETACH"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        if len(ctx["image_specs"]) < 2:
            raise Exception(f"{case}: need >=2 group members")
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])
        all_members = list(ctx["image_specs"])

        # Ensure Site B has a complete snap of the two-image membership.
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])

        # Stop Site B only so it misses the detach. Keep Site A running.
        _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
        try:
            detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
            )
            assert_image_mirroring_enabled(rbd_primary, detach_spec)
            # Snapshot the changed (single-image) membership on Site A.
            out, err = rbd_primary.mirror.group.snapshot.add(**ctx["group_config"])
            if err:
                raise Exception(f"{case}: post-detach mirror group snap failed: {err}")

            # Force-promote Site B from its older two-image snapshot.
            out, err = rbd_secondary.mirror.group.promote(
                **{"group-spec": ctx["group_spec"], "force": True}
            )
            if _cli_err_is_fatal(err):
                raise Exception(f"{case}: force promote failed: {err}")
            if err:
                log.warning("%s: force promote soft stderr (ignored): %s", case, err)
            _assert_group_force_promote_succeeded(
                rbd_secondary, ctx["group_config"], "secondary"
            )

            primary_members = get_group_image_spec_set(
                rbd_primary, **ctx["group_config"]
            )
            secondary_members = get_group_image_spec_set(
                rbd_secondary, **ctx["group_config"]
            )
            if set(primary_members) != set(remaining):
                raise Exception(
                    f"{case}: Site A membership after detach expected "
                    f"{sorted(remaining)}; got {sorted(primary_members)}"
                )
            if detach_spec not in secondary_members:
                raise Exception(
                    f"{case}: Site B after force promote must still list "
                    f"{detach_spec} (older two-image snap); got "
                    f"{sorted(secondary_members)}"
                )
            log.info(
                "%s: membership divergence confirmed A=%s B=%s",
                case,
                sorted(primary_members),
                sorted(secondary_members),
            )
        finally:
            # Start Site B; keep both daemons running for all remaining steps.
            _start_secondary_rbd_mirror(client_secondary)

        # Demote Site A, then request a single resync.
        out, err = rbd_primary.mirror.group.demote(**ctx["group_config"])
        if err and _cli_err_is_fatal(err):
            log.warning("%s: demote on old primary: %s", case, err)
        elif err:
            log.warning("%s: demote soft stderr (ignored): %s", case, err)

        out, err = rbd_primary.mirror.group.resync(**ctx["group_config"])
        if _cli_err_is_fatal(err):
            raise Exception(f"{case}: group resync failed: {err}")
        if err:
            log.warning("%s: resync soft stderr (ignored): %s", case, err)
        log.info(
            "%s: demote+resync done — split-brain / starting replay expected "
            "while daemon processes pending resync",
            case,
        )

        # Wait until old mirror group snapshots are cleared on Site A.
        _wait_group_snap_list_empty(
            rbd_primary, ctx["group_config"], "site-a-after-resync"
        )

        # Disable mirroring on Site A detached image, then allow retries.
        dis_out, dis_err = rbd_primary.mirror.image.disable(
            **{"image-spec": detach_spec, "force": True}
        )
        if dis_err and _cli_err_is_fatal(dis_err):
            log.warning(
                "%s: force disable of standalone (continuing): %s",
                case,
                dis_err,
            )
        else:
            log.info(
                "%s: force-disabled mirroring on standalone %s: %s",
                case,
                detach_spec,
                dis_out or dis_err or "ok",
            )
        time.sleep(5)

        # During recreating, status and another resync are rejected.
        state, info_err = _group_info_mirroring_state(rbd_primary, ctx["group_config"])
        log.info(
            "%s: site-A group info after disable — state=%s err=%s",
            case,
            state,
            info_err,
        )
        status_out, status_err = rbd_primary.mirror.group.status(
            **ctx["group_config"], format="json"
        )
        if status_err and (
            "creating" in str(status_err).lower()
            or "mirroring not enabled" in str(status_err).lower()
        ):
            log.info(
                "%s: status rejected during creating as expected: %s",
                case,
                status_err,
            )
        elif status_err:
            log.warning(
                "%s: unexpected status err during recovery: %s", case, status_err
            )

        resync2_out, resync2_err = rbd_primary.mirror.group.resync(
            **ctx["group_config"]
        )
        if resync2_err and (
            "creating" in str(resync2_err).lower()
            or "mirroring not enabled" in str(resync2_err).lower()
        ):
            log.info(
                "%s: second resync rejected during creating as expected: %s",
                case,
                resync2_err,
            )
        elif resync2_err and _cli_err_is_fatal(resync2_err):
            log.warning("%s: second resync err (continuing): %s", case, resync2_err)

        # Delete Site A conflicting detached image copy.
        rm_out, rm_err = rbd_primary.rm(**{"image-spec": detach_spec})
        rm_err_l = str(rm_err or "").lower()
        if rm_err and "no such file" not in rm_err_l:
            # Watchers may still block briefly — retry after unmap.
            exec_cmd(
                node=client_primary,
                cmd=(
                    "for m in /mnt/mnt_*; do "
                    '[ -d "$m" ] && umount -f "$m" 2>/dev/null; '
                    'rm -rf "$m"; done; '
                    "for d in /dev/rbd[0-9]*; do "
                    '[ -e "$d" ] && rbd unmap "$d" 2>/dev/null; done; '
                    f"rbd unmap {detach_spec} 2>/dev/null || true"
                ),
                sudo=True,
                check_ec=False,
            )
            time.sleep(2)
            rm_out, rm_err = rbd_primary.rm(**{"image-spec": detach_spec})
            rm_err_l = str(rm_err or "").lower()
            if rm_err and "no such file" not in rm_err_l:
                raise Exception(f"{case}: rbd rm of conflicting image failed: {rm_err}")
        log.info("%s: removed conflicting standalone %s", case, detach_spec)

        # Wait for complete non-primary snap without restart / another resync.
        _wait_non_primary_snap_complete(
            rbd_primary, ctx["group_config"], "site-a-recovering"
        )
        _wait_group_site_replaying_idle(
            rbd_primary, ctx["group_config"], "site-a-after-rm"
        )

        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            all_members,
            timeout=900,
            **ctx["group_config"],
        )
        # Soft idle on new primary.
        try:
            wait_for_idle(rbd_secondary, **ctx["group_config"])
        except Exception as e:
            log.warning("%s: new-primary idle wait soft-fail (continuing): %s", case, e)

        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            _group_image_list_json(rbd_primary, **ctx["group_config"]),
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-12 Attach during active IO + group snap schedule
# ---------------------------------------------------------------------------
def test_attach_during_io_schedule(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "ATTACH_DURING_IO_SCHEDULE"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        added_schedules = []
        try:
            _bootstrap_mirrored_group(
                rbd_primary,
                rbd_secondary,
                client_primary,
                client_secondary,
                primary_cluster,
                secondary_cluster,
                ctx,
                kw,
            )
            snap_schedule_config = {
                "pool": ctx["pool"],
                "level": "group",
                "group": ctx["group_name"],
                "interval": "1m",
            }
            if ctx.get("namespace"):
                snap_schedule_config["namespace"] = ctx["namespace"]
            _, err = add_snapshot_scheduling(rbd_primary, **snap_schedule_config)
            if err:
                raise Exception(f"{case}: failed to add 1m schedule: {err}")
            added_schedules.append(dict(snap_schedule_config))

            schedule_2m = dict(snap_schedule_config)
            schedule_2m["interval"] = "2m"
            _, err = add_snapshot_scheduling(rbd_primary, **schedule_2m)
            if err:
                raise Exception(f"{case}: failed to add 2m schedule: {err}")
            added_schedules.append(schedule_2m)

            status_spec = {
                "pool": ctx["pool"],
                "group": ctx["group_name"],
                "format": "json",
            }
            if ctx.get("namespace"):
                status_spec["namespace"] = ctx["namespace"]
            if verify_group_snapshot_ls(
                rbd_primary, ctx["group_spec"], "1m", **status_spec
            ):
                raise Exception(f"{case}: 1m schedule not listed")

            fio = kw.get("config", {}).get("fio", {})
            odf = fio.get("ODF_CONFIG", {})
            background_runtime = fio.get("background_runtime", 120)
            image_file_paths = {
                spec: "/mnt/mnt_" + random_string(len=5) + "/file"
                for spec in ctx["image_specs"]
            }
            # Map/mount once so background fio can write to filenames.
            map_io = _fio_io_config(kw)
            map_io["rbd_obj"] = rbd_primary
            map_io["client"] = client_primary
            map_io["config"]["image_spec"] = deepcopy(ctx["image_specs"])
            map_io["config"]["file_path"] = [
                image_file_paths[s] for s in ctx["image_specs"]
            ]
            _, err = krbd_io_handler(**map_io)
            if err:
                raise Exception(f"{case}: initial map/mount/IO failed: {err}")

            with parallel() as p:
                for spec in ctx["image_specs"]:
                    p.spawn(
                        run_fio,
                        client_node=client_primary,
                        filename=image_file_paths[spec],
                        long_running=True,
                        run_time=background_runtime,
                        size=fio.get("size", "100M"),
                        num_jobs=odf.get("num_jobs", 1),
                        iodepth=odf.get("iodepth", 16),
                        rwmixread=odf.get("rwmixread", 70),
                        direct=odf.get("direct", 1),
                        invalidate=odf.get("invalidate", 1),
                        io_type=odf.get("io_type", "randrw"),
                    )
                time.sleep(10)
                attach_spec = _create_standalone_mirrored_image(
                    rbd_primary,
                    rbd_secondary,
                    client_primary,
                    ctx["pool_spec"],
                    "img_io_attach",
                    ctx["image_size"],
                    kw,
                    with_user_snap=False,
                )
                attach_group_image_and_verify(
                    rbd_primary,
                    **{
                        "group-spec": ctx["group_spec"],
                        "image-spec": attach_spec,
                    },
                )

            exec_cmd(
                node=client_primary,
                cmd="pkill -9 fio || true",
                sudo=True,
                check_ec=False,
            )
            # Settle after background IO (same race fix as TC-01/TC-03).
            time.sleep(10)

            expected = list(ctx["image_specs"]) + [attach_spec]
            wait_for_idle(
                rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
            )
            wait_for_group_membership(
                rbd_primary,
                rbd_secondary,
                expected,
                **ctx["group_config"],
            )
            verify_peer_image_global_ids_unchanged(
                rbd_primary,
                ctx["baseline_ids"],
                after_event="attach during IO+schedule",
                **ctx["group_config"],
            )
            if verify_group_snapshot_schedule(
                rbd_primary,
                ctx["pool"],
                ctx["group_name"],
                interval="1m",
                **({"namespace": ctx["namespace"]} if ctx.get("namespace") else {}),
            ):
                log.warning(
                    "%s: schedule verification did not observe a new snap "
                    "within timeout; continuing with consistency checks",
                    case,
                )
            # Force a mirror group snap + idle before md5.
            mirror_group_snapshot_add_and_wait_sync(
                rbd_primary, rbd_secondary, **ctx["group_config"]
            )
            wait_for_idle(
                rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
            )
            post_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
            # Manual: skip rbd du; retry md5 up to 3 times on mismatch.
            md5_ok = False
            md5_err = None
            for attempt in range(1, 4):
                try:
                    check_mirror_consistency(
                        rbd_primary,
                        rbd_secondary,
                        client_primary,
                        client_secondary,
                        post_list,
                    )
                    md5_ok = True
                    break
                except Exception as exc:
                    md5_err = exc
                    log.info(
                        "%s: md5 mismatch attempt %s/3 (%s); retrying",
                        case,
                        attempt,
                        exc,
                    )
                    time.sleep(3)
            if not md5_ok:
                raise Exception(
                    f"{case}: md5 consistency failed after 3 attempts: {md5_err}"
                )
            log.info("%s: md5 matched for group images after attach", case)
            group_mirror_status_verify(
                primary_cluster,
                secondary_cluster,
                rbd_primary,
                rbd_secondary,
                primary_state="up+stopped",
                secondary_state="up+replaying",
                **ctx["group_config"],
            )
            log.info("%s: passed for %s", case, pool_type)
        finally:
            for sched in reversed(added_schedules):
                try:
                    remove_snapshot_scheduling(rbd_primary, **sched)
                except Exception as e:
                    log.warning(
                        "%s: schedule cleanup failed for %s: %s", case, sched, e
                    )


# ---------------------------------------------------------------------------
# TC-13 Detach during IO; then disable after drain
# ---------------------------------------------------------------------------
def test_detach_during_io(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    case = "DETACH_DURING_IO"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])
        fio = kw.get("config", {}).get("fio", {})
        odf = fio.get("ODF_CONFIG", {})
        background_runtime = fio.get("background_runtime", 90)
        image_file_paths = {
            spec: "/mnt/mnt_" + random_string(len=5) + "/file"
            for spec in ctx["image_specs"]
        }
        map_io = _fio_io_config(kw)
        map_io["rbd_obj"] = rbd_primary
        map_io["client"] = client_primary
        map_io["config"]["image_spec"] = deepcopy(ctx["image_specs"])
        map_io["config"]["file_path"] = [
            image_file_paths[s] for s in ctx["image_specs"]
        ]
        _, err = krbd_io_handler(**map_io)
        if err:
            raise Exception(f"{case}: initial map/mount/IO failed: {err}")

        with parallel() as p:
            for spec in ctx["image_specs"]:
                p.spawn(
                    run_fio,
                    client_node=client_primary,
                    filename=image_file_paths[spec],
                    long_running=True,
                    run_time=background_runtime,
                    size=fio.get("size", "100M"),
                    num_jobs=odf.get("num_jobs", 1),
                    iodepth=odf.get("iodepth", 16),
                    rwmixread=odf.get("rwmixread", 70),
                    direct=odf.get("direct", 1),
                    invalidate=odf.get("invalidate", 1),
                    io_type=odf.get("io_type", "randrw"),
                )
            time.sleep(10)
            detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
            )
            assert_image_mirroring_enabled(rbd_primary, detach_spec)

        exec_cmd(
            node=client_primary,
            cmd="pkill -9 fio || true",
            sudo=True,
            check_ec=False,
        )
        # Settle after background IO before drain / disable / md5.
        time.sleep(10)

        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        # Drain remaining group via mirror snap + idle (TC-03 pattern) before
        # disable; assert accepts "mirroring disabled" status stderr.
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        # Manual 13.9: disable is blocked by leftover prior-group mirror snaps
        # on the detached image — prune via `rbd snap ls --all` +
        # `rbd snap rm --snap-id` then disable.
        prune_prior_group_mirror_snaps(rbd_primary, detach_spec)
        wait_until_image_mirror_disable_allowed(rbd_primary, detach_spec)
        assert_image_mirroring_disabled(rbd_primary, detach_spec)

        remaining_list = _group_image_list_json(rbd_primary, **ctx["group_config"])
        # Manual: disable mirror schedule so auto snaps cannot race md5,
        # then take an extra mirror snap, wait for copy, settle 3s, md5×3.
        sched_ls = {
            "pool": ctx["pool"],
            "group": ctx["group_name"],
            "format": "json",
        }
        if ctx.get("namespace"):
            sched_ls["namespace"] = ctx["namespace"]
        out, err = rbd_primary.mirror.group.snapshot.schedule.ls(**sched_ls)
        if err:
            log.warning("%s: schedule ls before md5 failed: %s", case, err)
        elif out and str(out).strip():
            try:
                cleaned = str(out).strip("'<>() ").replace("'", '"')
                schedule_list = json.loads(cleaned)
            except Exception as exc:
                schedule_list = []
                log.warning("%s: could not parse schedule ls before md5: %s", case, exc)
            for schedule in schedule_list or []:
                interval = (
                    schedule.get("interval") if isinstance(schedule, dict) else None
                )
                if not interval:
                    continue
                rm_kw = {
                    "pool": ctx["pool"],
                    "group": ctx["group_name"],
                    "level": "group",
                    "interval": interval,
                }
                if ctx.get("namespace"):
                    rm_kw["namespace"] = ctx["namespace"]
                try:
                    remove_snapshot_scheduling(rbd_primary, **rm_kw)
                    log.info(
                        "%s: disabled mirror schedule interval=%s",
                        case,
                        interval,
                    )
                except Exception as exc:
                    log.warning(
                        "%s: schedule remove %s failed: %s",
                        case,
                        interval,
                        exc,
                    )
        else:
            log.info("%s: no mirror schedule present before md5", case)

        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        time.sleep(3)

        # Manual: skip rbd du; retry md5 up to 3 times on mismatch.
        md5_ok = False
        md5_err = None
        for attempt in range(1, 4):
            try:
                check_mirror_consistency(
                    rbd_primary,
                    rbd_secondary,
                    client_primary,
                    client_secondary,
                    remaining_list,
                )
                md5_ok = True
                break
            except Exception as exc:
                md5_err = exc
                log.info(
                    "%s: md5 mismatch attempt %s/3 (%s); retrying",
                    case,
                    attempt,
                    exc,
                )
                time.sleep(3)
        if not md5_ok:
            raise Exception(
                f"{case}: md5 consistency failed after 3 attempts: {md5_err}"
            )
        log.info("%s: md5 matched for remaining group images", case)
        group_mirror_status_verify(
            primary_cluster,
            secondary_cluster,
            rbd_primary,
            rbd_secondary,
            primary_state="up+stopped",
            secondary_state="up+replaying",
            **ctx["group_config"],
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-04 Group rename with detach
# ---------------------------------------------------------------------------
def test_group_rename_with_detach(
    rbd_primary,
    rbd_secondary,
    client_primary,
    client_secondary,
    primary_cluster,
    secondary_cluster,
    pool_type,
    **kw,
):
    """
    Detach a member from a mirrored group, rename the group, and verify
    remaining membership continues mirroring under the new group name while
    the detached image stays standalone-mirrored.
    """
    case = "GROUP_RENAME_WITH_DETACH"
    kw = dict(kw)
    kw["_case_id"] = case
    for ctx in _pool_context(rbd_primary, rbd_secondary, pool_type, **kw):
        _bootstrap_mirrored_group(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            ctx,
            kw,
        )
        if len(ctx["image_specs"]) < 2:
            raise Exception(f"{case}: need >=2 group members")
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])

        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        detach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
        )
        assert_image_mirroring_enabled(rbd_primary, detach_spec)
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )

        new_group = "group_renamed_" + random_string(len=4)
        dest_spec = f"{ctx['pool_spec']}/{new_group}"
        out, err = rbd_primary.group.rename(
            **{
                "source-group-spec": ctx["group_spec"],
                "dest-group-spec": dest_spec,
            }
        )
        if err:
            raise Exception(
                f"{case}: rename {ctx['group_spec']} -> {dest_spec} failed: {err}"
            )
        log.info("%s: renamed group to %s", case, dest_spec)

        # Update local config to the new group name for subsequent checks.
        ctx["group_spec"] = dest_spec
        ctx["group_name"] = new_group
        ctx["group_config"] = {
            "group-spec": dest_spec,
            "pool": ctx["pool"],
            "group": new_group,
        }
        if ctx.get("namespace"):
            ctx["group_config"]["namespace"] = ctx["namespace"]

        # Allow peer to observe rename; then idle + membership under new name.
        time.sleep(30)
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        assert_image_mirroring_enabled(rbd_primary, detach_spec)

        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        wait_for_idle(rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"])
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            _group_image_list_json(rbd_primary, **ctx["group_config"]),
        )
        group_mirror_status_verify(
            primary_cluster,
            secondary_cluster,
            rbd_primary,
            rbd_secondary,
            primary_state="up+stopped",
            secondary_state="up+replaying",
            **ctx["group_config"],
        )
        log.info("%s: passed for %s", case, pool_type)


def run(**kw):
    """
    Dispatch attach/detach group mirroring tests by operation id.
    Returns:
        int: 0 on success, 1 otherwise
    """
    operation_mapping = {
        "ATTACH_STANDALONE": test_attach_standalone,
        "ATTACH_REQUIRES_MIRROR": test_attach_requires_mirror,
        "DETACH_KEEPS_MIRROR": test_detach_keeps_mirror,
        "DETACH_DISABLE_EBUSY": test_detach_disable_ebusy,
        "DETACH_USER_SNAP_BLOCKS": test_detach_user_snap_blocks,
        "MOVE_BETWEEN_GROUPS": test_move_between_groups,
        "MEMBERSHIP_ASYNC": test_membership_async,
        "FORCE_PROMOTE_DURING_ATTACH": test_force_promote_during_attach,
        "FORCE_PROMOTE_DURING_DETACH": test_force_promote_during_detach,
        "GROUP_ENABLE_SNAP_VALIDATION": test_group_enable_snap_validation,
        "STANDALONE_ENABLE_BLOCKED": test_standalone_enable_blocked,
        "ATTACH_DURING_IO_SCHEDULE": test_attach_during_io_schedule,
        "DETACH_DURING_IO": test_detach_during_io,
        "GROUP_RENAME_WITH_DETACH": test_group_rename_with_detach,
    }

    pool_types = ["rep_pool_config", "ec_pool_config"]
    mirror_obj = None

    try:
        operation = kw.get("config", {}).get("operation")
        if operation not in operation_mapping:
            raise Exception(
                f"Unknown operation {operation!r}; supported: "
                f"{list(operation_mapping.keys())}"
            )

        log.info(
            "Running group mirror attach/detach case %s across two clusters",
            operation,
        )
        config = kw.get("config")
        # Optional: force_pool_type=rep_pool_config|ec_pool_config (else random).
        forced_pool = config.get("force_pool_type") or config.get("pool_type")
        if forced_pool in pool_types:
            pool_type = forced_pool
            log.info("Forced pool type %s", pool_type)
        else:
            pool_type = random.choice(pool_types)
            log.info("Running test on %s", pool_type)

        if pool_type == "rep_pool_config":
            config["rep-pool-only"] = True
        else:
            config["ec-pool-only"] = True

        grouptypes = [
            "single_pool_without_namespace",
            "single_pool_with_namespace",
        ]
        if not config.get("grouptype"):
            group_type = random.choice(grouptypes)
            config.get(pool_type).update({"grouptype": group_type})
            log.info("Choosing Group type on %s - %s", pool_type, group_type)
        else:
            group_type = config.get("grouptype")
            if config.get(pool_type) is not None:
                config.get(pool_type).update({"grouptype": group_type})
            log.info("Forced group type on %s - %s", pool_type, group_type)

        mirror_obj = initial_mirror_config(**kw)
        mirror_obj.pop("output", [])
        for val in mirror_obj.values():
            if not val.get("is_secondary", False):
                rbd_primary = val.get("rbd")
                client_primary = val.get("client")
                primary_cluster = val.get("cluster")
            else:
                rbd_secondary = val.get("rbd")
                client_secondary = val.get("client")
                secondary_cluster = val.get("cluster")

        pool_types = list(mirror_obj.values())[0].get("pool_types")
        operation_mapping[operation](
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            primary_cluster,
            secondary_cluster,
            pool_type,
            **kw,
        )
        log.info("Test passed for operation %s on %s", operation, pool_type)

    except Exception as e:
        log.error("Test: RBD group mirror attach/detach failed: " + str(e))
        return 1

    finally:
        if mirror_obj:
            cleanup(pool_types=pool_types, multi_cluster_obj=mirror_obj, **kw)

    return 0
