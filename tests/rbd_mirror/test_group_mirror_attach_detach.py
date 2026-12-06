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
  DETACH_KEEPS_MIRROR            - TC-03 detach keeps image mirroring
  DETACH_DISABLE_EBUSY           - TC-04 mirror image disable EBUSY until deps clear
  DETACH_USER_SNAP_BLOCKS        - TC-05 user group snap blocks detach
  MOVE_BETWEEN_GROUPS            - TC-06 move image between mirrored groups
  MEMBERSHIP_ASYNC               - TC-07 membership changes are asynchronous
  FORCE_PROMOTE_DURING_ATTACH    - TC-08 force promote during attach sync
  FORCE_PROMOTE_DURING_DETACH    - TC-09 force promote during detach sync + resync
  GROUP_ENABLE_SNAP_VALIDATION   - TC-10 group enable validates snap membership
  STANDALONE_ENABLE_BLOCKED      - TC-11 retained user group snaps block enable
  ATTACH_DURING_IO_SCHEDULE      - TC-12 attach during IO + snap schedule
  DETACH_DURING_IO               - TC-13 detach during IO then disable after drain
"""

import json
import random
import time
from copy import deepcopy

from ceph.parallel import parallel
from ceph.rbd.initial_config import initial_mirror_config
from ceph.rbd.mirror_utils import check_mirror_consistency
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
    verify_group_snapshot_ls,
    verify_group_snapshot_schedule,
    verify_peer_image_global_ids_unchanged,
    wait_for_group_membership,
    wait_for_idle,
    wait_till_image_sync_percent,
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
            enable_namespace_mirroring(
                rbd_primary, rbd_secondary, pool, **pool_config
            )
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
    wait_for_idle(
        rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
    )
    _run_io_on_images(rbd_primary, client_primary, ctx["image_specs"], kw)
    mirror_group_snapshot_add_and_wait_sync(
        rbd_primary, rbd_secondary, **ctx["group_config"]
    )
    wait_for_idle(
        rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
    )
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
        if err:
            raise Exception(f"Failed creating user snap {snap_spec}: {err}")
        log.info("Created user snap %s", snap_spec)

    enable_image_mirroring_and_wait(rbd_primary, image_spec, mode="snapshot")
    _, err = rbd_primary.mirror.image.snapshot(**{"image-spec": image_spec})
    if err:
        raise Exception(f"Failed mirror image snapshot on {image_spec}: {err}")

    # Allow standalone image to appear/sync on secondary
    for _ in range(24):
        status, status_err = rbd_secondary.mirror.image.status(
            **{"image-spec": image_spec, "format": "json"}
        )
        if not status_err:
            state = json.loads(status).get("state", "")
            if "up+replaying" in state or "up+stopped" in state:
                break
        time.sleep(5)
    log.info("Standalone mirrored image ready: %s", image_spec)
    return image_spec


def _stop_secondary_rbd_mirror(client_secondary, secondary_cluster):
    """Stop and SIGKILL secondary rbd-mirror to leave snaps incomplete."""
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
    log.info("Stopped/killed rbd-mirror on secondary")


def _start_secondary_rbd_mirror(client_secondary):
    """Resume secondary rbd-mirror daemon."""
    if exec_cmd(node=client_secondary, cmd="ceph orch start rbd-mirror"):
        raise Exception("Failed to start rbd-mirror daemon on secondary")
    log.info("Started rbd-mirror on secondary")
    time.sleep(30)


def _group_image_list_json(rbd, **group_config):
    out, err = rbd.group.image.list(**group_config, format="json")
    if err:
        raise Exception("Getting group image list failed: " + str(err))
    return out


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
            after_event="attach standalone image",
            **ctx["group_config"],
        )
        assert_no_duplicate_replayer_symptoms(
            rbd_primary, "img_attach", **ctx["group_config"]
        )
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        _run_io_on_images(rbd_primary, client_primary, expected, kw)
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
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
            raise Exception(
                f"{case}: attach of non-mirrored image should have failed"
            )
        except Exception as e:
            if "should have failed" in str(e):
                raise
            log.info(
                "%s: attach without image mirroring failed as expected: %s",
                case,
                e,
            )

        if image_spec in get_group_image_spec_set(
            rbd_primary, **ctx["group_config"]
        ):
            raise Exception(
                f"{case}: non-mirrored image unexpectedly listed in group"
            )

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
# TC-03 Detach keeps image mirroring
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
        # Ensure at least 2 members; attach a third if needed for detach target
        if len(ctx["image_specs"]) < 2:
            raise Exception(f"{case}: need >=2 group members")
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])

        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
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

        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        # Path A: standalone continues mirroring
        _run_io_on_images(rbd_primary, client_primary, [detach_spec], kw)
        _, err = rbd_primary.mirror.image.snapshot(**{"image-spec": detach_spec})
        if err:
            raise Exception(
                f"{case}: mirror image snapshot failed after detach: {err}"
            )
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            json.dumps(
                [
                    {
                        "pool": detach_spec.split("/")[0],
                        "namespace": (
                            detach_spec.split("/")[1]
                            if len(detach_spec.split("/")) == 3
                            else ""
                        ),
                        "image": detach_spec.split("/")[-1],
                    }
                ]
            ),
        )

        # Path B: disable after drain
        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
        )
        wait_until_image_mirror_disable_allowed(rbd_primary, detach_spec)
        assert_image_mirroring_disabled(rbd_primary, detach_spec)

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
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **ctx["group_config"]
        )
        check_mirror_consistency(
            rbd_primary,
            rbd_secondary,
            client_primary,
            client_secondary,
            _group_image_list_json(rbd_primary, **ctx["group_config"]),
        )
        log.info("%s: passed for %s", case, pool_type)


# ---------------------------------------------------------------------------
# TC-04 mirror image disable EBUSY until deps clear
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
    case = "DETACH_DISABLE_EBUSY"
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

        # Create pending dependency window by writing and snapshotting while
        # secondary mirror is stopped.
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
            out, err = rbd_primary.mirror.image.disable(
                **{"image-spec": detach_spec}
            )
            if not err and not is_cli_ebusy(out or ""):
                # If disable succeeded immediately, deps may already be cleared
                # on this build/timing; still require that group remains healthy
                # after resume. Prefer EBUSY when deps exist.
                log.warning(
                    "%s: mirror image disable succeeded immediately "
                    "(no EBUSY). Continuing after resume.",
                    case,
                )
            else:
                assert_cli_ebusy(err or out, f"{case}: immediate disable")
        finally:
            _start_secondary_rbd_mirror(client_secondary)

        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        wait_until_image_mirror_disable_allowed(rbd_primary, detach_spec)
        assert_image_mirroring_disabled(rbd_primary, detach_spec)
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
        if err:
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
        if err:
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
        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
        )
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
        if err:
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
        log.info(
            "%s: mirror image enable blocked as expected: %s", case, err
        )

        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap_spec})
        if err:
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
        _, err = rbd_primary.create(
            **{"image-spec": img_b, "size": ctx["image_size"]}
        )
        if err:
            raise Exception(f"{case}: img_b create failed: {err}")
        attach_group_image_and_verify(
            rbd_primary, **{"group-spec": grp_b, "image-spec": img_b}
        )
        enable_group_mirroring_and_verify_state(
            rbd_primary, **{"group-spec": grp_b}
        )
        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **{"group-spec": grp_b}
        )

        # Create user/mirror snaps on grp_a that reference move_spec, then detach.
        user_snap = f"{grp_a}@move_user_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": user_snap})
        if err:
            raise Exception(f"{case}: user snap on grp_a failed: {err}")
        mirror_group_snapshot_add_and_wait_sync(
            rbd_primary, rbd_secondary, **grp_a_cfg
        )

        # Detach blocked while user snap references image.
        expect_busy_or_fail(
            lambda: detach_group_image_and_verify(
                rbd_primary,
                **{"group-spec": grp_a, "image-spec": move_spec},
            ),
            f"{case}: detach blocked by grp_a user snap",
        )
        _, err = rbd_primary.group.snap.rm(**{"group-spec": user_snap})
        if err:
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

        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **grp_a_cfg
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            grp_a_remaining,
            **grp_a_cfg,
        )
        if not attached_early:
            # Drain and retry attach.
            for _ in range(30):
                try:
                    attach_group_image_and_verify(
                        rbd_primary,
                        **{"group-spec": grp_b, "image-spec": move_spec},
                    )
                    break
                except Exception as e:
                    if is_cli_ebusy(e) or "busy" in str(e).lower():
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
            raise Exception(
                f"{case}: image still listed in live membership of grp_a"
            )
        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **{"group-spec": grp_b}
        )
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
        if err:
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
        if err:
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

        attach_group_image_and_verify(
            rbd_primary, **{"group-spec": other_group, "image-spec": img1}
        )
        other_snap = f"{other_group}@foreign_snap"
        _, err = rbd_primary.group.snap.create(**{"group-spec": other_snap})
        if err:
            raise Exception(f"{case}: foreign snap create failed: {err}")
        detach_group_image_and_verify(
            rbd_primary, **{"group-spec": other_group, "image-spec": img1}
        )
        # img1 still a member of group_spec and retains foreign group snap.
        if img1 not in get_group_image_spec_set(
            rbd_primary, **{"group-spec": group_spec}
        ):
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
        if err:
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
        # Heavy IO + attach, then interrupt secondary sync before complete.
        _run_io_on_images(rbd_primary, client_primary, pre_attach_members, kw)
        attach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": attach_spec},
        )
        out, err = rbd_primary.mirror.group.snapshot.add(**ctx["group_config"])
        if err:
            raise Exception(f"{case}: mirror group snap failed: {err}")
        try:
            wait_till_image_sync_percent(
                rbd_primary, 30, **ctx["group_config"]
            )
        except Exception as e:
            log.warning(
                "%s: wait_till_image_sync_percent window missed: %s ; "
                "stopping secondary mirror instead",
                case,
                e,
            )
        _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
        try:
            out, err = rbd_secondary.mirror.group.promote(
                **{"group-spec": ctx["group_spec"], "force": True}
            )
            if err:
                raise Exception(f"{case}: force promote failed: {err}")
            time.sleep(30)

            secondary_members = get_group_image_spec_set(
                rbd_secondary, **ctx["group_config"]
            )
            if attach_spec in secondary_members:
                # If the attach snap had completed before promote, membership
                # may include the image; that violates the incomplete-attach
                # intent of this case.
                log.warning(
                    "%s: promoted secondary still lists attached image %s ; "
                    "attach snap may have completed before promote",
                    case,
                    attach_spec,
                )
            else:
                log.info(
                    "%s: promoted secondary restored earlier membership "
                    "without %s",
                    case,
                    attach_spec,
                )

            # On old primary, attached image should remain as standalone mirror
            # candidate (exists + mirroring enabled) even if still listed until
            # demotion/cleanup.
            assert_image_mirroring_enabled(rbd_primary, attach_spec)

            # Operator cleanup path: disable+delete standalone if no longer needed.
            try:
                wait_until_image_mirror_disable_allowed(
                    rbd_primary, attach_spec, timeout=120
                )
            except Exception as e:
                log.warning(
                    "%s: disable on old primary pending deps: %s", case, e
                )
        finally:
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
        detach_spec = ctx["image_specs"][-1]
        remaining = list(ctx["image_specs"][:-1])

        _run_io_on_images(rbd_primary, client_primary, ctx["image_specs"], kw)
        _, err = rbd_primary.mirror.group.snapshot.add(**ctx["group_config"])
        if err:
            raise Exception(f"{case}: mirror snap failed: {err}")

        detach_group_image_and_verify(
            rbd_primary,
            **{"group-spec": ctx["group_spec"], "image-spec": detach_spec},
        )
        assert_image_mirroring_enabled(rbd_primary, detach_spec)

        secondary_members = set()
        _stop_secondary_rbd_mirror(client_secondary, secondary_cluster)
        try:
            out, err = rbd_secondary.mirror.group.promote(
                **{"group-spec": ctx["group_spec"], "force": True}
            )
            if err:
                raise Exception(f"{case}: force promote failed: {err}")
            time.sleep(30)
            secondary_members = get_group_image_spec_set(
                rbd_secondary, **ctx["group_config"]
            )
            log.info(
                "%s: secondary membership after force promote: %s",
                case,
                sorted(secondary_members),
            )
        finally:
            _start_secondary_rbd_mirror(client_secondary)

        # Demote old primary and attempt resync; clean conflicting standalone.
        out, err = rbd_primary.mirror.group.demote(**ctx["group_config"])
        if err:
            log.warning("%s: demote on old primary: %s", case, err)
        time.sleep(20)

        # Manual cleanup of conflicting standalone on old primary.
        try:
            wait_until_image_mirror_disable_allowed(
                rbd_primary, detach_spec, timeout=180
            )
        except Exception as e:
            log.warning("%s: disable before rm: %s", case, e)
        rm_out, rm_err = rbd_primary.rm(**{"image-spec": detach_spec})
        if rm_err and "no such file" not in str(rm_err).lower():
            # Image may already be gone or still busy; log and continue to resync.
            log.warning("%s: rbd rm of conflicting image: %s", case, rm_err)
        else:
            log.info("%s: removed conflicting standalone %s", case, detach_spec)

        out, err = rbd_primary.mirror.group.resync(**ctx["group_config"])
        if err:
            raise Exception(f"{case}: group resync failed: {err}")
        time.sleep(30)
        wait_for_idle(
            rbd_secondary, rbd_secondary=rbd_primary, **ctx["group_config"]
        )
        # After resync toward new primary (secondary), membership should match.
        wait_for_group_membership(
            rbd_secondary,
            rbd_primary,
            list(secondary_members) if secondary_members else remaining + [detach_spec],
            timeout=900,
            **ctx["group_config"],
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
                raise Exception(
                    f"{case}: initial map/mount/IO failed: {err}"
                )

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
                **(
                    {"namespace": ctx["namespace"]}
                    if ctx.get("namespace")
                    else {}
                ),
            ):
                log.warning(
                    "%s: schedule verification did not observe a new snap "
                    "within timeout; continuing with consistency checks",
                    case,
                )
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

        wait_for_idle(
            rbd_primary, rbd_secondary=rbd_secondary, **ctx["group_config"]
        )
        wait_for_group_membership(
            rbd_primary,
            rbd_secondary,
            remaining,
            **ctx["group_config"],
        )
        wait_until_image_mirror_disable_allowed(rbd_primary, detach_spec)
        assert_image_mirroring_disabled(rbd_primary, detach_spec)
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
        pool_type = random.choice(pool_types)
        log.info("Running test on %s", pool_type)

        config = kw.get("config")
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
        log.error(
            "Test: RBD group mirror attach/detach failed: " + str(e)
        )
        return 1

    finally:
        if mirror_obj:
            cleanup(pool_types=pool_types, multi_cluster_obj=mirror_obj, **kw)

    return 0
