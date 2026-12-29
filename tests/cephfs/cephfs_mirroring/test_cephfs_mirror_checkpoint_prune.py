"""
Validate CephFS mirroring checkpoint auto-prune (IBMCEPH-18307).

Polarion: CEPH-83633199
TC-CP-001 — Core retention (default 10, keep_count=3, keep_count=1)
TC-CP-002 — CREATED / FAILED checkpoints are never auto-pruned

Note (IBMCEPH-22788): after a sync failure path, checkpoint status may remain
CREATED rather than transitioning to FAILED. Retention assertions treat both
as non-COMPLETE.
"""

import json
import random
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_mirroring.cephfs_mirroring_utils import (
    CephfsMirroringUtils,
    checkpoint_add,
    checkpoint_ls,
    checkpoint_rm,
    reset_checkpoint_keep_count,
    restart_cephfs_mirror_daemon,
    set_checkpoint_keep_count,
    wait_for_idle,
)
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log

log = Log(__name__)

# Tiny local snaps — keep idle waits bounded for tier-1 runtime.
IDLE_TIMEOUT = 180
CKPT_TIMEOUT = 180
PRUNE_SETTLE_TIMEOUT = 120
ORCH_STOP_TIMEOUT = 120


def run(ceph_cluster, **kw):
    """TC-CP-001 / TC-CP-002 — checkpoint keep_count prune validation."""
    config = kw.get("config") or {}
    if CephfsMirroringUtils.skip_if_rhcs_below(config, min_version="10.0"):
        log.info("Skipping: requires RHCS >= 10.0 (rhbuild=%s)", config.get("rhbuild"))
        return -1

    ceph_cluster_dict = kw.get("ceph_cluster_dict")
    test_data = kw.get("test_data")
    source_cluster = ceph_cluster_dict.get("ceph1")
    target_cluster = ceph_cluster_dict.get("ceph2")
    fs_util_ceph1 = FsUtils(source_cluster, test_data=test_data)
    fs_util_ceph2 = FsUtils(target_cluster, test_data=test_data)
    fs_mirroring_utils = CephfsMirroringUtils(source_cluster, target_cluster)

    build = config.get("build", config.get("rhbuild"))
    source_clients = source_cluster.get_ceph_objects("client")
    target_clients = target_cluster.get_ceph_objects("client")
    cephfs_mirror_node = source_cluster.get_ceph_objects("cephfs-mirror")

    source_fs = "cephfs"
    target_fs = "cephfs"
    target_user = "mirror_remote"
    target_site_name = "remote_site"
    subvol_group = "subvolgroup_ckpt_prune"
    subvol_name = "subvol_ckpt_prune"
    kernel_mounting_dir = None
    mount_path = None
    subvol_path = None
    mirroring_deployed = False
    peer_caps_restricted = False

    try:
        if not source_clients or not target_clients:
            log.error("Need at least 1 client on both ceph1 and ceph2")
            return 1
        if not cephfs_mirror_node:
            log.error("No cephfs-mirror objects in source cluster inventory")
            return 1

        src = source_clients[0]
        tgt = target_clients[0]
        mirror_node = cephfs_mirror_node[0]

        fs_util_ceph1.prepare_clients(source_clients, build)
        fs_util_ceph2.prepare_clients(target_clients, build)
        fs_util_ceph1.auth_list(source_clients)
        fs_util_ceph2.auth_list(target_clients)

        fs_mirroring_utils.deploy_cephfs_mirroring(
            source_fs, src, target_fs, tgt, target_user, target_site_name
        )
        mirroring_deployed = True

        rand = "".join(
            random.choice(string.ascii_lowercase + string.digits) for _ in range(10)
        )
        kernel_mounting_dir = "/mnt/cephfs_kernel%s_1" % rand
        subvolume_paths = fs_mirroring_utils.setup_subvolumes_and_mounts(
            source_fs,
            src,
            fs_util_ceph1,
            subvol_group,
            [
                {
                    "subvol_name": "%s_1" % subvol_name,
                    "subvol_size": "5368709120",
                    "mount_type": "kernel",
                    "mount_dir": kernel_mounting_dir,
                }
            ],
        )
        subvol_path = subvolume_paths[0]
        mount_path = "%s%s" % (kernel_mounting_dir, subvol_path)
        fs_mirroring_utils.add_path_for_mirroring(src, source_fs, subvol_path)

        # Mirror context — refreshed after every daemon restart
        mirror_ctx = {}

        def refresh_mirror_ctx():
            CephfsMirroringUtils.wait_for_daemon_running(
                src, cephfs_mirror_node, ceph_cluster=source_cluster
            )
            mirror_ctx["fsid"] = fs_mirroring_utils.get_fsid(mirror_node)
            mirror_ctx["daemon_name"] = fs_mirroring_utils.get_daemon_name(src)
            if not mirror_ctx["daemon_name"]:
                raise CommandFailed(
                    "cephfs-mirror daemon not found in orch ps — "
                    "start/apply cephfs-mirror before running this test"
                )
            mirror_ctx["filesystem_id"] = fs_mirroring_utils.get_filesystem_id_by_name(
                src, source_fs
            )
            mirror_ctx["peer_uuid"] = fs_mirroring_utils.get_peer_uuid_by_name(
                src, source_fs
            )
            mirror_ctx["asok_files"] = (
                fs_mirroring_utils.get_asok_file_with_connectivity_check(
                    cephfs_mirror_node,
                    mirror_ctx["fsid"],
                    mirror_ctx["daemon_name"],
                )
            )
            if not mirror_ctx["asok_files"]:
                raise CommandFailed("No accessible cephfs-mirror asok found")
            log.info(
                "Mirror context ready: fsid=%s filesystem_id=%s peer=%s",
                mirror_ctx["fsid"],
                mirror_ctx["filesystem_id"],
                mirror_ctx["peer_uuid"],
            )

        def wait_ckpt_status(snap, want, timeout=CKPT_TIMEOUT):
            """Poll checkpoint ls until snap status contains want (e.g. complete)."""
            elapsed = 0
            while elapsed < timeout:
                ckpts = checkpoint_ls(src, source_fs, subvol_path)
                for ckpt in ckpts:
                    if ckpt.get("snap_name") != snap:
                        continue
                    status = str(ckpt.get("status") or ckpt.get("state") or "").lower()
                    log.info("checkpoint %s status=%s (want %s)", snap, status, want)
                    if want in status:
                        return ckpts
                time.sleep(10)
                elapsed += 10
            raise CommandFailed(
                "Checkpoint %s did not reach status '%s' within %ds"
                % (snap, want, timeout)
            )

        def _ckpt_status(ckpts, snap):
            for ckpt in ckpts:
                if ckpt.get("snap_name") == snap:
                    return str(ckpt.get("status") or ckpt.get("state") or "").lower()
            return ""

        def wait_non_complete(snap, timeout=CKPT_TIMEOUT):
            """Wait until checkpoint is CREATED or FAILED (IBMCEPH-22788)."""
            elapsed = 0
            while elapsed < timeout:
                ckpts = checkpoint_ls(src, source_fs, subvol_path)
                status = _ckpt_status(ckpts, snap)
                log.info("checkpoint %s status=%s (want created|failed)", snap, status)
                if "complete" in status:
                    raise CommandFailed(
                        "%s unexpectedly COMPLETE after sync-failure path: %s"
                        % (snap, status)
                    )
                if "created" in status or "failed" in status:
                    return ckpts, status
                time.sleep(10)
                elapsed += 10
            raise CommandFailed(
                "Checkpoint %s did not stay CREATED/FAILED within %ds" % (snap, timeout)
            )

        def wait_mirror_stopped(timeout=ORCH_STOP_TIMEOUT):
            """Poll orch until no cephfs-mirror daemon reports running."""
            deadline = time.time() + timeout
            while time.time() < deadline:
                out, _ = src.exec_command(
                    sudo=True,
                    cmd="ceph orch ps --daemon_type=cephfs-mirror --format json",
                    check_ec=False,
                )
                try:
                    data = json.loads(out or "[]")
                except Exception:
                    data = []
                running = [
                    d
                    for d in data
                    if str(d.get("status_desc") or "").lower() == "running"
                ]
                if not running:
                    log.info("cephfs-mirror stopped (no running daemons)")
                    return
                time.sleep(5)
            raise CommandFailed(
                "cephfs-mirror still running after orch stop within %ds" % timeout
            )

        def wait_prune_settled(fail_snap_name, keep=2, timeout=PRUNE_SETTLE_TIMEOUT):
            """Poll until fail_snap retained and COMPLETE count <= keep."""
            deadline = time.time() + timeout
            ckpts = []
            while time.time() < deadline:
                ckpts = checkpoint_ls(src, source_fs, subvol_path)
                names = [c.get("snap_name") for c in ckpts]
                complete = [
                    c.get("snap_name")
                    for c in ckpts
                    if "complete"
                    in str(c.get("status") or c.get("state") or "").lower()
                ]
                log.info(
                    "Prune settle: names=%s complete=%s (want fail retained, "
                    "len(complete)<=%s)",
                    names,
                    complete,
                    keep,
                )
                if fail_snap_name in names and len(complete) <= keep:
                    return ckpts
                time.sleep(10)
            raise CommandFailed(
                "Prune did not settle within %ds: %s"
                % (timeout, [c.get("snap_name") for c in ckpts])
            )

        def sync_and_checkpoint(snap):
            """Create snap, wait for sync, add checkpoint, wait for COMPLETE."""
            src.exec_command(sudo=True, cmd="touch %sfile_%s" % (mount_path, snap))
            src.exec_command(
                sudo=True,
                cmd="mkdir %s.snap/%s" % (mount_path, snap),
                check_ec=False,
            )
            wait_for_idle(
                fs_mirroring_utils,
                mirror_node,
                src,
                source_fs,
                subvol_path,
                expected_snap_name=snap,
                timeout=IDLE_TIMEOUT,
                fsid=mirror_ctx.get("fsid"),
                filesystem_id=mirror_ctx.get("filesystem_id"),
                asok_files=mirror_ctx.get("asok_files"),
                peer_uuid=mirror_ctx.get("peer_uuid"),
            )
            checkpoint_add(src, source_fs, subvol_path, snap)
            ckpts = wait_ckpt_status(snap, "complete")
            names = [c.get("snap_name") for c in ckpts]
            log.info("checkpoint ls after %s: %s", snap, names)
            return ckpts, names

        refresh_mirror_ctx()

        # ----------------------------------------------------------
        # TC-CP-001A: default keep_count = 10 (no config change)
        # ----------------------------------------------------------
        log.info("TC-CP-001A: default keep_count=10")
        for i in range(1, 11):
            sync_and_checkpoint("snap_%d" % i)

        _, names = sync_and_checkpoint("snap_11")
        expected = ["snap_%d" % j for j in range(2, 12)]
        if names != expected:
            raise CommandFailed(
                "keep=10 prune failed: expected %s, got %s" % (expected, names)
            )
        log.info("TC-CP-001A PASSED")

        # ----------------------------------------------------------
        # TC-CP-001B: keep_count = 3
        # Prune runs on next checkpoint add (initialize_checkpoints),
        # not merely on config set + restart.
        # ----------------------------------------------------------
        log.info("TC-CP-001B: keep_count=3")
        set_checkpoint_keep_count(
            src, 3, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        names = [c.get("snap_name") for c in checkpoint_ls(src, source_fs, subvol_path)]
        log.info("After keep=3 config+restart (prune deferred): %s", names)

        _, names = sync_and_checkpoint("snap_12")
        if names != ["snap_10", "snap_11", "snap_12"]:
            raise CommandFailed(
                "keep=3 after snap_12: expected snap_10/11/12, got %s" % names
            )
        log.info("TC-CP-001B PASSED")

        # ----------------------------------------------------------
        # TC-CP-001C: keep_count = 1
        # ----------------------------------------------------------
        log.info("TC-CP-001C: keep_count=1")
        set_checkpoint_keep_count(
            src, 1, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        names = [c.get("snap_name") for c in checkpoint_ls(src, source_fs, subvol_path)]
        log.info("After keep=1 config+restart (prune deferred): %s", names)

        _, names = sync_and_checkpoint("snap_13")
        if names != ["snap_13"]:
            raise CommandFailed(
                "keep=1 after snap_13: expected [snap_13], got %s" % names
            )
        log.info("TC-CP-001C PASSED")

        # ----------------------------------------------------------
        # TC-CP-001D: reset to default
        # ----------------------------------------------------------
        reset_checkpoint_keep_count(
            src, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        log.info("TC-CP-001 PASSED")

        # ----------------------------------------------------------
        # TC-CP-002: CREATED / FAILED never auto-pruned
        # ----------------------------------------------------------
        log.info("TC-CP-002: CREATED/FAILED never auto-pruned")
        for ckpt in checkpoint_ls(src, source_fs, subvol_path):
            if ckpt.get("snap_name"):
                checkpoint_rm(
                    src, source_fs, subvol_path, ckpt["snap_name"], check_ec=False
                )

        set_checkpoint_keep_count(
            src, 2, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        for i in range(1, 5):
            _, names = sync_and_checkpoint("cp2_snap_%d" % i)
        if names != ["cp2_snap_3", "cp2_snap_4"]:
            raise CommandFailed(
                "keep=2 prune failed: expected cp2_snap_3/4, got %s" % names
            )

        # Force non-COMPLETE: stop mirror, restrict peer-bootstrap client
        # OSD to read-only, create snap+checkpoint, restart mirror.
        fail_snap = "cp2_snap_5"
        path_key = subvol_path.rstrip("/")

        log.info("Stop mirror and restrict peer client OSD to read-only")
        src.exec_command(sudo=True, cmd="ceph orch stop cephfs-mirror")
        wait_mirror_stopped()
        # client used by peer_bootstrap create (target_user)
        tgt.exec_command(
            sudo=True,
            cmd=(
                "ceph auth caps client.%s "
                "mds 'allow rwps' mon 'allow r' "
                "osd 'allow r tag cephfs *=*' mgr 'allow r'" % target_user
            ),
        )
        peer_caps_restricted = True

        log.info("Create data + snap + checkpoint while daemon stopped")
        src.exec_command(
            sudo=True,
            cmd="dd if=/dev/zero of=%sbig_%s.img bs=1M count=128"
            % (mount_path, fail_snap),
            timeout=300,
        )
        src.exec_command(
            sudo=True,
            cmd="mkdir %s.snap/%s" % (mount_path, fail_snap),
            check_ec=False,
        )
        checkpoint_add(src, source_fs, subvol_path, fail_snap)
        ckpts = checkpoint_ls(src, source_fs, subvol_path)
        log.info("checkpoint ls with daemon stopped: %s", ckpts)
        status = _ckpt_status(ckpts, fail_snap)
        if "created" not in status:
            raise CommandFailed(
                "%s expected CREATED while daemon stopped, got '%s'"
                % (fail_snap, status)
            )

        # Prefer orch restart over start — start can leave daemon 'unknown'.
        restart_cephfs_mirror_daemon(
            src, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        # IBMCEPH-22788: may stay CREATED instead of FAILED after sync failure.
        ckpts, fail_status = wait_non_complete(fail_snap)
        log.info(
            "%s non-COMPLETE after restart: %s (IBMCEPH-22788)",
            fail_snap,
            fail_status,
        )

        # Optional MGR confirmation
        mgr_status = fs_mirroring_utils.get_mgr_mirror_status(src, source_fs)
        path_metrics = mgr_status.get("metrics", {}).get(
            path_key, {}
        ) or mgr_status.get("metrics", {}).get(subvol_path, {})
        states = [p.get("state", "") for p in path_metrics.get("peer", {}).values()]
        log.info("MGR path states after non-COMPLETE checkpoint: %s", states)

        names = [c.get("snap_name") for c in ckpts]
        if (
            fail_snap not in names
            or "cp2_snap_3" not in names
            or "cp2_snap_4" not in names
        ):
            raise CommandFailed(
                "Expected 2 COMPLETE + 1 non-COMPLETE (cp2_snap_3/4/5), got %s" % names
            )

        # Trigger prune via another checkpoint add while non-COMPLETE present
        stuck_snap = "cp2_snap_6"
        src.exec_command(sudo=True, cmd="touch %sfile_%s" % (mount_path, stuck_snap))
        src.exec_command(
            sudo=True,
            cmd="mkdir %s.snap/%s" % (mount_path, stuck_snap),
            check_ec=False,
        )
        checkpoint_add(src, source_fs, subvol_path, stuck_snap)
        ckpts = wait_prune_settled(fail_snap, keep=2)
        names = [c.get("snap_name") for c in ckpts]
        log.info("After prune trigger with non-COMPLETE present: %s", names)
        if fail_snap not in names:
            raise CommandFailed(
                "Non-COMPLETE checkpoint %s was auto-pruned" % fail_snap
            )
        complete = [
            c.get("snap_name")
            for c in ckpts
            if "complete" in str(c.get("status") or c.get("state") or "").lower()
        ]
        if len(complete) > 2:
            raise CommandFailed("keep=2 violated for COMPLETE entries: %s" % complete)
        log.info(
            "Non-COMPLETE retention PASSED: COMPLETE=%s, retained=%s (%s)",
            complete,
            fail_snap,
            fail_status,
        )

        log.info("Restore peer client OSD rw and wait for recovery")
        tgt.exec_command(
            sudo=True,
            cmd=(
                "ceph auth caps client.%s "
                "mds 'allow rwps' mon 'allow r' "
                "osd 'allow rw tag cephfs *=*' mgr 'allow r'" % target_user
            ),
        )
        peer_caps_restricted = False
        restart_cephfs_mirror_daemon(
            src, cephfs_mirror_nodes=cephfs_mirror_node, ceph_cluster=source_cluster
        )
        refresh_mirror_ctx()
        # Reach idle first (path may still be recovering), then assert snaps.
        wait_for_idle(
            fs_mirroring_utils,
            mirror_node,
            src,
            source_fs,
            subvol_path,
            timeout=600,
            fsid=mirror_ctx.get("fsid"),
            filesystem_id=mirror_ctx.get("filesystem_id"),
            asok_files=mirror_ctx.get("asok_files"),
            peer_uuid=mirror_ctx.get("peer_uuid"),
        )
        wait_ckpt_status(fail_snap, "complete", timeout=300)
        wait_ckpt_status(stuck_snap, "complete", timeout=300)

        _, names = sync_and_checkpoint("cp2_snap_7")
        if names != ["cp2_snap_6", "cp2_snap_7"]:
            raise CommandFailed(
                "Final keep=2 prune after recovery: expected cp2_snap_6/7, got %s"
                % names
            )
        log.info("TC-CP-002 PASSED")
        return 0

    except Exception as e:
        log.error(e)
        log.error(traceback.format_exc())
        return 1

    finally:
        log.info("Cleanup")
        if not source_clients or not target_clients:
            return
        src = source_clients[0]
        tgt = target_clients[0]
        try:
            if peer_caps_restricted or mirroring_deployed:
                tgt.exec_command(
                    sudo=True,
                    cmd=(
                        "ceph auth caps client.%s "
                        "mds 'allow rwps' mon 'allow r' "
                        "osd 'allow rw tag cephfs *=*' mgr 'allow r'" % target_user
                    ),
                    check_ec=False,
                )
            src.exec_command(
                sudo=True, cmd="ceph orch restart cephfs-mirror", check_ec=False
            )
            try:
                reset_checkpoint_keep_count(
                    src,
                    cephfs_mirror_nodes=cephfs_mirror_node,
                    ceph_cluster=source_cluster,
                )
            except Exception as e:
                log.warning("reset keep_count during cleanup failed: %s", e)

            if mount_path:
                snaps_out, _ = src.exec_command(
                    sudo=True,
                    cmd="ls %s.snap/ 2>/dev/null || true" % mount_path,
                    check_ec=False,
                )
                for snap in snaps_out.strip().splitlines():
                    if snap:
                        src.exec_command(
                            sudo=True,
                            cmd="rmdir %s.snap/%s" % (mount_path, snap),
                            check_ec=False,
                        )
            if kernel_mounting_dir:
                src.exec_command(
                    sudo=True,
                    cmd="umount -l %s" % kernel_mounting_dir,
                    check_ec=False,
                )
                src.exec_command(
                    sudo=True,
                    cmd="rm -rf %s" % kernel_mounting_dir,
                    check_ec=False,
                )
            if mirroring_deployed and subvol_path:
                fs_mirroring_utils.remove_path_from_mirroring(
                    src, source_fs, subvol_path
                )
                peer_uuid = fs_mirroring_utils.get_peer_uuid_by_name(src, source_fs)
                fs_mirroring_utils.destroy_cephfs_mirroring(
                    source_fs, src, target_fs, tgt, target_user, peer_uuid
                )
                fs_util_ceph1.remove_subvolume(
                    src,
                    source_fs,
                    "%s_1" % subvol_name,
                    group_name=subvol_group,
                    check_ec=False,
                )
                fs_util_ceph1.remove_subvolumegroup(
                    src, source_fs, subvol_group, check_ec=False
                )
                fs_mirroring_utils.cleanup_target_cluster(
                    tgt, target_fs=target_fs, subvolume_paths=[subvol_path]
                )
        except Exception as cleanup_err:
            log.warning("Cleanup error: %s", cleanup_err)
