"""
Validate offline tools fault injection.

Covers plan TC-3.1..3.4: SIGINT one-of-N, MGR restart, cli_api disable,
mid-scan pool unavailability (no false mgr 100%).

Known issue IBMCEPH-23037: a mid-scan data-pool loss can still publish a
successful Completed / 100% mgr progress event (TC-3.4,
_tc_pool_unavailable_no_false_100). Keep enabled to verify the product fix.

Polarion: CEPH-83633206
"""

import time
import traceback

from tests.cephfs.cephfs_recovery.data_scan_progress_common import (
    cleanup_fs,
    create_populated_fs,
    fail_fs,
    prepare_client,
)
from tests.cephfs.lib import cephfs_progress_utils as progress_utils
from utility.log import Log

log = Log(__name__)


def _tc_sigint_one_worker(client, recovery, fs_name, worker_m=4):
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
                scan_log=f"/tmp/ds_fault_w{n}.log",
                pid_file=f"/tmp/ds_fault_w{n}.pid",
            )
        )
    progress_utils.wait_for_event(client, "scan_extents", timeout=90)
    victim = handles[0]
    if not victim:
        return "failed to start SIGINT victim worker"
    # Prefer SIGINT; escalate if the background job ignores it.
    client.exec_command(sudo=True, cmd=f"kill -INT {victim['pid']}", check_ec=False)
    time.sleep(5)
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"kill -0 {victim['pid']} 2>/dev/null; echo $?",
        check_ec=False,
    )
    if out.strip().splitlines()[-1].strip() == "0":
        log.warning("victim %s ignored SIGINT; sending SIGTERM", victim["pid"])
        client.exec_command(
            sudo=True, cmd=f"kill -TERM {victim['pid']}", check_ec=False
        )
        time.sleep(3)
    alive = 0
    for handle in handles[1:]:
        if not handle:
            continue
        out, _ = client.exec_command(
            sudo=True,
            cmd=f"kill -0 {handle['pid']} 2>/dev/null; echo $?",
            check_ec=False,
        )
        if out.strip().splitlines()[-1].strip() == "0":
            alive += 1
        progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    progress_utils.wait_pid_exit(client, victim["pid"], timeout=120)
    log.info("SIGINT victim=%s siblings_alive=%s", victim["pid"], alive)
    if worker_m > 1 and alive < 1:
        return "remaining workers did not stay alive after victim SIGINT"
    return None


def _tc_mgr_fail(client, recovery, common, fs_name):
    progress_utils.clear_progress_events(client)
    common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
    handle = recovery.data_scan(client, fs_name=fs_name, ops="inodes", background=True)
    if not handle:
        return "failed to start background scan for mgr-fail case"
    progress_utils.wait_for_event(client, "scan_inodes", timeout=90)
    client.exec_command(sudo=True, cmd="ceph mgr fail", check_ec=False)
    time.sleep(8)
    common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
    exited = progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    console = progress_utils.read_scan_log(client, handle["log"])
    progress_utils.log_scan_console("mgr_fail", console)
    if not exited:
        return "scan did not finish after mgr fail"
    if "Traceback" in console and "abort" in console.lower():
        return "scan appears aborted after mgr fail"
    return None


def _tc_cli_api_disable(client, recovery, common, fs_name):
    progress_utils.clear_progress_events(client)
    common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
    handle = recovery.data_scan(client, fs_name=fs_name, ops="extents", background=True)
    progress_utils.wait_for_event(client, "scan_extents", timeout=90)
    common.disable_mgr_module(client, "cli_api")
    progress_utils.poll_progress(client, "scan_extents", duration=15, interval=2)
    exited = progress_utils.wait_pid_exit(client, handle["pid"], timeout=3600)
    common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
    if not exited:
        return "scan did not complete with cli_api disabled"
    return None


# Known issue IBMCEPH-23037: a mid-scan data-pool loss can still publish a
# successful Completed / 100% mgr progress event. This check verifies the fix.
def _tc_pool_unavailable_no_false_100(client, recovery, common, fs_name, data_pool):
    """Fault path: pool gone mid-scan must not publish false mgr 100%."""
    progress_utils.clear_progress_events(client)
    common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
    handle = recovery.data_scan(
        client,
        fs_name=fs_name,
        ops="extents",
        background=True,
        pools=[data_pool],
        scan_log="/tmp/ds_fault_pool.log",
        pid_file="/tmp/ds_fault_pool.pid",
    )
    if not handle:
        return "failed to start background scan for pool-unavailable case"
    progress_utils.wait_for_event(
        client, "scan_extents", timeout=120, event_type="progress"
    )
    time.sleep(5)
    # Pool delete requires mon_allow_pool_delete or the fault is never injected.
    client.exec_command(sudo=True, cmd="ceph config set mon mon_allow_pool_delete true")
    client.exec_command(
        sudo=True, cmd=f"ceph fs rm {fs_name} --yes-i-really-mean-it", check_ec=False
    )
    out, _ = client.exec_command(
        sudo=True,
        cmd=(
            f"ceph osd pool delete {data_pool} {data_pool} "
            f"--yes-i-really-really-mean-it"
        ),
        check_ec=False,
    )
    if client.node.exit_status != 0:
        return (
            f"failed to delete pool {data_pool} for fault injection "
            f"(rc={client.node.exit_status}): {out}"
        )
    progress_utils.wait_pid_exit(client, handle["pid"], timeout=600)
    console = progress_utils.read_scan_log(client, handle["log"])
    progress_utils.log_scan_console("pool_unavailable", console)
    completed = progress_utils.find_events(
        client, "scan_extents", event_type="completed"
    )
    progress_utils.sample_progress_events(client)
    false_100 = [
        e
        for e in completed
        if e.get("_percent", 0) >= 100.0 and "scan_extents" in str(e.get("message", ""))
    ]
    if false_100 and (
        "Error" in console
        or "ENOENT" in console
        or "No such file" in console
        or "Completed" in console
    ):
        return (
            "mid-scan pool failure must not publish mgr 100% / Completed success; "
            f"got {false_100}"
        )
    return None


def run(ceph_cluster, **kw):
    fs_util = client = None
    created = []  # (fs_name, mount_dir) — always deleted in finally
    try:
        fs_util, recovery, common, client, config = prepare_client(ceph_cluster, kw)
        if "num_files" not in config:
            config = dict(config)
            config["num_files"] = 5000
        ctx = create_populated_fs(fs_util, common, client, config, prefix="ds_fault")
        created.append((ctx["fs_name"], ctx.get("mount_dir")))
        fail_fs(client, ctx["fs_name"])

        errors = []
        for fn in (
            lambda: _tc_sigint_one_worker(client, recovery, ctx["fs_name"]),
            lambda: _tc_mgr_fail(client, recovery, common, ctx["fs_name"]),
            lambda: _tc_cli_api_disable(client, recovery, common, ctx["fs_name"]),
            lambda: _tc_pool_unavailable_no_false_100(
                client, recovery, common, ctx["fs_name"], ctx["data_pool"]
            ),
        ):
            err = fn()
            if err:
                errors.append(err)

        if errors:
            for err in errors:
                log.error(err)
            return 1
        log.info("fault injection checks passed")
        return 0
    except Exception as ex:
        log.error(ex)
        log.error(traceback.format_exc())
        return 1
    finally:
        if fs_util and client:
            for fs_name, mount_dir in reversed(created):
                cleanup_fs(fs_util, client, fs_name, mount_dir)
