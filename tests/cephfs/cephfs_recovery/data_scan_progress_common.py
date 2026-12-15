"""
Shared setup/teardown for cephfs-data-scan progress harness.

Disposable FS only. No daemon debug helpers here.
"""

import secrets
import string
import time

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_utilsV1 import FsUtils
from tests.cephfs.lib.cephfs_common_lib import CephFSCommonUtils
from tests.cephfs.lib.cephfs_recovery_lib import FSRecovery
from utility.log import Log
from utility.retry import retry

log = Log(__name__)


def unique_name(prefix="dsprog"):
    suffix = "".join(
        secrets.choice(string.ascii_lowercase + string.digits) for _ in range(6)
    )
    return f"{prefix}_{suffix}"


def prepare_client(ceph_cluster, kw):
    test_data = kw.get("test_data")
    fs_util = FsUtils(ceph_cluster, test_data=test_data)
    common = CephFSCommonUtils(ceph_cluster)
    recovery = FSRecovery(ceph_cluster)
    config = kw.get("config") or {}
    clients = ceph_cluster.get_ceph_objects("client")
    if not clients:
        raise CommandFailed("need at least one client")
    build = config.get("build", config.get("rhbuild"))
    fs_util.prepare_clients(clients, build)
    fs_util.auth_list(clients)
    return fs_util, recovery, common, clients[0], config


def create_populated_fs(fs_util, common, client, config, prefix="dsprog"):
    """
    Create disposable FS, mount, write files, umount.
    config keys: num_files (default 2000), file_size_kb (default 64), num_dirs (default 4)
    Returns dict with fs_name, data_pool, mount_dir (unmounted), num_files.
    """
    fs_name = unique_name(prefix)
    mount_dir = None
    num_files = int(config.get("num_files", 2000))
    file_size_kb = int(config.get("file_size_kb", 64))
    num_dirs = int(config.get("num_dirs", 4))
    files_per_dir = max(1, num_files // num_dirs)

    try:
        fs_util.create_fs(client, fs_name)
        # Dedicated MDS service must match the FS name (avoid orphan mds.* leftovers).
        client.exec_command(sudo=True, cmd=f"ceph orch apply mds {fs_name}")
        retry_mds = retry(CommandFailed, tries=6, delay=20)(fs_util.get_mds_status)
        retry_mds(client, 1, vol_name=fs_name, expected_status="active")
        mount_dir = "/mnt/" + unique_name("mnt")
        retry_mount = retry(CommandFailed, tries=3, delay=20)(fs_util.fuse_mount)
        retry_mount(
            [client],
            mount_dir,
            new_client_hostname="admin",
            extra_params=f" --client_fs {fs_name}",
        )

        for d in range(num_dirs):
            dpath = f"{mount_dir}/d{d}"
            client.exec_command(sudo=True, cmd=f"mkdir -p '{dpath}'")
            # compact create: small files enough to exercise progress telemetry
            client.exec_command(
                sudo=True,
                cmd=(
                    f"python3 - <<'PY'\n"
                    f"import os\n"
                    f"path={dpath!r}\n"
                    f"n={files_per_dir}\n"
                    f"sz={file_size_kb}*1024\n"
                    f"payload=b'x'*min(sz, 4096)\n"
                    f"for i in range(n):\n"
                    f"    with open(f'{{path}}/f{{i}}.dat','wb') as fh:\n"
                    f"        left=sz\n"
                    f"        while left>0:\n"
                    f"            chunk=payload if left>=len(payload) else payload[:left]\n"
                    f"            fh.write(chunk)\n"
                    f"            left-=len(chunk)\n"
                    f"PY"
                ),
                timeout=600,
            )

        client.exec_command(sudo=True, cmd=f"umount '{mount_dir}'", check_ec=False)
        data_pool = f"cephfs.{fs_name}.data"
        log.info(
            "created disposable fs %s files~%s pool=%s",
            fs_name,
            num_files,
            data_pool,
        )
        common.enable_mgr_module(client, "cli_api", conf_enabled="mgr/cli_api/enabled")
        return {
            "fs_name": fs_name,
            "data_pool": data_pool,
            "mount_dir": mount_dir,
            "num_files": files_per_dir * num_dirs,
        }
    except Exception:
        log.error("create_populated_fs failed for %s; cleaning up", fs_name)
        cleanup_fs(fs_util, client, fs_name, mount_dir)
        raise


def fail_fs(client, fs_name):
    client.exec_command(sudo=True, cmd=f"ceph fs fail {fs_name}")
    time.sleep(5)


def set_joinable(client, fs_name, value=True):
    flag = "true" if value else "false"
    client.exec_command(sudo=True, cmd=f"ceph fs set {fs_name} joinable {flag}")


def cleanup_fs(fs_util, client, fs_name, mount_dir=None):
    """Always best-effort delete disposable FS + matching mds.<fs_name> orch service."""
    if not fs_name:
        return
    if mount_dir:
        client.exec_command(sudo=True, cmd=f"umount '{mount_dir}'", check_ec=False)
        client.exec_command(sudo=True, cmd=f"rm -rf -- '{mount_dir}'", check_ec=False)
    try:
        set_joinable(client, fs_name, True)
    except Exception as ex:
        log.warning("set_joinable(%s) during cleanup failed: %s", fs_name, ex)
    try:
        # Best-effort even if fault paths already deleted the volume.
        fs_util.remove_fs(client, fs_name, validate=False, check_ec=False)
        log.info("removed disposable FS %s", fs_name)
    except Exception as ex:
        log.warning("remove_fs %s failed: %s", fs_name, ex)
    try:
        client.exec_command(
            sudo=True, cmd=f"ceph orch rm mds.{fs_name}", check_ec=False
        )
        log.info("removed orch service mds.%s", fs_name)
    except Exception as ex:
        log.warning("orch rm mds.%s failed: %s", fs_name, ex)
