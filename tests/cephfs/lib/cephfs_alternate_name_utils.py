"""
Reusable helpers for ceph.alternate_name (fscrypt backup mode) automation.

Reuse FscryptUtils / CephFSCommonUtils for setup/encrypt/lock/unlock.
Daemon debug enable/disable stays in suite YAML (cephfs_logs_util).
"""

import traceback

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_utilsV1 import FsUtils
from tests.cephfs.lib.cephfs_common_lib import CephFSCommonUtils
from tests.cephfs.lib.fscrypt_utils import FscryptUtils
from utility.log import Log

log = Log(__name__)

XATTR = "ceph.alternate_name"
FSCRYPT_XATTRS = ["ceph.fscrypt.auth", "ceph.fscrypt.file", "ceph.alternate_name"]


def client_supports_alternate_name(client):
    out, _ = client.exec_command(
        sudo=True,
        cmd="ceph config help client_alternate_name_visible >/dev/null 2>&1; echo $?",
        check_ec=False,
    )
    return out.strip() == "0"


def get_subvol_path(client, setup_params, sv_name):
    for sv in setup_params["sv_list"]:
        if sv["subvol_name"] == sv_name:
            cmd = f"ceph fs subvolume getpath {setup_params['fs_name']} {sv_name}"
            if sv.get("group_name"):
                cmd += f" {sv['group_name']}"
            out, _ = client.exec_command(sudo=True, cmd=cmd)
            return out.strip()
    raise CommandFailed(f"subvol {sv_name} not found in setup_params")


def set_client_mode(client, backup=False, fscrypt_as=None, alt_visible=None):
    if backup:
        fscrypt_as = False if fscrypt_as is None else fscrypt_as
        alt_visible = True if alt_visible is None else alt_visible
    else:
        if fscrypt_as is None:
            fscrypt_as = True
        if alt_visible is None:
            alt_visible = False
    client.exec_command(
        sudo=True,
        cmd=(
            f"ceph config set client client_fscrypt_as {str(fscrypt_as).lower()}; "
            f"ceph config set client client_alternate_name_visible "
            f"{str(alt_visible).lower()}"
        ),
    )


def remount_fuse(ctx):
    client = ctx["mnt_client"]
    mnt_pt = ctx["mnt_pt"]
    fs_name = ctx["fs_name"]
    subvol_path = ctx["subvol_path"]
    fs_util = ctx["fs_util"]
    client.exec_command(
        sudo=True, cmd=f"fusermount -u {mnt_pt} || umount -l {mnt_pt}", check_ec=False
    )
    fscrypt_as = (
        client.exec_command(sudo=True, cmd="ceph config get client client_fscrypt_as")[
            0
        ]
        .strip()
        .lower()
    )
    alt = (
        client.exec_command(
            sudo=True, cmd="ceph config get client client_alternate_name_visible"
        )[0]
        .strip()
        .lower()
    )
    extra = (
        f" -r {subvol_path} --client_fs {fs_name} "
        f"--client_fscrypt_as={fscrypt_as} "
        f"--client_alternate_name_visible={alt}"
    )
    fs_util.fuse_mount([client], mnt_pt + "/", extra_params=extra)


def set_mode_and_remount(ctx, backup=False, fscrypt_as=None, alt_visible=None):
    set_client_mode(
        ctx["client"], backup=backup, fscrypt_as=fscrypt_as, alt_visible=alt_visible
    )
    remount_fuse(ctx)


def unlock_enc(ctx, enc_path, encrypt_params):
    unlock_args = {}
    if encrypt_params.get("key"):
        unlock_args["key"] = encrypt_params["key"]
    return ctx["fscrypt_util"].unlock(
        ctx["mnt_client"],
        enc_path,
        ctx["mnt_pt"],
        encrypt_params["protector_id"],
        **unlock_args,
    )


def exec_with_rc(client, cmd, check_ec=True, **kw):
    """
    Run a remote command and return (stdout, exit_code).

    CephNode.exec_command returns (stdout, stderr), not an exit code. Callers that
    need the real status must read client.node.exit_status (set by exec_command).
    """
    out, _err = client.exec_command(sudo=True, cmd=cmd, check_ec=check_ec, **kw)
    return (out or ""), client.node.exit_status


def xattr_nonempty(val):
    """True if getfattr returned a non-empty value (binary-safe; do not strip)."""
    return bool(val)


def setfattr(client, path, value, check_ec=True):
    """Set ceph.alternate_name. Returns process exit code (via exit_status)."""
    _, rc = exec_with_rc(
        client,
        f"setfattr -n {XATTR} -v '{value}' '{path}'",
        check_ec=check_ec,
    )
    return rc


def getfattr(client, path, check_ec=True):
    """Get ceph.alternate_name. Returns (stdout, exit_code)."""
    out, rc = exec_with_rc(
        client,
        f"getfattr -n {XATTR} --only-values --absolute-names '{path}' 2>/dev/null",
        check_ec=check_ec,
    )
    return out, rc


def ls_names(client, path):
    out, _ = client.exec_command(sudo=True, cmd=f"ls -1 '{path}'")
    return [n for n in out.splitlines() if n.strip()]


def setxattr_bytes(client, path, payload_hex):
    """Set binary xattr via python3 on client (GAP-A-010 style). payload_hex = hexlify."""
    script = (
        "python3 - <<'PY'\n"
        "import binascii, os\n"
        f"path={path!r}\n"
        f"payload=binascii.unhexlify({payload_hex!r})\n"
        f"os.setxattr(path, {XATTR!r}, payload)\n"
        "got=os.getxattr(path, 'ceph.alternate_name')\n"
        "print('OK' if got==payload else 'MISMATCH')\n"
        "PY"
    )
    out, rc = exec_with_rc(client, script, check_ec=False)
    return out.strip(), rc


def setup_encrypted_pair(ceph_cluster, kw):
    """
    Common fixture: subvol fuse mount + two encrypted dirs sharing raw_key.
    Returns (ctx, setup_params, mount_details, default_fs, cleanup) or raises.
    """
    test_data = kw.get("test_data")
    fs_util = FsUtils(ceph_cluster, test_data=test_data)
    common = CephFSCommonUtils(ceph_cluster)
    fscrypt_util = FscryptUtils(ceph_cluster)
    erasure = (
        FsUtils.get_custom_config_value(test_data, "erasure") if test_data else False
    )
    config = kw.get("config") or {}
    clients = ceph_cluster.get_ceph_objects("client")
    if not clients:
        raise CommandFailed("need at least 1 client")
    build = config.get("build", config.get("rhbuild"))
    fs_util.prepare_clients(clients, build)
    fs_util.auth_list(clients)
    default_fs = config.get("fs_name", "cephfs")
    default_fs = default_fs if not erasure else "cephfs-ec"
    cleanup = config.get("cleanup", 1)
    client = clients[0]

    for client_tmp in clients:
        for mnt_prefix in ["/mnt/cephfs_", "/mnt/fuse_", "/mnt/kernel_", "/mnt/nfs_"]:
            if common.client_mount_cleanup(client_tmp, mount_path_prefix=mnt_prefix):
                log.error("Client old mountpoints cleanup didn't succeed")
                fs_util.reboot_node(client_tmp)

    if not client_supports_alternate_name(client):
        raise CommandFailed("client_alternate_name_visible not available on this build")

    setup_params = None
    mount_details = None
    try:
        setup_params = common.test_setup(default_fs, client)
        fs_name = setup_params["fs_name"]
        mount_details = common.test_mount(
            [client], setup_params, mnt_type_list=["fuse"]
        )
        # Sticky reuse: do not hard-fail on leftover HEALTH_WARN/ERR.
        rc = common.wait_for_healthy_ceph(client, 60)
        if rc:
            log.warning("cluster not HEALTH_OK after setup (rc=%s); continuing", rc)

        sv_name = [s for s in mount_details if "sv_def" in s][0]
        mnt_client = mount_details[sv_name]["fuse"]["mnt_client"]
        mnt_pt = mount_details[sv_name]["fuse"]["mountpoint"].rstrip("/")
        subvol_path = get_subvol_path(client, setup_params, sv_name)

        if fscrypt_util.setup(mnt_client, mnt_pt):
            raise CommandFailed(f"fscrypt setup failed on {mnt_pt}")

        key_path = f"{mnt_pt}/altname_test.key"
        mnt_client.exec_command(
            sudo=True, cmd=f"head --bytes=32 /dev/urandom > {key_path}"
        )
        src_enc = f"{mnt_pt}/encrypted_src"
        tgt_enc = f"{mnt_pt}/encrypted_tgt"
        mnt_client.exec_command(sudo=True, cmd=f"mkdir -p {src_enc} {tgt_enc}")
        src_params = fscrypt_util.encrypt(
            mnt_client,
            src_enc,
            mnt_pt,
            protector_source="raw_key",
            protector_name="altname_src",
            protector_key=key_path,
        )
        if src_params == 1:
            raise CommandFailed("encrypt source failed")
        tgt_params = fscrypt_util.encrypt(
            mnt_client,
            tgt_enc,
            mnt_pt,
            protector_source="raw_key",
            protector_name="altname_tgt",
            protector_key=key_path,
        )
        if tgt_params == 1:
            raise CommandFailed("encrypt target failed")

        ctx = {
            "fs_util": fs_util,
            "fscrypt_util": fscrypt_util,
            "cephfs_common_utils": common,
            "client": client,
            "mnt_client": mnt_client,
            "mnt_pt": mnt_pt,
            "fs_name": fs_name,
            "subvol_path": subvol_path,
            "src_enc": src_enc,
            "tgt_enc": tgt_enc,
            "src_params": src_params,
            "tgt_params": tgt_params,
            "key_path": key_path,
        }
        return ctx, setup_params, mount_details, default_fs, cleanup
    except Exception:
        log.error("setup_encrypted_pair failed; cleaning partial setup")
        try:
            set_client_mode(client, backup=False)
        except Exception as ex:
            log.warning("restore client mode after setup fail: %s", ex)
        if setup_params and mount_details:
            try:
                common.test_cleanup(client, setup_params, mount_details)
                fs_util.remove_fs(client, default_fs)
            except Exception as ex:
                log.warning("partial setup cleanup failed: %s", ex)
        raise


def cleanup_ctx(ctx, setup_params, mount_details, default_fs, cleanup):
    if not ctx:
        return
    client = ctx.get("client")
    if client:
        try:
            set_client_mode(client, backup=False)
            log.info("restored client_fscrypt_as / client_alternate_name_visible")
        except Exception as ex:
            log.warning("failed to restore client mode: %s", ex)
    if cleanup and client and setup_params and mount_details:
        try:
            ctx["cephfs_common_utils"].test_cleanup(client, setup_params, mount_details)
            ctx["fs_util"].remove_fs(client, default_fs)
        except Exception as ex:
            log.error("Cleanup error: %s", ex)


def run_cases(ctx, runners, case_names):
    """Run named cases; restore Normal+unlock src between cases. Return failed names."""
    failed = []
    for name in case_names:
        log.info("\n\n============ %s ============\n", name)
        try:
            status = runners[name](ctx)
        except Exception as ex:
            log.error("%s raised: %s", name, ex)
            log.error(traceback.format_exc())
            status = 1
        if status:
            log.error("Test %s FAILED", name)
            failed.append(name)
        else:
            log.info("Test %s PASSED", name)
        try:
            set_mode_and_remount(ctx, backup=False)
            unlock_enc(ctx, ctx["src_enc"], ctx["src_params"])
        except Exception as ex:
            log.warning("inter-case restore failed: %s", ex)
    return failed
