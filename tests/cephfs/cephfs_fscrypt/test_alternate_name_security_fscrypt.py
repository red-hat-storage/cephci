"""
Validate ceph.alternate_name security and fscrypt regression.

Covers plan TC-3.1..3.3 and GAP-A-015 oversized setxattr errno.

Polarion: CEPH-83633211
"""

import json
import traceback

from tests.cephfs.lib import cephfs_alternate_name_utils as alt_utils
from utility.log import Log

log = Log(__name__)
XATTR = alt_utils.XATTR


def tc_privilege(ctx):
    """TC-3.1: Normal root EPERM; Backup nobody denied; Backup root OK."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    path = f"{enc}/priv_test"

    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"echo z > {path}")
    if alt_utils.setfattr(client, path, "x", check_ec=False) == 0:
        log.error("Normal root set should EPERM")
        return 1

    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"chmod 644 {path}")
    _, rc = alt_utils.exec_with_rc(
        client,
        f"sudo -u nobody setfattr -n {XATTR} -v x {path}",
        check_ec=False,
    )
    if rc == 0:
        log.error("Unprivileged set should fail")
        return 1
    if alt_utils.setfattr(client, path, "priv-ok"):
        return 1
    val, _ = alt_utils.getfattr(client, path)
    if val.strip() != "priv-ok":
        log.error("Expected priv-ok got %s", val)
        return 1
    return 0


def tc_locked_cipher_read(ctx):
    """TC-3.2: locked Normal deny; fscrypt_as=false allows ciphertext read."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    fscrypt_util = ctx["fscrypt_util"]
    path = f"{enc}/cipher_read.txt"

    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"echo plaintext-payload > {path}")
    if fscrypt_util.lock(client, enc):
        return 1

    # Cleartext path should not work while locked
    out, rc = alt_utils.exec_with_rc(client, f"cat {path}", check_ec=False)
    if rc == 0 and "plaintext-payload" in out:
        log.error("Locked+Normal unexpectedly returned plaintext")
        return 1

    # Only fscrypt_as=false
    alt_utils.set_client_mode(
        ctx["client"], backup=False, fscrypt_as=False, alt_visible=False
    )
    alt_utils.remount_fuse(ctx)
    # Find newest regular file under enc (hashed cipher_read)
    out, _ = client.exec_command(
        sudo=True,
        cmd=(
            f"find {enc} -maxdepth 1 -type f -printf '%T@ %p\\n' | sort -nr | "
            f'awk \'NR==1{{$1=""; sub(/^ /,""); print}}\''
        ),
    )
    hashed = out.strip()
    if not hashed:
        log.error("No locked file found under %s", enc)
        return 1
    client.exec_command(
        sudo=True, cmd=f"dd if='{hashed}' of=/tmp/cipher_copy.bin bs=4096"
    )
    out, rc = client.exec_command(
        sudo=True,
        cmd="grep -aq plaintext-payload /tmp/cipher_copy.bin; echo $?",
        check_ec=False,
    )
    if out.strip() == "0":
        log.error("Ciphertext copy contained plaintext")
        return 1
    log.info("Ciphertext read OK via hashed dentry %s", hashed)
    return 0


def tc_rename_long(ctx):
    """TC-3.3: rename long name under Normal unlocked; optional backup get."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    old = f"{enc}/OLD_{'O' * 200}"
    new = f"{enc}/NEW_{'N' * 200}"

    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"echo rename-me > '{old}'")
    client.exec_command(sudo=True, cmd=f"mv '{old}' '{new}'")
    client.exec_command(sudo=True, cmd=f"echo more >> '{new}'")
    out, _ = client.exec_command(sudo=True, cmd=f"cat '{new}'")
    if "rename-me" not in out or "more" not in out:
        log.error("Rename/read failed: %s", out)
        return 1

    alt_utils.set_mode_and_remount(ctx, backup=True)
    # Newest long locked file should carry alternate_name
    out, _ = client.exec_command(
        sudo=True,
        cmd=(
            f"find {enc} -maxdepth 1 -type f -printf '%T@ %p\\n' | sort -nr | "
            f'awk \'NR==1{{$1=""; sub(/^ /,""); print}}\''
        ),
    )
    newest = out.strip()
    val, rc = alt_utils.getfattr(client, newest, check_ec=False)
    # alternate_name is binary — do not .strip()
    if rc != 0 or not alt_utils.xattr_nonempty(val):
        log.error(
            "Renamed long name missing alternate_name on %s rc=%s val=%r",
            newest,
            rc,
            val,
        )
        return 1
    return 0


# ---------------------------------------------------------------------------
#
def tc_oversized_errno(ctx):
    """GAP-A-015: oversized set -> ENAMETOOLONG/E2BIG; MDS stays up."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    path = f"{enc}/oversize.dat"
    client.exec_command(sudo=True, cmd=f"touch {path}")
    for n in (8193, 1048576):
        script = (
            "python3 - <<'PY'\n"
            "import os\n"
            f"path={path!r}\n"
            f"payload=b'a'*{n}\n"
            "try:\n"
            "    os.setxattr(path, 'ceph.alternate_name', payload)\n"
            "    print('UNEXPECTED_OK')\n"
            "except OSError as e:\n"
            "    print(f'REJECT errno={e.errno}')\n"
            "PY"
        )
        out, _ = client.exec_command(sudo=True, cmd=script, check_ec=False)
        # Linux: ENAMETOOLONG=36, E2BIG=7
        if "REJECT errno=36" not in out and "REJECT errno=7" not in out:
            log.error("size %s did not reject with ENAMETOOLONG/E2BIG: %s", n, out)
            return 1
    st, _ = client.exec_command(
        sudo=True, cmd=f"ceph fs status {ctx['fs_name']} -f json", check_ec=False
    )
    try:
        mdsmap = json.loads(st).get("mdsmap", [])
        if not any(m.get("state") == "active" for m in mdsmap):
            log.error("MDS not active after oversized sets: %s", st)
            return 1
    except Exception as ex:
        log.error("fs status parse failed after oversized sets: %s raw=%s", ex, st)
        return 1
    log.info("oversized errno OK; MDS active")
    return 0


def run(ceph_cluster, **kw):
    ctx = setup_params = mount_details = None
    default_fs = "cephfs"
    cleanup = 1
    try:
        ctx, setup_params, mount_details, default_fs, cleanup = (
            alt_utils.setup_encrypted_pair(ceph_cluster, kw)
        )
        config = kw.get("config") or {}
        cases = ["privilege", "locked_cipher_read", "rename_long", "oversized_errno"]
        name = config.get("test_name", "all_tests")
        if name in cases:
            cases = [name]
        runners = {
            "privilege": tc_privilege,
            "locked_cipher_read": tc_locked_cipher_read,
            "rename_long": tc_rename_long,
            "oversized_errno": tc_oversized_errno,
        }
        failed = alt_utils.run_cases(ctx, runners, cases)
        return 1 if failed else 0
    except Exception as e:
        log.error(e)
        log.error(traceback.format_exc())
        return 1
    finally:
        if ctx:
            alt_utils.cleanup_ctx(ctx, setup_params, mount_details, default_fs, cleanup)
