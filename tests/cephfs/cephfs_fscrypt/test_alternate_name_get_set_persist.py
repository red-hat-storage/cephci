"""
Validate ceph.alternate_name get/set, blind replication and persistence.

Covers plan TC-1.1..1.3, TC-2.1, TC-2.3, TC-2.4 and GAP sticky steps
(GAP-A-014 single-flag matrix, GAP-A-010 binary/NUL, GAP-A-013 remount+MDS).

Polarion: CEPH-83633210
"""

import binascii
import secrets
import time
import traceback

from tests.cephfs.lib import cephfs_alternate_name_utils as alt_utils
from utility.log import Log

log = Log(__name__)
XATTR = alt_utils.XATTR
FSCRYPT_XATTRS = alt_utils.FSCRYPT_XATTRS


def tc_config_gate(ctx):
    """TC-1.1: Normal -> EPERM/ENODATA; Backup -> set/get succeed."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    testf = f"{enc}/gate_file"

    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"echo hello > {testf}")

    rc = alt_utils.setfattr(client, testf, "x", check_ec=False)
    if rc == 0:
        log.error("Normal mode setxattr unexpectedly succeeded")
        return 1
    get_out, get_rc = alt_utils.getfattr(client, testf, check_ec=False)
    if get_rc == 0 and get_out.strip():
        log.error("Normal mode getxattr unexpectedly returned data: %s", get_out)
        return 1
    log.info("Normal mode: set denied, get empty/ENODATA as expected")

    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    if alt_utils.setfattr(client, testf, "gate-ok"):
        log.error("Backup mode setxattr failed")
        return 1
    val, rc = alt_utils.getfattr(client, testf)
    if rc or val.strip() != "gate-ok":
        log.error("Backup get mismatch: %s rc=%s", val, rc)
        return 1
    return 0


def tc_short_vs_long(ctx):
    """TC-1.2: short -> ENODATA; long file/dir -> non-empty alternate_name."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]

    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])

    short = f"{enc}/{'S' * 50}"
    longf = f"{enc}/{'F' * 220}"
    longd = f"{enc}/{'D' * 200}"
    client.exec_command(sudo=True, cmd=f"echo short > '{short}'")
    client.exec_command(sudo=True, cmd=f"echo longf > '{longf}'")
    client.exec_command(sudo=True, cmd=f"mkdir -p '{longd}'")

    # Backup + locked listing for get (as in manual locked get)
    alt_utils.set_mode_and_remount(ctx, backup=True)
    # Do not unlock — use locked dentries from ls
    locked_names = alt_utils.ls_names(client, enc)
    if len(locked_names) < 3:
        log.error("Expected locked dentries, got: %s", locked_names)
        return 1

    # Identify by type: one dir among locked names, longest file = longf, shorter = short
    dirs = []
    files = []
    for name in locked_names:
        path = f"{enc}/{name}"
        out, _ = client.exec_command(
            sudo=True, cmd=f"test -d '{path}' && echo DIR || echo FILE"
        )
        if out.strip() == "DIR":
            dirs.append(path)
        else:
            files.append((len(name), path))
    files.sort()
    if not files or not dirs:
        log.error(
            "Could not classify locked short/long file/dir: files=%s dirs=%s",
            files,
            dirs,
        )
        return 1

    short_path = files[0][1]
    longf_path = files[-1][1]
    longd_path = dirs[0]

    # Prefer a locked file with empty alternate_name for the short-name check
    found_empty = False
    for _, p in files:
        v, r = alt_utils.getfattr(client, p, check_ec=False)
        if r != 0 or not alt_utils.xattr_nonempty(v):
            short_path = p
            found_empty = True
            break
    if not found_empty:
        log.error("No short file with empty alternate_name among %s", files)
        return 1
    log.info("SHORT path %s -> ENODATA/empty OK", short_path)

    val_f, rc_f = alt_utils.getfattr(client, longf_path, check_ec=False)
    val_d, rc_d = alt_utils.getfattr(client, longd_path, check_ec=False)
    # alternate_name is binary ciphertext — do not .strip()
    if rc_f != 0 or not alt_utils.xattr_nonempty(val_f):
        log.error("Long file missing alternate_name: rc=%s val=%r", rc_f, val_f)
        return 1
    if rc_d != 0 or not alt_utils.xattr_nonempty(val_d):
        log.error("Long dir missing alternate_name: rc=%s val=%r", rc_d, val_d)
        return 1
    log.info("Long file/dir have non-empty ceph.alternate_name")
    return 0


def tc_set_rules(ctx):
    """TC-1.3: same value OK; different -> EPERM; remove -> EINVAL."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    path = f"{enc}/set_rules_file"

    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"touch {path}")

    if alt_utils.setfattr(client, path, "blobA"):
        return 1
    val, _ = alt_utils.getfattr(client, path)
    if val.strip() != "blobA":
        log.error("Expected blobA, got %s", val)
        return 1
    if alt_utils.setfattr(client, path, "blobA"):
        log.error("Re-set same blobA failed")
        return 1
    rc = alt_utils.setfattr(client, path, "blobB", check_ec=False)
    if rc == 0:
        log.error("Different value set should be EPERM")
        return 1
    val, _ = alt_utils.getfattr(client, path)
    if val.strip() != "blobA":
        log.error("Value changed after rejected set: %s", val)
        return 1
    _, rc = alt_utils.exec_with_rc(
        client, f"setfattr -x {XATTR} {path}", check_ec=False
    )
    if rc == 0:
        log.error("Remove alternate_name should be EINVAL")
        return 1
    val, _ = alt_utils.getfattr(client, path)
    if val.strip() != "blobA":
        log.error("Value changed after remove attempt: %s", val)
        return 1
    return 0


def tc_hardlink_libcephfs(ctx):
    """
    TC-2.3: per-dentry alternate_name via libcephfs path API.
    Fuse getfattr on hardlinks is expected ENOTSUP (not asserted as failure).
    """
    client = ctx["mnt_client"]
    # Use non-encrypted paths under mount (plain dirs) — matches PR unit test intent;
    # libcephfs paths are under the subvolume.
    alt_utils.set_mode_and_remount(ctx, backup=True)

    # python3-cephfs is installed via suite install_packages.
    script = r"""
import errno, os, sys, cephfs

XATTR = b"ceph.alternate_name"
fs_name = sys.argv[1].encode()
root = sys.argv[2].encode()  # subvol path in cephfs
DIR_A = root + b"/altname_hl_a"
DIR_B = root + b"/altname_hl_b"
FILE = DIR_A + b"/file"
LINK = DIR_B + b"/link"

def get(c, path):
    try:
        return c.getxattr(path, XATTR, size=256)
    except Exception as e:
        if getattr(e, "errno", None) in (errno.ENODATA, 61) or e.__class__.__name__ == "NoData":
            return None
        raise

c = cephfs.LibCephFS(conffile=b"/etc/ceph/ceph.conf")
try:
    c.conf_read_file()
except Exception:
    pass
c.conf_set(b"client_fscrypt_as", b"false")
c.conf_set(b"client_alternate_name_visible", b"true")
try:
    c.mount(mount_root=b"/", filesystem_name=fs_name)
except TypeError:
    c.mount(b"/", filesystem_name=fs_name.decode())

for p in (LINK, FILE):
    try:
        c.unlink(p)
    except Exception:
        pass
for d in (DIR_A, DIR_B):
    try:
        c.rmdir(d)
    except Exception:
        pass

c.mkdir(DIR_A, 0o755)
c.mkdir(DIR_B, 0o755)
fd = c.open(FILE, os.O_CREAT | os.O_RDWR, 0o644)
c.close(fd)
c.link(FILE, LINK)

c.setxattr(LINK, XATTR, b"from-A", 0)
assert get(c, LINK) == b"from-A", get(c, LINK)
assert get(c, FILE) is None, get(c, FILE)
c.setxattr(FILE, XATTR, b"from-B", 0)
assert get(c, FILE) == b"from-B", get(c, FILE)
assert get(c, LINK) == b"from-A", get(c, LINK)
print("PASS_LIBCEPHFS_HARDLINK")
c.unlink(LINK)
c.unlink(FILE)
c.rmdir(DIR_B)
c.rmdir(DIR_A)
c.unmount()
c.shutdown()
"""
    remote = f"/tmp/test_altname_hardlink_{secrets.token_hex(4)}.py"
    client.exec_command(sudo=True, cmd=f"cat > {remote} << 'PYEOF'\n{script}\nPYEOF")
    out, rc = alt_utils.exec_with_rc(
        client,
        f"python3 {remote} {ctx['fs_name']} {ctx['subvol_path']}",
        check_ec=False,
    )
    log.info(out)
    if rc != 0 or "PASS_LIBCEPHFS_HARDLINK" not in out:
        log.error(
            "libcephfs hardlink alternate_name validation failed rc=%s out=%s", rc, out
        )
        return 1
    return 0


def tc_blind_restore_same_cluster(ctx):
    """
    TC-2.1 adapted to single cluster: Backup remount (no keys), export hashed
    dentries + ceph.alternate_name, recreate on target, unlock, restore
    plaintext content, compare tree + sha256.

    Work dir uses a long name so it appears in the locked listing. Discover it
    by inode after remount. Only copy ceph.alternate_name (not fscrypt.auth/file).
    """
    client = ctx["mnt_client"]
    src = ctx["src_enc"]
    tgt = ctx["tgt_enc"]
    tag = secrets.token_hex(4)
    staging = f"/tmp/fscrypt_blind_export_{tag}"
    src_tree = f"/tmp/src_tree_{tag}.txt"
    src_sha = f"/tmp/src_sha256_{tag}.txt"
    # Long top dir so locked readdir shows a hashed dentry we can find by inode.
    work_name = f"e2e_{tag}_" + ("W" * 180)
    work = f"{src}/{work_name}"
    tgt_work = f"{tgt}/{work_name}"
    med = "M" * 100 + ".txt"
    exact255 = "E" * 251 + ".txt"
    longdir = "DIR" * 70
    export_remote = f"/tmp/blind_export_{tag}.py"
    import_remote = f"/tmp/blind_import_{tag}.py"

    # --- Create unlocked; snapshot cleartext tree/hashes and file bytes ---
    alt_utils.set_mode_and_remount(ctx, backup=False)
    if alt_utils.unlock_enc(ctx, src, ctx["src_params"]):
        log.error("unlock src failed before dataset create")
        return 1
    client.exec_command(sudo=True, cmd=f"rm -rf '{staging}'")
    # Remove any prior e2e_* dirs from earlier runs on this sticky mount.
    client.exec_command(
        sudo=True,
        cmd=f"rm -rf '{work}'; ls -1d '{src}'/e2e_* 2>/dev/null | xargs -r rm -rf",
        check_ec=False,
    )
    for cmd in (
        f"mkdir -p '{work}/nest/a/b'",
        f"echo data-short > '{work}/short.txt'",
        f"echo data-med > '{work}/{med}'",
        f"echo data-255 > '{work}/nest/a/{exact255}'",
        f"mkdir -p '{work}/nest/{longdir}/sub'",
        f"echo nested > '{work}/nest/{longdir}/sub/x.bin'",
    ):
        client.exec_command(sudo=True, cmd=cmd)
    ino_out, _ = client.exec_command(sudo=True, cmd=f"stat -c %i '{work}'")
    work_ino = (ino_out or "").strip()
    if not work_ino.isdigit():
        log.error("failed to stat work inode: %r", ino_out)
        return 1
    client.exec_command(
        sudo=True,
        cmd=(
            f"find '{work}' | sort > {src_tree}; "
            f"find '{work}' -type f -print0 | xargs -0 sha256sum > {src_sha}; "
            f"mkdir -p '{staging}/plaintext' && cp -a '{work}/.' '{staging}/plaintext/'"
        ),
    )
    log.info("created work=%s ino=%s", work, work_ino)

    # --- Backup remount (drops keys = locked view); discover work by inode ---
    alt_utils.set_mode_and_remount(ctx, backup=True)
    found, find_rc = alt_utils.exec_with_rc(
        client,
        f"find '{src}' -maxdepth 1 -inum {work_ino} 2>/dev/null",
        check_ec=False,
    )
    export_root = (found or "").strip().splitlines()
    export_root = export_root[0] if export_root else ""
    log.info("inode find rc=%s export_root=%r", find_rc, export_root)
    if not export_root:
        locked_names = alt_utils.ls_names(client, src)
        log.error(
            "could not find work ino=%s under %s; ls=%s",
            work_ino,
            src,
            locked_names[:30],
        )
        return 1

    # Export paths relative to enc root so the hashed work dir name is included.
    export_script = f"""
import os, json, base64
enc = {src!r}
root = {export_root!r}
out = {staging!r}
os.makedirs(out, exist_ok=True)
print("export_root", root, "isdir", os.path.isdir(root), "ls", os.listdir(root)[:20])
meta = []
# Include the work directory itself (hashed basename + alternate_name).
work_rel = os.path.relpath(root, enc).replace(os.sep, "/")
work_entry = {{"rel": work_rel, "is_dir": True, "alternate_name": None}}
try:
    work_entry["alternate_name"] = base64.b64encode(
        os.getxattr(root, "ceph.alternate_name")
    ).decode()
except OSError:
    pass
meta.append(work_entry)
for dirpath, dirnames, filenames in os.walk(root):
    rel = os.path.relpath(dirpath, enc).replace(os.sep, "/")
    if rel != work_rel:
        entry = {{"rel": rel, "is_dir": True, "alternate_name": None}}
        try:
            entry["alternate_name"] = base64.b64encode(
                os.getxattr(dirpath, "ceph.alternate_name")
            ).decode()
        except OSError:
            pass
        meta.append(entry)
    for fn in filenames:
        sp = os.path.join(dirpath, fn)
        rel_path = rel + "/" + fn
        entry = {{"rel": rel_path, "is_dir": False, "alternate_name": None}}
        try:
            entry["alternate_name"] = base64.b64encode(
                os.getxattr(sp, "ceph.alternate_name")
            ).decode()
        except OSError:
            pass
        meta.append(entry)
open(os.path.join(out, "manifest.json"), "w").write(json.dumps(meta, indent=2))
print("exported", len(meta))
print("sample", [e["rel"][:80] for e in meta[:5]])
"""
    client.exec_command(
        sudo=True, cmd=f"cat > {export_remote} << 'PYEOF'\n{export_script}\nPYEOF"
    )
    out, rc = alt_utils.exec_with_rc(
        client, f"python3 {export_remote} 2>&1", check_ec=False
    )
    log.info(out)
    if rc != 0 or "exported" not in (out or ""):
        log.error("Export failed rc=%s out=%s", rc, out)
        return 1
    try:
        n_export = int(
            [ln for ln in out.splitlines() if ln.startswith("exported ")][0].split()[1]
        )
    except (IndexError, ValueError):
        n_export = 0
    if n_export < 3:
        log.error("Export too small (%s entries); locked walk likely failed", n_export)
        return 1

    # --- Locked Backup import under tgt enc root (same hashed rel paths) ---
    import_script = f"""
import os, json, base64
tgt_enc = {tgt!r}
inp = {staging!r}
meta = json.load(open(os.path.join(inp, "manifest.json")))
assert meta, "empty manifest"
# Drop any prior import of this tree (hashed top name is meta[0]).
top = meta[0]["rel"].split("/")[0]
os.system("rm -rf " + os.path.join(tgt_enc, top))
for e in meta:
    if not e["is_dir"]:
        continue
    path = os.path.join(tgt_enc, e["rel"])
    os.makedirs(path, exist_ok=True)
    if e.get("alternate_name"):
        try:
            os.setxattr(
                path, "ceph.alternate_name", base64.b64decode(e["alternate_name"])
            )
        except OSError as ex:
            print("setxattr dir warn", path, ex)
for e in meta:
    if e["is_dir"]:
        continue
    path = os.path.join(tgt_enc, e["rel"])
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)
    open(path, "wb").close()
    if e.get("alternate_name"):
        try:
            os.setxattr(
                path, "ceph.alternate_name", base64.b64decode(e["alternate_name"])
            )
        except OSError as ex:
            print("setxattr file warn", path, ex)
print("imported", len(meta))
"""
    client.exec_command(
        sudo=True, cmd=f"cat > {import_remote} << 'PYEOF'\n{import_script}\nPYEOF"
    )
    out, rc = alt_utils.exec_with_rc(
        client, f"python3 {import_remote} 2>&1", check_ec=False
    )
    log.info(out)
    if rc != 0 or "imported" not in (out or ""):
        log.error("Import failed rc=%s out=%s", rc, out)
        return 1

    tgt_tree = f"/tmp/tgt_tree_{tag}.txt"
    tgt_sha = f"/tmp/tgt_sha256_{tag}.txt"
    src_rel = f"/tmp/src_rel_{tag}.txt"
    tgt_rel = f"/tmp/tgt_rel_{tag}.txt"
    src_h = f"/tmp/src_h_{tag}.txt"
    tgt_h = f"/tmp/tgt_h_{tag}.txt"

    # --- Unlock target: names must decrypt; then restore plaintext content ---
    alt_utils.set_mode_and_remount(ctx, backup=False)
    if alt_utils.unlock_enc(ctx, tgt, ctx["tgt_params"]):
        log.error("unlock tgt failed before tree compare")
        return 1
    probe = f"{tgt_work}/nest/{longdir}/sub/x.bin"
    _, probe_rc = alt_utils.exec_with_rc(client, f"test -f '{probe}'", check_ec=False)
    if probe_rc != 0:
        ls_out, _ = client.exec_command(
            sudo=True, cmd=f"find '{tgt}' 2>/dev/null | head -50", check_ec=False
        )
        log.error(
            "tgt still looks locked after unlock; missing %s; find=\n%s",
            probe,
            ls_out,
        )
        return 1

    out, rc = alt_utils.exec_with_rc(
        client,
        (
            f"cp -a '{staging}/plaintext/.' '{tgt_work}/' && "
            f"find '{tgt_work}' | sort > {tgt_tree} && "
            f"find '{tgt_work}' -type f -print0 | xargs -0 sha256sum > {tgt_sha} && "
            f"sed 's|.*/{work_name}||' {src_tree} | sort > {src_rel} && "
            f"sed 's|.*/{work_name}||' {tgt_tree} | sort > {tgt_rel}"
        ),
        check_ec=False,
    )
    if rc != 0:
        log.error("content restore / tree capture failed rc=%s out=%s", rc, out)
        return 1
    out, rc = alt_utils.exec_with_rc(
        client, f"diff -u {src_rel} {tgt_rel}", check_ec=False
    )
    if rc != 0:
        log.error("TREE mismatch:\n%s", out)
        return 1
    client.exec_command(
        sudo=True,
        cmd=(
            'awk \'{n=$NF; sub(".*/","",n); print $1, n}\' '
            f"{src_sha} | sort > {src_h}; "
            'awk \'{n=$NF; sub(".*/","",n); print $1, n}\' '
            f"{tgt_sha} | sort > {tgt_h}"
        ),
    )
    out, rc = alt_utils.exec_with_rc(client, f"diff -u {src_h} {tgt_h}", check_ec=False)
    if rc != 0:
        log.error("HASH mismatch:\n%s", out)
        return 1
    log.info("Blind restore tree+hash compare succeeded")
    return 0


def tc_config_gate_single_flags(ctx):
    """GAP-A-014 / TC-1.1 steps 3-4: each flag alone denies; both allow."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    path = f"{enc}/gate_single"
    alt_utils.set_mode_and_remount(ctx, backup=False)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"echo x > {path}")
    matrix = [
        ("visible_only", dict(backup=False, fscrypt_as=True, alt_visible=True)),
        ("fscrypt_as_only", dict(backup=False, fscrypt_as=False, alt_visible=False)),
        ("backup_both", dict(backup=True)),
    ]
    for name, kwargs in matrix:
        alt_utils.set_mode_and_remount(ctx, **kwargs)
        # Remount drops fscrypt unlock; restore plaintext path before set/get.
        alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
        rc = alt_utils.setfattr(client, path, f"v-{name}", check_ec=False)
        val, grc = alt_utils.getfattr(client, path, check_ec=False)
        if name == "backup_both":
            if rc != 0 or (val or "").strip() != f"v-{name}":
                log.error("%s failed rc=%s val=%s", name, rc, val)
                return 1
        else:
            if rc == 0 or (grc == 0 and (val or "").strip()):
                log.error("%s should deny set/get, rc=%s val=%s", name, rc, val)
                return 1
        log.info("%s OK", name)
    return 0


def tc_binary_nul_roundtrip(ctx):
    """GAP-A-010: binary/NUL set->get via python os.setxattr on backup mount."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    cases = {
        "nul_edges": bytes([0]) + b"pre" + bytes([0, 0]) + b"post" + bytes([0]),
        "high_bit": bytes(range(128, 256)),
        "single_nul": bytes([0]),
        "all_nul_16": bytes(16),
    }
    for name, payload in cases.items():
        path = f"{enc}/bin_{name}.dat"
        client.exec_command(sudo=True, cmd=f"touch '{path}'")
        hx = binascii.hexlify(payload).decode()
        out, rc = alt_utils.setxattr_bytes(client, path, hx)
        if rc != 0 or "OK" not in out:
            log.error("binary case %s failed out=%s rc=%s", name, out, rc)
            return 1
        log.info("binary case %s OK", name)
    return 0


def tc_remount_mds_fail_persist(ctx):
    """TC-2.4 / GAP-A-013: alternate_name survives remount + mds fail."""
    client = ctx["mnt_client"]
    enc = ctx["src_enc"]
    path = f"{enc}/persist_blob"
    alt_utils.set_mode_and_remount(ctx, backup=True)
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    client.exec_command(sudo=True, cmd=f"touch {path}")
    if alt_utils.setfattr(client, path, "persist-test-blob"):
        return 1
    val, _ = alt_utils.getfattr(client, path)
    if val.strip() != "persist-test-blob":
        log.error("pre-remount get failed: %s", val)
        return 1
    alt_utils.remount_fuse(ctx)
    # Unlock again — remount drops fscrypt unlock; xattr lives on the inode.
    alt_utils.unlock_enc(ctx, enc, ctx["src_params"])
    val, rc = alt_utils.getfattr(client, path, check_ec=False)
    if rc != 0 or val.strip() != "persist-test-blob":
        log.error("post-remount get failed: %s rc=%s", val, rc)
        return 1
    client.exec_command(
        sudo=True, cmd=f"ceph mds fail {ctx['fs_name']}:0", check_ec=False
    )
    time.sleep(15)
    # Wait up to 180s for an active MDS after fail.
    mds_wait = 180
    poll = 5
    active = False
    for elapsed in range(0, mds_wait, poll):
        out, _ = client.exec_command(
            sudo=True, cmd=f"ceph fs status {ctx['fs_name']} -f json", check_ec=False
        )
        if '"state": "active"' in out or '"state":"active"' in out.replace(" ", ""):
            active = True
            break
        log.info("waiting for active MDS after fail (%ss/%ss)", elapsed, mds_wait)
        time.sleep(poll)
    if not active:
        log.error("no active MDS within %ss after mds fail", mds_wait)
        return 1
    val, rc = alt_utils.getfattr(client, path, check_ec=False)
    if rc != 0 or val.strip() != "persist-test-blob":
        log.error("post-mds-fail get failed: %s rc=%s", val, rc)
        return 1
    log.info("persist across remount+MDS fail OK")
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
        cases = [
            "config_gate",
            "config_gate_single_flags",
            "short_vs_long",
            "set_rules",
            "binary_nul_roundtrip",
            "hardlink_libcephfs",
            "blind_restore_same_cluster",
            "remount_mds_fail_persist",
        ]
        name = config.get("test_name", "all_tests")
        if name in cases:
            cases = [name]
        runners = {
            "config_gate": tc_config_gate,
            "config_gate_single_flags": tc_config_gate_single_flags,
            "short_vs_long": tc_short_vs_long,
            "set_rules": tc_set_rules,
            "binary_nul_roundtrip": tc_binary_nul_roundtrip,
            "hardlink_libcephfs": tc_hardlink_libcephfs,
            "blind_restore_same_cluster": tc_blind_restore_same_cluster,
            "remount_mds_fail_persist": tc_remount_mds_fail_persist,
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
