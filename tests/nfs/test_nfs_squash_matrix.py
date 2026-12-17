"""
NFS export squash permission-matrix coverage (IBMCEPH-23380 follow-up).

Extends the squash-default contract tests with deeper enforcement and
permission cases. One suite entry per ``squash_case``:

SQB1 root_reads_under_squash      - reads still work for root on a default
                                     (root_squash) export; writes are denied
SQB2 non_root_unaffected          - a non-root user has full access to a
                                     default export; only root is squashed
SQB3 squashed_writes_are_nobody   - files written by squashed root are owned
                                     by the anonymous uid/gid
SQB4 ownership_survives_squash_toggle
                                   - files keep their uid when the export is
                                     recreated with a different squash mode
SQC1 all_squash_maps_every_user   - --squash=all_squash maps root AND
                                     non-root to anonymous
SQC2 readonly_overrides_squash    - --readonly denies writes regardless of
                                     squash and identity
SQC4 cross_user_chown_needs_none  - root can chown between users only on an
                                     unsquashed export

Polarion: CEPH-83633580, CEPH-83633581, CEPH-83633582, CEPH-83633584,
CEPH-83633585, CEPH-83633583, CEPH-83633586. Linked Jira:
IBMCEPH-23380 (works-as-designed), IBMCEPH-23506 (doc blocker).

Conf:  conf/umbrella/nfs/1admin-7node-3client.yaml
Suite: tier-1 regression coverage (clients: 1).
"""

import json

from nfs_operations import cleanup_cluster, setup_nfs_cluster

from cli.ceph.ceph import Ceph
from cli.exceptions import OperationFailedError
from utility.log import Log

log = Log(__name__)

VALID_TCS = ("SQB1", "SQB2", "SQB3", "SQB4", "SQC1", "SQC2", "SQC4")

CASE_NAMES = {
    "root_reads_under_squash": "SQB1",
    "non_root_unaffected": "SQB2",
    "squashed_writes_are_nobody": "SQB3",
    "ownership_survives_squash_toggle": "SQB4",
    "all_squash_maps_every_user": "SQC1",
    "readonly_overrides_squash": "SQC2",
    "cross_user_chown_needs_none": "SQC4",
}

# The anonymous identity ganesha maps squashed users to (nobody).
ANON_UID = "65534"
IO_USER = "cephuser"


def _rc_ok(client):
    return int(getattr(client, "exit_status", 1)) == 0


def _run(client, cmd):
    """Run a command; return (rc_ok, combined_output)."""
    out, err = client.exec_command(sudo=True, cmd=cmd, check_ec=False)
    rc = int(getattr(client, "exit_status", 1))
    detail = ""
    for part in (out, err):
        if isinstance(part, str):
            detail += part
    return rc == 0, detail


def _cmd_ok(client, cmd):
    ok, _ = _run(client, cmd)
    return ok


def _cmd_fails(client, cmd, expect_substr):
    ok, detail = _run(client, cmd)
    return (not ok) and expect_substr in detail


def _ensure_user(client, user):
    """Create the io user if missing (idempotent)."""
    client.exec_command(sudo=True, cmd=f"id -u {user}", check_ec=False)
    if int(getattr(client, "exit_status", 1)) != 0:
        client.exec_command(sudo=True, cmd=f"useradd -m {user}", check_ec=False)


def _as_user(client, user, cmd):
    """Run a command as a specific local user via su."""
    return _run(client, f"su - {user} -c '{cmd}'")


def _export_get(client, nfs_name, export):
    out = Ceph(client).nfs.export.get(nfs_name, export)
    if isinstance(out, tuple):
        out = out[0]
    if isinstance(out, bytes):
        out = out.decode("utf-8", errors="replace")
    try:
        return json.loads(out)
    except (TypeError, ValueError):
        raise OperationFailedError(
            f"nfs export get did not return JSON for {nfs_name}{export}: {out}"
        )


def _export_create(client, fs_name, nfs_name, export, squash=None, readonly=None):
    """Create an export; squash/readonly None means omit the flag."""
    ceph = Ceph(client)
    subvol = export.replace("/", "")
    ceph.execute(
        sudo=True,
        cmd=f"ceph fs subvolume create cephfs {subvol} "
        f"--group_name ganeshagroup --namespace-isolated",
    )
    out = ceph.execute(
        sudo=True,
        cmd=f"ceph fs subvolume getpath cephfs {subvol} --group_name ganeshagroup",
    )
    if isinstance(out, tuple):
        out = out[0]
    if isinstance(out, bytes):
        out = out.decode("utf-8", errors="replace")
    path = (out or "").strip()
    if not path:
        raise OperationFailedError(
            f"subvolume getpath empty for {subvol}; cannot create export"
        )
    ceph.nfs.export.create(
        fs_name=fs_name,
        nfs_name=nfs_name,
        nfs_export=export,
        fs=fs_name,
        squash=squash,
        readonly=readonly,
    )


def _export_delete(client, nfs_name, export):
    client.exec_command(
        sudo=True,
        cmd=f"ceph nfs export delete {nfs_name} {export}",
        check_ec=False,
    )


def _mount(client, nfs_server, export, mount_dir, version, port):
    client.exec_command(sudo=True, cmd=f"mkdir -p {mount_dir}")
    client.exec_command(
        sudo=True,
        cmd=f"mount -t nfs -o vers={version},port={port} "
        f"{nfs_server}:{export} {mount_dir}",
        check_ec=False,
    )
    return _rc_ok(client)


def _umount(client, mount_dir):
    client.exec_command(sudo=True, cmd=f"umount -l {mount_dir}", check_ec=False)


def _prepare_user_file(client, mount):
    """Non-root user creates a file; root reads must succeed later."""
    _as_user(client, IO_USER, f"touch {mount}/user_file")
    _as_user(client, IO_USER, f"echo data > {mount}/user_file")


def _run_sqb1(ctx):
    """Root can read but not write on a default (root_squash) export."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["default"]
    _prepare_user_file(client, mount)
    if not _cmd_ok(client, f"cat {mount}/user_file"):
        raise OperationFailedError("root read (cat) failed under root_squash")
    if not _cmd_ok(client, f"ls -l {mount}"):
        raise OperationFailedError("root read (ls) failed under root_squash")
    if not _cmd_ok(client, f"stat {mount}/user_file"):
        raise OperationFailedError("root read (stat) failed under root_squash")
    if not _cmd_fails(client, f"touch {mount}/root_writes", "Permission denied"):
        raise OperationFailedError("root write unexpectedly succeeded")
    log.info("TEST PASSED - root reads allowed, writes denied (root_squash)")


def _run_sqb2(ctx):
    """Non-root user has full access on a default export."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["default"]
    ok, detail = _as_user(client, IO_USER, f"touch {mount}/own_file")
    if not ok:
        raise OperationFailedError(f"non-root create failed: {detail}")
    ok, detail = _as_user(client, IO_USER, f"echo x > {mount}/own_file")
    if not ok:
        raise OperationFailedError(f"non-root write failed: {detail}")
    ok, detail = _as_user(
        client, IO_USER, f"chown {IO_USER}:{IO_USER} {mount}/own_file"
    )
    if not ok:
        raise OperationFailedError(f"non-root chown of own file failed: {detail}")
    ok, detail = _as_user(client, IO_USER, f"chmod 640 {mount}/own_file")
    if not ok:
        raise OperationFailedError(f"non-root chmod failed: {detail}")
    out, _ = client.exec_command(
        sudo=True, cmd=f"stat -c %U {mount}/own_file", check_ec=False
    )
    if not isinstance(out, str) or IO_USER not in out:
        raise OperationFailedError(f"file not owned by {IO_USER}: {out!r}")
    log.info("TEST PASSED - non-root user unaffected by root_squash")


def _run_sqb3(ctx):
    """Files written by squashed root are owned by the anonymous uid."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["none_prechowned"]
    # Pre-own the mount root to the io user so root's write is allowed by
    # mode bits; ownership of the new file must still map to anonymous.
    _cmd_ok(client, f"chown {IO_USER}:{IO_USER} {mount}")
    _cmd_ok(client, f"chmod 777 {mount}")
    if not _cmd_ok(client, f"touch {mount}/root_file"):
        raise OperationFailedError("root write on pre-chowned tree failed")
    out, _ = client.exec_command(
        sudo=True, cmd=f"stat -c %u:%g {mount}/root_file", check_ec=False
    )
    owner = out.strip() if isinstance(out, str) else ""
    log.info(
        "File written by squashed root is owned by %s (expected %s)", owner, ANON_UID
    )
    if ANON_UID not in owner:
        raise OperationFailedError(f"expected anonymous uid {ANON_UID}, got {owner!r}")
    log.info("TEST PASSED - squashed root writes are nobody-owned")


def _run_sqb4(ctx):
    """File ownership survives changing the export's squash mode."""
    client = ctx["clients"][0]
    export = ctx["exports"]["none"]
    mount = ctx["mounts"]["none_prechowned"]
    # File created and owned by the io user on the squash=none export.
    _as_user(client, IO_USER, f"touch {mount}/keeper_file")
    out, _ = client.exec_command(
        sudo=True, cmd=f"stat -c %u {mount}/keeper_file", check_ec=False
    )
    owner_before = out.strip() if isinstance(out, str) else ""
    if IO_USER not in owner_before:
        raise OperationFailedError(f"setup: file not owned by {IO_USER}")

    # Recreate the export with the default (root_squash) and remount.
    _umount(client, mount)
    _export_delete(client, ctx["nfs_name"], export)
    _export_create(client, ctx["fs_name"], ctx["nfs_name"], export, squash=None)
    if not _mount(
        client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
    ):
        raise OperationFailedError("remount after export recreate failed")

    out, _ = client.exec_command(
        sudo=True, cmd=f"stat -c %u {mount}/keeper_file", check_ec=False
    )
    owner_after = out.strip() if isinstance(out, str) else ""
    if owner_after != owner_before:
        raise OperationFailedError(
            f"ownership changed across squash toggle: {owner_before} -> {owner_after}"
        )
    if not _cmd_ok(client, f"cat {mount}/keeper_file"):
        raise OperationFailedError("read of existing file failed after toggle")
    if not _cmd_fails(
        client, f"touch {mount}/root_new_after_toggle", "Permission denied"
    ):
        raise OperationFailedError(
            "root write unexpectedly allowed after switching to default squash"
        )
    log.info("TEST PASSED - ownership preserved across squash-mode change")


def _run_sqc1(ctx):
    """all_squash maps root AND non-root to anonymous."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["all_squash"]
    _cmd_ok(client, f"chmod 777 {mount}")
    if not _cmd_ok(client, f"touch {mount}/root_file"):
        raise OperationFailedError("root write failed on all_squash export")
    ok, detail = _as_user(client, IO_USER, f"touch {mount}/user_file")
    if not ok:
        raise OperationFailedError(f"non-root write failed: {detail}")
    for f in ("root_file", "user_file"):
        out, _ = client.exec_command(
            sudo=True, cmd=f"stat -c %u:%g {mount}/{f}", check_ec=False
        )
        owner = out.strip() if isinstance(out, str) else ""
        if ANON_UID not in owner:
            raise OperationFailedError(
                f"{f} not anonymously owned under all_squash: {owner!r}"
            )
    log.info("TEST PASSED - all_squash maps every user to anonymous")


def _run_sqc2(ctx):
    """--readonly denies writes regardless of squash or identity."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["readonly_none"]
    if not _cmd_fails(client, f"touch {mount}/root_file", "Read-only file system"):
        raise OperationFailedError("root write on readonly export succeeded")
    ok, detail = _as_user(client, IO_USER, f"touch {mount}/user_file")
    if ok:
        raise OperationFailedError("non-root write on readonly export succeeded")
    if not _cmd_ok(client, f"ls {mount}"):
        raise OperationFailedError("read on readonly export failed")
    log.info("TEST PASSED - readonly overrides squash for all identities")


def _run_sqc4(ctx):
    """Cross-user chown works only on an unsquashed export."""
    client = ctx["clients"][0]
    none_mount = ctx["mounts"]["none_prechowned"]
    default_mount = ctx["mounts"]["default"]
    # On squash=none: root chowns a user file to root, then back.
    _as_user(client, IO_USER, f"touch {none_mount}/chown_me")
    if not _cmd_ok(client, f"chown root:root {none_mount}/chown_me"):
        raise OperationFailedError("root chown failed on squash=none export")
    if not _cmd_ok(client, f"chown {IO_USER}:{IO_USER} {none_mount}/chown_me"):
        raise OperationFailedError("root chown-back failed on squash=none export")
    # On default (root_squash): the same operation must fail.
    _as_user(client, IO_USER, f"touch {default_mount}/chown_me")
    if not _cmd_fails(
        client,
        f"chown root:root {default_mount}/chown_me",
        "Operation not permitted",
    ):
        raise OperationFailedError(
            "root chown unexpectedly succeeded on default export"
        )
    log.info("TEST PASSED - cross-user chown requires unsquashed export")


def _setup_exports(ctx):
    """Create the export flavors the cases need on a fresh cluster."""
    client = ctx["clients"][0]
    _export_create(
        client,
        ctx["fs_name"],
        ctx["nfs_name"],
        ctx["exports"]["default"],
        squash=None,
    )
    _export_create(
        client,
        ctx["fs_name"],
        ctx["nfs_name"],
        ctx["exports"]["none"],
        squash="none",
    )
    _export_create(
        client,
        ctx["fs_name"],
        ctx["nfs_name"],
        ctx["exports"]["all_squash"],
        squash="all_squash",
    )
    _export_create(
        client,
        ctx["fs_name"],
        ctx["nfs_name"],
        ctx["exports"]["readonly_none"],
        squash="none",
        readonly=True,
    )
    for flavor, mount in ctx["mounts"].items():
        export = ctx["exports"][flavor]
        if not _mount(
            client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
        ):
            raise OperationFailedError(
                f"mount of {ctx['nfs_server']}:{export} on {mount} failed"
            )


def run(ceph_cluster, **kw):
    """
    Validate the NFS squash permission matrix.

    Suite config must set ``squash_case`` to one of the CASE_NAMES keys
    (or legacy ``tc`` SQB1..SQC4).
    """
    config = kw.get("config", {})
    case_name = str(config.get("squash_case") or "").strip().lower()
    tc = CASE_NAMES.get(case_name, "").upper()
    if not tc:
        tc = str(config.get("tc") or "").upper()
    if tc not in VALID_TCS:
        raise OperationFailedError(
            f"squash_case/tc must select one of {sorted(CASE_NAMES)} "
            f"(SQB1..SQC4), got squash_case={config.get('squash_case')!r} "
            f"tc={config.get('tc')!r}"
        )
    log.info("Running squash-matrix case %s (%s)", case_name or "-", tc)

    clients = ceph_cluster.get_nodes("client")
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    ctx = {
        "clients": clients[:1],
        "nfs_server": nfs_nodes[0].hostname,
        "nfs_name": "cephfs-nfs",
        "version": config.get("nfs_version", "4.1"),
        "port": str(config.get("port", "2049")),
        "fs_name": "cephfs",
        "exports": {
            "default": "/export_default",
            "none": "/export_none",
            "all_squash": "/export_all_squash",
            "readonly_none": "/export_ro_none",
        },
        "mounts": {
            "default": "/mnt/sqm_default",
            "none_prechowned": "/mnt/sqm_none",
            "all_squash": "/mnt/sqm_all",
            "readonly_none": "/mnt/sqm_ro",
        },
    }
    # "none_prechowned" mount maps to the "none" export (shared with SQB3/4).
    ctx["mounts"]["none_prechowned"] = "/mnt/sqm_none"

    try:
        _ensure_user(ctx["clients"][0], IO_USER)
        setup_nfs_cluster(
            clients=ctx["clients"],
            nfs_server=ctx["nfs_server"],
            port=ctx["port"],
            version=ctx["version"],
            nfs_name=ctx["nfs_name"],
            nfs_mount="/mnt/sqm_setup",
            fs_name=ctx["fs_name"],
            export="/export_setup",
            fs=ctx["fs_name"],
            ceph_cluster=ceph_cluster,
            skip_mount=True,
        )
        _setup_exports(ctx)
        globals()[f"_run_{tc.lower()}"](ctx)
        return 0
    except Exception as ex:
        log.error(f"Squash-matrix case {tc} failed: {ex}")
        return 1
    finally:
        try:
            for mount in set(ctx["mounts"].values()):
                client_exec = ctx["clients"][0]
                client_exec.exec_command(
                    sudo=True, cmd=f"umount -l {mount}", check_ec=False
                )
                client_exec.exec_command(
                    sudo=True, cmd=f"rm -rf {mount}", check_ec=False
                )
        except Exception:
            pass
        cleanup_cluster(
            ctx["clients"],
            "/mnt/sqm_setup",
            ctx["nfs_name"],
            "/export_setup",
            nfs_nodes=nfs_nodes,
        )
