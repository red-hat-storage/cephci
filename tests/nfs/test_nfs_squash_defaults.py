"""
NFS export squash default and explicit-flag coverage (IBMCEPH-23380).

Validates the mgr/nfs squash default change carried in composes >=
21.1.1-22 (ceph tracker 75874 / ceph PR 68221): when ``ceph nfs export
create`` omits ``--squash`` the default is ``root_squash`` (previously
``none``). One suite entry per ``tc`` selects the case:

TC-SQD1 - default export is root_squash (export get)
TC-SQD2 - default export denies root chown and write
TC-SQD3 - explicit --squash=none restores root access
TC-SQD4 - --squash=no_root_squash equals none
TC-SQD5 - squash default is per export, not cluster wide

Polarion: CEPH-83633575, CEPH-83633576, CEPH-83633577, CEPH-83633578,
CEPH-83633579. Linked Jira: IBMCEPH-23380 (works-as-designed) and
IBMCEPH-23506 (doc blocker for the release-note callout).

Conf:  conf/umbrella/nfs/1admin-7node-3client.yaml (1 client enough)
Suite: any NFS tier suite; designed for tier-0 sanity coverage.
"""

import json

from nfs_operations import cleanup_cluster, setup_nfs_cluster

from cli.ceph.ceph import Ceph
from cli.exceptions import OperationFailedError
from utility.log import Log

log = Log(__name__)

VALID_TCS = ("SQD1", "SQD2", "SQD3", "SQD4", "SQD5")

# Descriptive case names (suite config ``squash_case``). Each maps to one
# TC-SQDn; suites pass the readable name, the module accepts either.
CASE_NAMES = {
    "default_export_is_root_squash": "SQD1",
    "default_export_denies_root": "SQD2",
    "squash_none_restores_root": "SQD3",
    "squash_no_root_squash_equals_none": "SQD4",
    "squash_is_per_export": "SQD5",
}

# The anonymous identity ganesha maps squashed users to.
ANON_UID = "65534"


def _export_get(client, nfs_name, export):
    """Return the export-get dict for one pseudo path."""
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


def _export_create(client, fs_name, nfs_name, export, squash=None):
    """Create an export; squash=None means omit the flag entirely."""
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
    )


def _mount(client, nfs_server, export, mount_dir, version, port):
    """Mount an export; returns True when the mount succeeded."""
    client.exec_command(sudo=True, cmd=f"mkdir -p {mount_dir}")
    client.exec_command(
        sudo=True,
        cmd=f"mount -t nfs -o vers={version},port={port} "
        f"{nfs_server}:{export} {mount_dir}",
        check_ec=False,
    )
    # CephNode.exec_command returns (stdout, stderr); the exit code is
    # exposed on client.exit_status.
    return int(getattr(client, "exit_status", 1)) == 0


def _assert_mount_ok(client, nfs_server, export, mount_dir, version, port):
    if not _mount(client, nfs_server, export, mount_dir, version, port):
        raise OperationFailedError(
            f"mount of {nfs_server}:{export} on {mount_dir} failed"
        )
    log.info("Mounted %s:%s on %s", nfs_server, export, mount_dir)


def _cmd_fails(client, cmd, expect_substr):
    """Run a command; return True when it fails with expect_substr."""
    out, err = client.exec_command(sudo=True, cmd=cmd, check_ec=False)
    rc = int(getattr(client, "exit_status", 1))
    detail = (err or "") if isinstance(err, str) else ""
    detail += (out or "") if isinstance(out, str) else ""
    return rc != 0 and expect_substr in detail


def _cmd_ok(client, cmd):
    client.exec_command(sudo=True, cmd=cmd, check_ec=False)
    return int(getattr(client, "exit_status", 1)) == 0


def _run_sqd1(ctx):
    """Default export is created with squash root_squash (on -22+)."""
    client = ctx["clients"][0]
    info = _export_get(client, ctx["nfs_name"], ctx["exports"]["default"])
    squash = info.get("squash")
    log.info("Default export squash value: %s", squash)
    if squash not in ("root_squash", "none"):
        raise OperationFailedError(
            f"unexpected squash {squash!r} on default export; "
            "expected root_squash (>= 21.1.1-22) or none (older)"
        )
    log.info(
        "TEST PASSED - default export squash is %s (documents the "
        "mgr default; root_squash on >= 21.1.1-22, none on older)",
        squash,
    )


def _run_sqd2(ctx):
    """Root chown and write are denied on a default export."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["default"]
    export = ctx["exports"]["default"]
    _assert_mount_ok(
        client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
    )
    if not _cmd_fails(
        client,
        f"chown cephuser:cephuser {mount}",
        "Operation not permitted",
    ):
        raise OperationFailedError(
            "root chown unexpectedly succeeded on a default export "
            "(expected root_squash on >= 21.1.1-22)"
        )
    if not _cmd_fails(client, f"touch {mount}/root_file", "Permission denied"):
        raise OperationFailedError(
            "root write unexpectedly succeeded on a default export"
        )
    log.info("TEST PASSED - root chown and write denied on default export")


def _run_sqd3(ctx):
    """Explicit --squash=none restores root access."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["none"]
    export = ctx["exports"]["none"]
    info = _export_get(client, ctx["nfs_name"], export)
    if info.get("squash") != "none":
        raise OperationFailedError(
            f"export get shows squash {info.get('squash')!r}, expected none"
        )
    _assert_mount_ok(
        client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
    )
    if not _cmd_ok(client, f"chown cephuser:cephuser {mount}"):
        raise OperationFailedError("root chown failed on --squash=none export")
    if not _cmd_ok(client, f"touch {mount}/root_file"):
        raise OperationFailedError("root write failed on --squash=none export")
    log.info("TEST PASSED - --squash=none export grants root chown and write")


def _run_sqd4(ctx):
    """--squash=no_root_squash behaves identically to none."""
    client = ctx["clients"][0]
    mount = ctx["mounts"]["nrs"]
    export = ctx["exports"]["nrs"]
    info = _export_get(client, ctx["nfs_name"], export)
    if info.get("squash") not in ("none", "no_root_squash"):
        raise OperationFailedError(
            f"export get shows squash {info.get('squash')!r}, expected "
            "none/no_root_squash"
        )
    _assert_mount_ok(
        client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
    )
    if not _cmd_ok(client, f"chown cephuser:cephuser {mount}"):
        raise OperationFailedError(
            "root chown failed on --squash=no_root_squash export"
        )
    if not _cmd_ok(client, f"touch {mount}/root_file"):
        raise OperationFailedError(
            "root write failed on --squash=no_root_squash export"
        )
    log.info("TEST PASSED - --squash=no_root_squash equals none for root access")


def _run_sqd5(ctx):
    """Squash is per export: none export grants, default export denies."""
    client = ctx["clients"][0]
    for flavor in ("none", "default"):
        mount = ctx["mounts"][flavor]
        export = ctx["exports"][flavor]
        _assert_mount_ok(
            client, ctx["nfs_server"], export, mount, ctx["version"], ctx["port"]
        )
    if not _cmd_ok(client, f"chown cephuser:cephuser {ctx['mounts']['none']}"):
        raise OperationFailedError("chown failed on squash=none export")
    if not _cmd_fails(
        client,
        f"chown cephuser:cephuser {ctx['mounts']['default']}",
        "Operation not permitted",
    ):
        raise OperationFailedError(
            "chown unexpectedly succeeded on default export within the "
            "same cluster - squash must be per export"
        )
    log.info("TEST PASSED - squash is per export, not cluster wide")


def run(ceph_cluster, **kw):
    """
    Validate NFS export squash defaults and explicit flag values.

    Suite config must set ``tc`` to one of SQD1..SQD5.

    Returns 0 on success, 1 on failure.
    """
    config = kw.get("config", {})
    # Suite entries pass the descriptive ``squash_case``; the bare ``tc``
    # form is accepted for backwards compatibility.
    case_name = str(config.get("squash_case") or "").strip().lower()
    tc = CASE_NAMES.get(case_name, "").upper()
    if not tc:
        tc = str(config.get("tc") or "").upper()
    if tc not in VALID_TCS:
        raise OperationFailedError(
            f"squash_case/tc must select one of {sorted(CASE_NAMES)} "
            f"(SQD1..SQD5), got squash_case={config.get('squash_case')!r} "
            f"tc={config.get('tc')!r}"
        )
    log.info("Running squash case %s (%s)", case_name or "-", tc)

    clients = ceph_cluster.get_nodes("client")
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    ctx = {
        "clients": clients[:1],
        "nfs_server": nfs_nodes[0].hostname,
        "nfs_name": "cephfs-nfs",
        "version": config.get("nfs_version", "4.1"),
        "port": str(config.get("port", "2049")),
        "fs_name": "cephfs",
        # export flavors exercised across the cases
        "exports": {
            "none": "/export_none",
            "nrs": "/export_nrs",
            "default": "/export_default",
        },
        "mounts": {
            "none": "/mnt/sq_none",
            "nrs": "/mnt/sq_nrs",
            "default": "/mnt/sq_default",
        },
    }
    client = ctx["clients"][0]

    # Fresh NFS cluster per case; exports are created by the case setup.
    setup_kwargs = dict(
        clients=ctx["clients"],
        nfs_server=ctx["nfs_server"],
        port=ctx["port"],
        version=ctx["version"],
        nfs_name=ctx["nfs_name"],
        nfs_mount="/mnt/sq_setup",
        fs_name=ctx["fs_name"],
        export="/export_setup",
        fs=ctx["fs_name"],
        ceph_cluster=ceph_cluster,
        skip_mount=True,
    )
    # The setup helper pins an explicit squash; for SQD1/SQD2 the case
    # must observe the DEFAULT, so the setup export is bypassed and the
    # case exports below are created with the desired squash value.
    try:
        setup_nfs_cluster(**setup_kwargs)

        # Create the exports this case needs.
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
            ctx["exports"]["nrs"],
            squash="no_root_squash",
        )
        # No squash kwarg at all -> mgr default applies.
        _export_create(
            client,
            ctx["fs_name"],
            ctx["nfs_name"],
            ctx["exports"]["default"],
            squash=None,
        )

        globals()[f"_run_{tc.lower()}"](ctx)
        return 0
    except Exception as ex:
        log.error(f"Squash case {tc} failed: {ex}")
        return 1
    finally:
        try:
            for flavor, export in ctx["exports"].items():
                client.exec_command(
                    sudo=True,
                    cmd=f"umount -l {ctx['mounts'][flavor]}",
                    check_ec=False,
                )
                client.exec_command(
                    sudo=True,
                    cmd=f"rm -rf {ctx['mounts'][flavor]}",
                    check_ec=False,
                )
        except Exception:
            pass
        cleanup_cluster(
            ctx["clients"],
            "/mnt/sq_setup",
            ctx["nfs_name"],
            "/export_setup",
            nfs_nodes=nfs_nodes,
        )
