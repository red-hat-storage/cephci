import json
import os
import re
import uuid
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from datetime import datetime
from threading import Thread
from time import sleep, time

import yaml
from looseversion import LooseVersion

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from cli.ceph.ceph import Ceph
from cli.cephadm.cephadm import CephAdm
from cli.exceptions import OperationFailedError
from cli.utilities.filesys import FuseMount, Mount, MountFailedError, Unmount
from cli.utilities.utils import check_coredump_generated, get_ip_from_node, reboot_node
from tests.cephfs.cephfs_utilsV1 import FsUtils
from tests.nfs.export_mount_kwargs import normalize_mount_kwargs
from utility.log import Log
from utility.retry import retry

log = Log(__name__)

ceph_cluster_obj = None
setup_start_time = None
GANESHA_SUBVOL_GROUP = "ganeshagroup"


def _export_path_to_subvol_name(export_path):
    """Map NFS export pseudo path to CephFS subvolume name (export.create convention)."""
    return (export_path or "").replace("/", "")


def _remove_owned_ganesha_subvolumes(client, export_paths, fs_name="cephfs"):
    """
    Remove only subvolumes that back the given export paths.

    Do not wipe the entire ganeshagroup — other NFS clusters in the same suite
    (e.g. ``cephfs-nfs`` still used after a mid-suite ``cephfs-nfs-cephx``
    cleanup) share that group. See RCA tentacle-test-executor#3174.
    """
    owned = []
    for path in export_paths:
        name = _export_path_to_subvol_name(path)
        if name and name not in owned:
            owned.append(name)
    for subvol in owned:
        cmd = (
            f"ceph fs subvolume rm {fs_name} {subvol} "
            f"--group_name {GANESHA_SUBVOL_GROUP}"
        )
        try:
            client.exec_command(sudo=True, cmd=cmd, check_ec=False)
            log.info("Removed ganeshagroup subvolume %s (export cleanup)", subvol)
        except Exception as exc:
            log.warning("Subvolume rm %s failed (continuing): %s", subvol, exc)


def _maybe_remove_ganeshagroup(client, fs_name="cephfs"):
    """
    Remove ganeshagroup only when no NFS clusters remain and the group is empty.

    Mid-suite cleanups must leave the group intact for sibling clusters.
    """
    try:
        remaining = Ceph(client).nfs.cluster.ls() or []
    except Exception as exc:
        log.warning(
            "Could not list NFS clusters before ganeshagroup rm; leaving group: %s",
            exc,
        )
        return
    if remaining:
        log.info(
            "Leaving ganeshagroup in place; NFS cluster(s) still present: %s",
            remaining,
        )
        return
    cmd = f"ceph fs subvolume ls {fs_name} --group_name {GANESHA_SUBVOL_GROUP}"
    try:
        out = client.exec_command(sudo=True, cmd=cmd, check_ec=False)
        raw = out[0] if isinstance(out, tuple) else out
        data = json.loads(raw or "[]")
    except Exception as exc:
        log.warning("Could not list ganeshagroup subvolumes; leaving group: %s", exc)
        return
    if data:
        names = [item.get("name") for item in data if isinstance(item, dict)]
        log.info(
            "Leaving ganeshagroup; leftover subvolume(s) after scoped cleanup: %s",
            names,
        )
        return
    cmd = f"ceph fs subvolumegroup rm {fs_name} {GANESHA_SUBVOL_GROUP} --force"
    try:
        client.exec_command(sudo=True, cmd=cmd, check_ec=False)
        log.info("Removed empty ganeshagroup (no NFS clusters remain)")
    except Exception as exc:
        log.warning("ganeshagroup rm failed (continuing): %s", exc)


def _redact_kmip_key_for_log(obj):
    """Deep-copy NFS spec(s) with kmip_key private key material removed."""
    redacted = deepcopy(obj)

    def walk(node):
        if isinstance(node, dict):
            for key, value in node.items():
                if key == "kmip_key":
                    node[key] = "<redacted>"
                else:
                    walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)

    walk(redacted)
    return redacted


def ensure_ganeshagroup(
    client, fs_name="cephfs", group=GANESHA_SUBVOL_GROUP, ceph_cluster=None
):
    """
    Create the NFS Ganesha subvolume group before any subvolume create/export.

    Idempotent: no-op when the group already exists.

    Returns:
        bool: True if group exists or was created successfully
    """
    cluster = ceph_cluster or ceph_cluster_obj
    if not cluster:
        raise OperationFailedError(
            "ceph_cluster is required; pass ceph_cluster or call after "
            "setup_nfs_cluster / setup_custom_nfs_cluster_multi_export_client"
        )
    fs_util = FsUtils(cluster)
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ceph fs subvolumegroup ls {fs_name} --format json",
    )
    raw = out if isinstance(out, str) else (out[0] if out else "[]")
    groups = json.loads(raw)
    names = [g["name"] for g in groups if isinstance(g, dict)]

    if group in names:
        log.info("Subvolume group %s already exists on %s", group, fs_name)
        return True

    fs_util.create_subvolumegroup(
        client, vol_name=fs_name, group_name=group, validate=True
    )
    log.info("Subvolume group %s created on filesystem %s", group, fs_name)
    return True


def get_nfs_cluster_backend_endpoint(cluster_info, cluster_name=None):
    """
    Read the NFS **backend endpoint** from ``ceph nfs cluster info`` JSON.

    In Ceph NFS, each cluster runs NFS-Ganesha on one or more nodes. Those
    daemon hosts are the **backends**. The **backend endpoint** is the IP and
    port where Ganesha listens for NFS mounts — what clients use in::

        mount -t nfs <ip>:<export_path> <mount_point>

    ``ceph nfs cluster info <name>`` returns a ``backend`` list with entries like
    ``{"hostname": ..., "ip": ..., "port": 2049}``. HA clusters may also expose
    a ``virtual_ip`` for ingress; this helper reads the first direct backend.

    Args:
        cluster_info: Parsed JSON from ``Ceph.nfs.cluster.info`` or the inner
            cluster dict when *cluster_name* is omitted.
        cluster_name: Optional cluster name key when *cluster_info* is the
            full ``info`` response (e.g. ``nfs1``).

    Returns:
        tuple: ``(ip, port)`` for the first backend entry.

    Raises:
        OperationFailedError: If ``backend`` is empty — daemons may still be
            starting; use :func:`wait_for_nfs_cluster_backend_endpoint` first.
    """
    if cluster_name and cluster_name in cluster_info:
        cluster_info = cluster_info[cluster_name]
    backends = cluster_info.get("backend") or []
    if not backends:
        raise OperationFailedError(f"No NFS backends in cluster info: {cluster_info}")
    backend = backends[0]
    return backend["ip"], backend.get("port", 2049)


def wait_for_nfs_cluster_backend_endpoint(
    client,
    installer_node,
    cluster_name,
    timeout=300,
    interval=5,
):
    """
    Poll until an NFS cluster is ready and return its backend mount endpoint.

    After ``ceph nfs cluster create``, two things must happen before clients can
    mount:

    1. **Daemons running** — ``ceph orch ps`` shows ``nfs.<cluster_name>`` with
       status ``running`` and a container id (:func:`wait_for_nfs_ganesha_daemons`).
    2. **Backend published** — ``ceph nfs cluster info`` lists at least one
       entry in ``backend`` with ``ip`` and ``port``
       (:func:`get_nfs_cluster_backend_endpoint`).

    Creating multiple NFS clusters in quick succession (cross-cluster tests) can
    leave ``backend: []`` in cluster info while Ganesha is still deploying on the
    second node. A fixed ``sleep`` is unreliable; this helper uses the same
    orchestrator polling as other NFS tests.

    Args:
        client: Node that runs ``ceph nfs cluster info`` (any admin client).
        installer_node: Installer node for ``ceph orch ps`` daemon polling.
        cluster_name: NFS cluster service id (e.g. ``nfs1``, ``nfsganesha``).
        timeout: Max seconds for daemon wait and for backend-info polling.
        interval: Seconds between cluster-info polls after daemons report running.

    Returns:
        tuple: ``(ip, port)`` — backend endpoint for ``mount -t nfs``.

    Raises:
        OperationFailedError: If daemons or backend entries do not appear within
            *timeout*.
    """
    wait_for_nfs_ganesha_daemons(
        installer_node,
        timeout=timeout,
        interval=interval,
        nfs_name=cluster_name,
    )
    deadline = time() + timeout
    while time() < deadline:
        raw = Ceph(client).nfs.cluster.info(cluster_name)
        if isinstance(raw, str):
            try:
                info = json.loads(raw)
            except json.JSONDecodeError:
                info = {}
        else:
            info = raw or {}
        try:
            ip, port = get_nfs_cluster_backend_endpoint(info, cluster_name)
            log.info(
                "NFS cluster %s backend endpoint ready: %s:%s",
                cluster_name,
                ip,
                port,
            )
            return ip, port
        except OperationFailedError as exc:
            log.info(
                "Waiting for %s backends in cluster info (~%ss left): %s",
                cluster_name,
                max(0, int(deadline - time())),
                exc,
            )
            sleep(interval)
    raise OperationFailedError(
        f"Timed out after {timeout}s waiting for NFS cluster {cluster_name!r} "
        "backend entries in ceph nfs cluster info"
    )


def list_mount_entry_names(client, mount_path):
    """
    Return top-level entry names visible in an NFS mount via ``ls -1``.

    Used for cross-cluster listing snapshots and IBMCEPH-11665 triage logs.
    """
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ls -1 {mount_path}",
        check_ec=False,
    )
    return {line.strip() for line in out.splitlines() if line.strip()}


def wait_for_mount_listing(client, mount_path, expected_names, timeout=90, poll=3):
    """
    Poll an NFS mount until every name in *expected_names* appears in ``ls``.

    IBMCEPH-11665 manifested as **partial directory listings** when the same
    CephFS subvolume was exported on two independent NFS-Ganesha clusters.
    After creates on one cluster, the peer mount may lag before all entries
    appear. This helper waits for listing consistency before assertions.

    Args:
        client: Client node with the NFS mount.
        mount_path: Mounted export path on *client*.
        expected_names: Entry names that must all appear in ``ls``.
        timeout: Max seconds to poll.
        poll: Seconds between ``ls`` attempts.

    Returns:
        set: Final listing when all expected names are visible.

    Raises:
        OperationFailedError: On timeout with expected vs actual listing logged.
    """
    deadline = time() + timeout
    expected = set(expected_names)
    while time() < deadline:
        current = list_mount_entry_names(client, mount_path)
        if expected <= current:
            log.info(
                "Listing on %s matched expected entries %s (saw %s)",
                mount_path,
                sorted(expected),
                sorted(current),
            )
            return current
        log.info(
            "Waiting for listing on %s: expected %s, got %s",
            mount_path,
            sorted(expected),
            sorted(current),
        )
        sleep(poll)
    raise OperationFailedError(
        f"Timed out waiting for listing on {mount_path}. "
        f"Expected {sorted(expected)}, last saw "
        f"{sorted(list_mount_entry_names(client, mount_path))}"
    )


def create_isolated_subvolume_and_getpath(
    client,
    fs_name,
    subvol_name,
    group=GANESHA_SUBVOL_GROUP,
    ceph_cluster=None,
):
    """
    Create a namespace-isolated subvolume and return its CephFS export path.

    Cross-cluster tests export the **same** subvolume path on two NFS clusters.
    Namespace isolation keeps the subvolume in ``ganeshagroup`` without sharing
    a namespace with other suite exports.

    Returns:
        str: Path from ``ceph fs subvolume getpath`` (e.g.
            ``/volumes/ganeshagroup/cross_cluster_sv/<uuid>``).
    """
    ensure_ganeshagroup(client, fs_name=fs_name, group=group, ceph_cluster=ceph_cluster)
    client.exec_command(
        sudo=True,
        cmd=(
            f"ceph fs subvolume create {fs_name} {subvol_name} "
            f"--group_name {group} --namespace-isolated"
        ),
    )
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ceph fs subvolume getpath {fs_name} {subvol_name} --group_name {group}",
    )
    path = out.strip()
    if not path:
        raise OperationFailedError("subvolume getpath returned empty path")
    log.info("Subvolume %s path: %s", subvol_name, path)
    return path


def create_nfs_export_for_path(client, fs_name, cluster_name, export_bind, subvol_path):
    """
    Create an NFS export bound to a specific CephFS subvolume path.

    Maps ``export_bind`` (client pseudo path, e.g. ``/nfs1``) on ``cluster_name``
    to the same ``subvol_path`` used by a peer cluster in cross-cluster tests.
    """
    cmd = (
        f"ceph nfs export create {fs_name} {cluster_name} {export_bind} "
        f"{fs_name} --path={subvol_path} --squash=none"
    )
    client.exec_command(sudo=True, cmd=cmd)
    log.info(
        "Created export %s on cluster %s -> path %s",
        export_bind,
        cluster_name,
        subvol_path,
    )


def remove_nfs_subvolume(client, fs_name, subvol_name, group=GANESHA_SUBVOL_GROUP):
    """Remove a subvolume from a subvolume group (best-effort when used in cleanup)."""
    client.exec_command(
        sudo=True,
        cmd=f"ceph fs subvolume rm {fs_name} {subvol_name} --group_name {group}",
        check_ec=False,
    )


def delete_nfs_cluster_and_wait(client, cluster_name, daemon_wait=20):
    """Delete an NFS cluster and wait until Ganesha daemons are removed."""
    Ceph(client).nfs.cluster.delete(cluster_name)
    sleep(daemon_wait)
    check_nfs_daemons_removed(client, cluster_name)


def mount_nfs_export_or_fail(
    client, server_ip, port, export_path, mount_path, nfs_version
):
    """
    Mount an NFS export once with no readiness polling.

    Prefer :func:`mount_nfs_export_with_wait` immediately after ``nfs cluster
    create`` — a single mount attempt can fail or hang while Ganesha is still
    starting.
    """
    client.exec_command(sudo=True, cmd=f"mkdir -p {mount_path}")
    if Mount(client).nfs(
        mount=mount_path,
        version=nfs_version,
        port=str(port),
        server=server_ip,
        export=export_path,
    ):
        raise OperationFailedError(
            f"Failed to mount {server_ip}:{export_path} at {mount_path}"
        )
    log.info("Mounted %s:%s at %s", server_ip, export_path, mount_path)


def mount_nfs_export_with_wait(
    client,
    server_ip,
    port,
    export_path,
    mount_path,
    nfs_version,
    installer_node=None,
    nfs_name=None,
    nfs_wait_timeout=300,
):
    """
    Mount an NFS export after polling for Ganesha daemon and endpoint readiness.

    Wraps :func:`wait_for_nfs_and_mount`, which repeatedly:

    1. Polls ``ceph orch ps`` until NFS daemons are ``running``.
    2. Polls the NFS TCP port until reachable from the client.
    3. Retries ``mount -t nfs`` until success or timeout.

    Use after :func:`wait_for_nfs_cluster_backend_endpoint` supplies ``server_ip``
    and ``port`` from ``ceph nfs cluster info``.

    Args:
        client: Client node to mount on.
        server_ip: Backend IP from cluster info.
        port: NFS data port (typically 2049).
        export_path: Export pseudo path (e.g. ``/nfs1``).
        mount_path: Local mount point on *client*.
        nfs_version: NFS version string (e.g. ``4.1``).
        installer_node: Installer for orchestrator daemon polling.
        nfs_name: NFS cluster name to scope ``ceph orch ps``.
        nfs_wait_timeout: Max seconds for daemon, endpoint, and mount retries.

    Raises:
        OperationFailedError: If mount cannot be established within the timeout.
    """
    client.exec_command(sudo=True, cmd=f"mkdir -p {mount_path}")
    wait_for_nfs_and_mount(
        client,
        mount_path,
        nfs_version,
        port,
        server_ip,
        export_path,
        installer_node=installer_node,
        nfs_name=nfs_name,
        nfs_wait_timeout=nfs_wait_timeout,
    )
    log.info(
        "Mounted %s:%s at %s (after readiness poll)",
        server_ip,
        export_path,
        mount_path,
    )


def unmount_and_remove_mount_path(client, mount_path):
    """Unmount an NFS mount point and remove the local mount directory."""
    if Unmount(client).unmount(mount_path):
        raise OperationFailedError(f"Failed to unmount {mount_path}")
    client.exec_command(sudo=True, cmd=f"rm -rf {mount_path}")


def assert_mount_path_accessible(client, mount_path, name, should_exist=True):
    """Assert that a path under an NFS mount is accessible or absent after delete.

    CephNode.exec_command returns (stdout, stderr). The exit code is
    client.exit_status. An empty stderr is not a failed ls.
    """
    out, err = client.exec_command(
        sudo=True,
        cmd=f"ls {mount_path}/{name}",
        check_ec=False,
    )
    rc = getattr(client, "exit_status", None)
    detail = f"rc={rc}, out={out!r}, err={err!r}"
    if should_exist:
        if rc != 0:
            raise OperationFailedError(f"Expected {name} to be accessible, {detail}")
    elif rc == 0:
        raise OperationFailedError(
            f"{name} should not be accessible after delete, but ls succeeded ({detail})"
        )


def create_files_and_dirs_on_mount(
    client, mount_path, prefix, file_count=3, dir_count=3
):
    """Create numbered files and directories under an NFS mount for IO phases."""
    files = [f"{prefix}_g{i}" for i in range(1, file_count + 1)]
    dirs = [f"{prefix}_dir{i}" for i in range(1, dir_count + 1)]
    for name in files:
        client.exec_command(sudo=True, cmd=f"touch {mount_path}/{name}")
    for name in dirs:
        client.exec_command(sudo=True, cmd=f"mkdir {mount_path}/{name}")
    return files + dirs


def cleanup_nfs_cross_cluster_resources(
    client,
    clients_mounts,
    exports,
    cluster_names,
    fs_name="cephfs",
    subvol_name=None,
    group=GANESHA_SUBVOL_GROUP,
):
    """
    Best-effort teardown for dual NFS cluster / shared subvolume tests.

    Runs mount, export, cluster, and subvolume cleanup in order inside a single
    try/except. On failure, logs the active step, resource summary, exception,
    and traceback, then returns without raising.
    """
    mount_paths = [mount_path for _, mount_path in clients_mounts]
    log.info(
        "Starting NFS cross-cluster cleanup on %s: mounts=%s exports=%s "
        "clusters=%s subvol=%s fs=%s group=%s",
        client.hostname,
        mount_paths,
        exports,
        cluster_names,
        subvol_name,
        fs_name,
        group,
    )

    cleanup_step = "initialization"
    try:
        for mount_client, mount_path in clients_mounts:
            cleanup_step = (
                f"clear mount contents at {mount_path} on {mount_client.hostname}"
            )
            mount_client.exec_command(
                sudo=True,
                cmd=f"rm -rf {mount_path}/*",
                check_ec=False,
                timeout=120,
            )
            cleanup_step = f"unmount {mount_path} on {mount_client.hostname}"
            if Unmount(mount_client).unmount(mount_path):
                log.warning(
                    "Failed to unmount %s on %s during cross-cluster cleanup",
                    mount_path,
                    mount_client.hostname,
                )
            else:
                cleanup_step = (
                    f"remove mount directory {mount_path} on {mount_client.hostname}"
                )
                mount_client.exec_command(
                    sudo=True, cmd=f"rm -rf {mount_path}", check_ec=False
                )

        for cluster_name, export_bind in exports:
            cleanup_step = f"delete export {cluster_name}/{export_bind}"
            client.exec_command(
                sudo=True,
                cmd=f"ceph nfs export delete {cluster_name} {export_bind}",
                check_ec=False,
            )

        for cluster_name in reversed(cluster_names):
            cleanup_step = f"delete NFS cluster {cluster_name}"
            client.exec_command(
                sudo=True,
                cmd=f"ceph nfs cluster delete {cluster_name}",
                check_ec=False,
            )
        # Poll once after all deletes; do not raise into the outer handler so
        # subvolume removal below still runs on wait timeout.
        if cluster_names:
            cleanup_step = "wait for NFS daemons removed"
            try:
                check_nfs_daemons_removed(client, cluster_names[-1])
            except Exception as err:
                log.warning(
                    "NFS daemon removal wait failed after cluster delete(s): %s",
                    err,
                )

        if subvol_name:
            cleanup_step = f"remove subvolume {fs_name}/{group}/{subvol_name}"
            remove_nfs_subvolume(client, fs_name, subvol_name, group)

        log.info(
            "NFS cross-cluster resource cleanup completed on %s",
            client.hostname,
        )
    except Exception:
        log.exception(
            "NFS cross-cluster resource cleanup failed during '%s' on %s; "
            "mounts=%s exports=%s clusters=%s subvol=%s fs=%s group=%s",
            cleanup_step,
            client.hostname,
            mount_paths,
            exports,
            cluster_names,
            subvol_name,
            fs_name,
            group,
        )


class _LiteralPemDumper(yaml.SafeDumper):
    """Serialize multiline PEM strings as YAML literal blocks (``|``), not folded quotes."""


def _multiline_str_representer(dumper, data):
    if isinstance(data, str) and "\n" in data:
        return dumper.represent_scalar("tag:yaml.org,2002:str", data, style="|")
    return dumper.represent_scalar("tag:yaml.org,2002:str", data)


_LiteralPemDumper.add_representer(str, _multiline_str_representer)


class NfsCleanupFailed(Exception):
    pass


def setup_nfs_cluster(
    clients,
    nfs_server,
    port,
    version,
    nfs_name,
    nfs_mount,
    fs_name,
    export,
    fs,
    ha=False,
    vip=None,
    ceph_cluster=None,
    active_standby=False,
    round_robin=False,
    single_export=False,
    enable_rdma=False,
    rdma_port=None,
    enable_virtual_server=False,
    skip_mount=False,
    squash="none",
):
    """Set up an NFS-Ganesha cluster with exports and client mounts.

    End-to-end helper used by most NFS test modules.  It enables the
    NFS manager module, creates an NFS-Ganesha cluster, creates one
    export per client (or a single shared export), and mounts the
    export(s) on each client.

    Args:
        clients (list): Client CephNode objects to mount on.
        nfs_server (str | list): NFS server hostname(s) for the
            cluster placement.
        port (str): TCP NFS port (e.g. ``"2049"``).
        version: NFS version(s) to use for mounts.  May be a single
            value (``"4.2"``) or a dict mapping versions to client
            lists for multi-version mounts.
        nfs_name (str): NFS cluster name.
        nfs_mount (str): Local mount-point path on clients.
        fs_name (str): CephFS filesystem name (e.g. ``"cephfs"``).
        export (str): Base export pseudo-path prefix.
        fs (str): Filesystem backend identifier.
        ha (bool): Enable HA with ingress (requires *vip*).
        vip (str | None): Virtual IP for HA ingress.
        ceph_cluster: CephCluster object for node lookups.
        active_standby (bool): Use active-standby HA placement.
        round_robin (bool): Distribute mounts across all servers
            in round-robin fashion.
        single_export (bool): Create only one export shared by
            all clients instead of one per client.
        enable_rdma (bool): Create the cluster with ``--enable-rdma``
            and mount clients using ``proto=rdma``.
        rdma_port (str | int | None): RDMA listener port passed to
            ``--rdma_port`` on cluster create and used as the mount
            port when *enable_rdma* is True.  Falls back to *port*
            if not specified.
        enable_virtual_server (bool): Pass ``--enable-virtual-server`` on
            ``ceph nfs cluster create``.
        squash (str): Value for ``--squash`` on ``ceph nfs export
            create``.  Defaults to ``none`` so root keeps ownership
            of the mount root regardless of the mgr default (which
            changed to ``root_squash`` in newer composes; see
            ceph tracker 75874 / ceph PR 68221). NOTE: this pins the
            pre-21.1.1-22 semantics deliberately. When product
            documentation/deprecation completes the default change,
            suites that still need root on the mount keep passing
            ``none`` explicitly; only suites that want the new
            default should omit it.
        skip_mount (bool): Create exports only; skip client mounts.
    """
    # Get ceph cluter object and setup start time
    global ceph_cluster_obj
    global setup_start_time
    ceph_cluster_obj = ceph_cluster
    installer_node = ceph_cluster.get_nodes("installer")[0]
    log.info("Logged into installer Node...")

    setup_start_time, err = installer_node.exec_command(
        sudo=True, cmd="date +'%Y-%m-%d %H:%M:%S'"
    )
    setup_start_time = setup_start_time.strip()
    setup_start_time = datetime.strptime(setup_start_time, "%Y-%m-%d %H:%M:%S")

    # Step 1: Enable nfs
    version_info = installer_node.exec_command(
        sudo=True, cmd="cephadm shell -- rpm -qa | grep nfs"
    )
    log.info("nfs info: %s", version_info)

    nfs_nodes = ceph_cluster.get_nodes("nfs")

    # Get the mount versions specific to clients
    mount_versions = _get_client_specific_mount_versions(version, clients)

    # Step 2: Create an NFS cluster
    # Extract NFS version from version parameter (could be "3", "4", "4.2", etc.)
    nfs_version = None
    if version and _nfs_version_spec_includes_v3(version):
        nfs_version = 3
        # for NFSv3, We need to run cephadm prepare-host on the nfs nodes
        # prepare the host and check if rpcbin service is running

        # on older version we do not have the support for
        # --install-service-dependencies. Instead of verion check
        # we are getting it from command help.
        prepare_host_help_output, _ = nfs_nodes[0].exec_command(
            sudo=True, cmd="cephadm prepare-host --help"
        )
        cmd = "cephadm prepare-host"
        if "install-service-dependencies" in prepare_host_help_output:
            cmd += " --install-service-dependencies"
        for nfs_node in nfs_nodes:
            nfs_node.exec_command(sudo=True, cmd=cmd)

    create_kwargs = {"nfs_version": nfs_version}

    # umbrella-reg #14 / nfs-10_0_features: clients provisioned by some suites
    # carry no host `ceph` binary, so a raw `ceph nfs cluster create` on the
    # client dies with exit 127. Prefer a client that has the binary; otherwise
    # issue the CLI through `cephadm shell --` (same pattern as the installer's
    # cephadm shell usage above).
    _cli_client = None
    for _c in clients:
        _c.exec_command(sudo=True, cmd="command -v ceph", check_ec=False)
        if getattr(_c, "exit_status", 1) == 0:
            _cli_client = _c
            break
    if _cli_client is None:
        _cli_client = clients[0]
        log.info(
            "No host ceph CLI on any client; issuing ceph commands via "
            "cephadm shell on %s",
            _cli_client.hostname,
        )
        _ceph_api = Ceph(_cli_client, base_cmd="cephadm shell --")
    else:
        _ceph_api = Ceph(_cli_client)

    _ceph_api.mgr.module.enable(module="nfs", force=True)
    sleep(3)

    _ceph_api.nfs.cluster.create(
        name=nfs_name,
        nfs_server=nfs_server,
        ha=ha,
        vip=vip,
        active_standby=active_standby,
        nfs_nodes_obj=nfs_nodes,
        enable_rdma=enable_rdma,
        rdma_port=rdma_port,
        enable_virtual_server=enable_virtual_server,
        **create_kwargs,
    )
    sleep(3)

    ensure_ganeshagroup(clients[0], fs_name=fs_name, ceph_cluster=ceph_cluster)

    # Step 3: Perform Export on clients
    export_list = []

    # If single_export is True, we only create one export but still populate export_list
    # so the mounting logic can reference it.
    loop_clients = [clients[0]] if single_export else clients

    i = 0
    for client in loop_clients:
        export_name = "{export}_{i}".format(export=export, i=i)
        Ceph(client).nfs.export.create(
            fs_name=fs_name,
            nfs_name=nfs_name,
            nfs_export=export_name,
            fs=fs,
            squash=squash,
        )
        i += 1
        all_exports = Ceph(client).nfs.export.ls(nfs_name)
        if isinstance(all_exports, str):
            try:
                all_exports = json.loads(all_exports)
            except Exception:
                pass
        if export_name not in all_exports:
            raise OperationFailedError(
                f"Export {export_name} not found in the list of exports {all_exports}"
            )
        export_list.append(export_name)
        sleep(1)

    if skip_mount:
        Enable_nfs_coredump(nfs_nodes)
        return export_list

    # Step 4: Perform nfs mount
    # If there are multiple nfs servers provided, only one is required for mounting
    # Check if the mount version v3 is included in the list of versions and
    # if the mount version is v3, make necessary changes
    if 3 in mount_versions.keys():
        ports_to_open = ["portmapper", "mountd"]
        for nfs_node in nfs_nodes:
            if nfs_node.hostname in nfs_server:
                # exec #3890: ganesha registers mountd with rpcbind only once
                # the container is up; a fresh cluster create returns in <1s
                # while the daemon takes ~30-90s more, so polling rpcinfo
                # immediately loses the race ('mountd port not found').
                # Wait for orchestrator readiness first (per-daemon orch ps),
                # then open the ports.
                wait_for_nfs_ganesha_daemons(
                    installer_node, timeout=300, interval=5, nfs_name=nfs_name
                )
                open_mandatory_v3_ports(nfs_node, ports_to_open)

    mount_servers = []
    if ha:
        mount_servers = [vip.split("/")[0]]  # Remove the port
    else:
        # Normalize nfs_server to a list
        if isinstance(nfs_server, list):
            servers = nfs_server
        elif isinstance(nfs_server, str):
            # Split by space if multiple servers are provided in one string
            servers = nfs_server.split()
        else:
            servers = [nfs_server]

        if round_robin:
            mount_servers = servers
        else:
            mount_servers = [servers[0]]

    mount_kwargs = {}
    if enable_rdma:
        mount_kwargs["proto"] = "rdma"
        mount_port = rdma_port or port
        log.info("RDMA enabled: mounts will use proto=rdma, port=%s", mount_port)
    else:
        mount_port = port

    i = 0
    server_idx = 0
    for version, clients in mount_versions.items():
        for client in clients:
            current_server = mount_servers[server_idx % len(mount_servers)]

            # Determine export to mount
            if single_export:
                current_export = export_list[0]
            elif i < len(export_list):
                current_export = export_list[i]
            else:
                current_export = export_name  # Fallback

            # Clear any stale mount left by a previous test before mkdir
            try:
                client.exec_command(sudo=True, cmd=f"stat {nfs_mount}")
            except CommandFailed:
                try:
                    client.exec_command(
                        sudo=True, cmd=f"umount -l {nfs_mount}", check_ec=False
                    )
                    client.exec_command(
                        sudo=True, cmd=f"rm -rf {nfs_mount}", check_ec=False
                    )
                except Exception:
                    pass
                log.info(
                    "Cleared stale/leftover mount at %s on %s",
                    nfs_mount,
                    client.hostname,
                )

            client.create_dirs(dir_path=nfs_mount, sudo=True)
            if mount_retry(
                client,
                nfs_mount,
                version,
                mount_port,
                current_server,
                current_export,
                **mount_kwargs,
            ):
                log.info(
                    "Mount succeeded on %s using server %s and export %s"
                    % (client.hostname, current_server, current_export)
                )
                # Transfer ownership of the mount directory to cephuser so that
                # non-root test operations can write to the mount without sudo
                client.exec_command(
                    sudo=True, cmd=f"chown cephuser:cephuser {nfs_mount}"
                )
                log.info("Transferred ownership of %s to cephuser" % nfs_mount)
            i += 1
            server_idx += 1
            sleep(1)
    log.info("Mount succeeded on all clients")

    try:
        cmd_used = None
        services = [
            x["service_name"]
            for x in json.loads(Ceph(clients[0]).orch.ls(format="json"))
        ]
        # check nfs cluster and services are up
        if Ceph(clients[0]).nfs.cluster.ls():
            cmd_used = "ceph nfs cluster ls"
            log.info(
                "NFS cluster %s created successfully using %s"
                % (Ceph(clients[0]).nfs.cluster.ls()[0], cmd_used)
            )
        # verifying with orch cmd
        if [x for x in services if x.startswith("nfs")]:
            cmd_used = "ceph orch ls"
            log.info("NFS services are up and running from cmd %s" % cmd_used)

        if Ceph(clients[0]).execute("ps aux | grep nfs-ganesha")[0]:
            cmd_used = "ps aux | grep nfs-ganesha"
            log.info("NFS daemons are up and running verifying using %s" % cmd_used)
    except Exception as e:
        log.error(
            "Failed to verify nfs cluster and services %s cmd used: %s" % (e, cmd_used)
        )

    # Step 5: Enable nfs coredump to nfs nodes
    Enable_nfs_coredump(nfs_nodes)

    return export_list


def cleanup_cluster(clients, nfs_mount, nfs_name, nfs_export, nfs_nodes=None):
    """
    Clean up the cluster post nfs operation
    Steps:
        1. rm -rf of the content inside the mount folder --> rm -rf /mnt/nfs/*
        2. Unmount the volume
        3. rm -rf of the mount point
        4. delete export
        5. delete cluster
    Args:
        clients (ceph): Client nodes
        nfs_mount (str): nfs mount path
        nfs_name (str): nfs cluster name
        nfs_export (str): nfs export path
    """
    if not isinstance(clients, list):
        clients = [clients]

    # Check nfs coredump
    if ceph_cluster_obj:
        nfs_nodes = ceph_cluster_obj.get_nodes("nfs")
        coredump_path = "/var/lib/systemd/coredump"
        for nfs_node in nfs_nodes:
            if check_coredump_generated(nfs_node, coredump_path, setup_start_time):
                raise NfsCleanupFailed(
                    "Coredump generated post execution of the current test case"
                )
    nfs_log_parser(client=clients[0], nfs_node=nfs_nodes, nfs_name=nfs_name)

    for client in clients:
        # Clear the nfs_mount, at times rm operation can fail
        # as the dir is not empty, this being an expected behaviour,
        # the solution is to repeat the rm operation.
        if not mount_cleanup_retry(client, nfs_mount):
            raise NfsCleanupFailed(
                "Failed to cleanup nfs mount dir even after multiple iterations. Timed out!"
            )

        log.info("Unmounting nfs-ganesha mount on client:")
        sleep(3)
        if Unmount(client).unmount(nfs_mount):
            raise OperationFailedError(f"Failed to unmount nfs on {client.hostname}")
        log.info("Removing nfs-ganesha mount dir on client:")
        client.exec_command(sudo=True, cmd=f"rm -rf  {nfs_mount}")
        sleep(3)

    # Delete exports created for this cluster only
    owned_exports = [f"{nfs_export}_{i}" for i in range(len(clients))]
    for export_name in owned_exports:
        Ceph(clients[0]).nfs.export.delete(nfs_name, export_name)
    Ceph(clients[0]).nfs.cluster.delete(nfs_name)
    check_nfs_daemons_removed(clients[0], nfs_name)

    # Only remove subvolumes that back this cluster's exports; keep shared
    # ganeshagroup contents used by other NFS clusters in the same suite.
    _remove_owned_ganesha_subvolumes(clients[0], owned_exports)
    _maybe_remove_ganeshagroup(clients[0])


def setup_custom_nfs_cluster_multi_export_client(
    clients,
    nfs_server,
    port,
    version,
    nfs_name,
    fs_name,
    fs,
    nfs_mount,
    nfs_export,
    ha=False,
    vip=None,
    export_num=None,
    ceph_cluster=None,
    active_standby=None,
    enable_virtual_server=False,
    skip_mount=False,
    squash="none",
    **kwargs,
):
    # Get ceph cluter object and setup start time
    global ceph_cluster_obj
    global setup_start_time
    ceph_cluster_obj = ceph_cluster
    setup_start_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    setup_start_time = datetime.strptime(setup_start_time, "%Y-%m-%d %H:%M:%S")

    # Step 1: Enable nfs
    installer_node = ceph_cluster.get_nodes("installer")[0]
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    version_info = installer_node.exec_command(
        sudo=True, cmd="cephadm shell -- rpm -qa | grep nfs"
    )
    log.info("nfs info: %s", version_info)
    Ceph(clients[0]).mgr.module.enable(module="nfs", force=True)
    sleep(3)

    # Step 2: Create an NFS cluster
    # Extract NFS version from version parameter (could be "3", "4", "4.2", etc.)
    nfs_version = None
    if version and _nfs_version_spec_includes_v3(version):
        nfs_version = 3

    create_kwargs = {"nfs_version": nfs_version}
    if "in-file" in kwargs:
        create_kwargs["in-file"] = kwargs["in-file"]

    Ceph(clients[0]).nfs.cluster.create(
        name=nfs_name,
        nfs_server=nfs_server,
        ha=ha,
        vip=vip,
        active_standby=active_standby,
        nfs_nodes_obj=nfs_nodes,
        enable_virtual_server=enable_virtual_server,
        **create_kwargs,
    )
    sleep(3)

    ensure_ganeshagroup(clients[0], fs_name=fs_name, ceph_cluster=ceph_cluster)

    # Step 3: Perform Export on clients
    client_export_mount_dict = exports_mounts_perclient(
        clients, nfs_export, nfs_mount, export_num
    )

    # Create the export and mount points for each client
    for client_num in range(len(clients)):
        for export_num in range(
            len(client_export_mount_dict[clients[client_num]]["export"])
        ):
            export_name = client_export_mount_dict[clients[client_num]]["export"][
                export_num
            ]
            mount_name = client_export_mount_dict[clients[client_num]]["mount"][
                export_num
            ]
            Ceph(clients[client_num]).nfs.export.create(
                fs_name=fs_name,
                nfs_name=nfs_name,
                nfs_export=export_name,
                fs=fs,
                squash=squash,
                **({"enctag": kwargs["enctag"]} if "enctag" in kwargs else {}),
            )
            all_exports = Ceph(clients[0]).nfs.export.ls(nfs_name)
            if export_name not in all_exports:
                raise OperationFailedError(
                    f"Export {export_name} not found in the list of exports {all_exports}"
                )
            sleep(1)
            if skip_mount:
                continue
            # Get the mount versions specific to clients
            mount_versions = _get_client_specific_mount_versions(version, clients)
            # Step 4: Perform nfs mount
            # If there are multiple nfs servers provided, only one is required for mounting
            if isinstance(nfs_server, list):
                nfs_server = nfs_server[0]
            if ha:
                nfs_server = vip.split("/")[0]  # Remove the port
            for version, clients in mount_versions.items():
                clients[client_num].create_dirs(dir_path=mount_name, sudo=True)
                if Mount(clients[client_num]).nfs(
                    mount=mount_name,
                    version=version,
                    port=port,
                    server=nfs_server,
                    export=export_name,
                ):
                    raise OperationFailedError(
                        "Failed to mount nfs on %s" % clients[client_num].hostname
                    )
                # Transfer ownership of the mount directory to cephuser so that
                # non-root test operations can write to the mount without sudo
                clients[client_num].exec_command(
                    sudo=True, cmd=f"chown cephuser:cephuser {mount_name}"
                )
                log.info("Transferred ownership of %s to cephuser" % mount_name)
                sleep(1)
        if not skip_mount:
            log.info("Mount succeeded on all clients")

    if skip_mount:
        Enable_nfs_coredump(nfs_nodes)
        return client_export_mount_dict

    try:
        cmd_used = None
        services = [
            x["service_name"]
            for x in json.loads(Ceph(clients[0]).orch.ls(format="json"))
        ]
        # check nfs cluster and services are up
        if Ceph(clients[0]).nfs.cluster.ls():
            cmd_used = "ceph nfs cluster ls"
            log.info(
                "NFS cluster %s created successfully using %s"
                % (Ceph(clients[0]).nfs.cluster.ls()[0], cmd_used)
            )
        # verifying with orch cmd
        if [x for x in services if x.startswith("nfs")]:
            cmd_used = "ceph orch ls"
            log.info("NFS services are up and running from cmd %s" % cmd_used)

        if Ceph(clients[0]).execute("ps aux | grep nfs-ganesha")[0]:
            cmd_used = "ps aux | grep nfs-ganesha"
            log.info("NFS daemons are up and running verifying using %s" % cmd_used)
    except Exception as e:
        log.error(
            "Failed to verify nfs cluster and services %s cmd used: %s" % (e, cmd_used)
        )

    nfs_nodes = ceph_cluster.get_nodes("nfs")

    # Step 5: Enable nfs coredump to nfs nodes
    Enable_nfs_coredump(nfs_nodes)

    return client_export_mount_dict


def exports_mounts_perclient(clients, nfs_export, nfs_mount, export_num) -> dict:
    """
    Args:
        clients (list): List of client nodes
        nfs_export (str): NFS export path
        nfs_mount (str): NFS mount path
        export_num (int): Number of exports to create
    Returns:
        dict: Dictionary mapping each client to its corresponding exports and mounts
    """
    export_list = [f"{nfs_export}_{i}" for i in range(export_num)]
    mount_list = [f"{nfs_mount}_{i}" for i in range(export_num)]

    # Divide exports among clients
    num_clients = len(clients)
    exports_per_client = len(export_list) // num_clients
    remainder = len(export_list) % num_clients
    client_exports = []
    client_mounts = []
    start = 0

    for i in range(num_clients):
        end = start + exports_per_client + (1 if i < remainder else 0)
        client_exports.append(export_list[start:end])
        client_mounts.append(mount_list[start:end])
        start = end

    client_export_mount_dict = {}
    for i in range(len(clients)):
        client_export_mount_dict.update(
            {
                clients[i]: {
                    "export": client_exports[i],
                    "mount": client_mounts[i],
                }
            }
        )
    return client_export_mount_dict


def cleanup_custom_nfs_cluster_multi_export_client(
    clients, nfs_mount, nfs_name, nfs_export, export_num, nfs_nodes=None
):
    """
    Clean up the cluster post nfs operation
    """
    """
        Clean up the cluster post nfs operation
        Steps:
            1. rm -rf of the content inside the mount folder --> rm -rf /mnt/nfs/*
            2. Unmount the volume
            3. rm -rf of the mount point
            4. delete export
            5. delete cluster
        Args:
            clients (ceph): Client nodes
            nfs_mount (str): nfs mount path
            nfs_name (str): nfs cluster name
            nfs_export (str): nfs export path
        """
    if not isinstance(clients, list):
        clients = [clients]

    # Check nfs coredump
    if ceph_cluster_obj:
        nfs_nodes = ceph_cluster_obj.get_nodes("nfs")
        coredump_path = "/var/lib/systemd/coredump"
        for nfs_node in nfs_nodes:
            if check_coredump_generated(nfs_node, coredump_path, setup_start_time):
                raise NfsCleanupFailed(
                    "Coredump generated post execution of the current test case"
                )

    nfs_log_parser(client=clients[0], nfs_node=nfs_nodes, nfs_name=nfs_name)

    client_export_mount_dict = exports_mounts_perclient(
        clients, nfs_export, nfs_mount, export_num
    )
    owned_exports = []

    for client_num in range(len(clients)):
        for exp_idx in range(
            len(client_export_mount_dict[clients[client_num]]["export"])
        ):
            export_name = client_export_mount_dict[clients[client_num]]["export"][
                exp_idx
            ]
            mount_name = client_export_mount_dict[clients[client_num]]["mount"][exp_idx]
            client = list(client_export_mount_dict.keys())[client_num]
            owned_exports.append(export_name)
            # Clear the nfs_mount, at times rm operation can fail
            # as the dir is not empty, this being an expected behaviour,
            # the solution is to repeat the rm operation.
            if not mount_cleanup_retry(client, mount_name):
                raise NfsCleanupFailed(
                    "Failed to cleanup nfs mount dir even after multiple iterations. Timed out!"
                )

            log.info("Unmounting nfs-ganesha mount on client:")
            sleep(3)
            if Unmount(client).unmount(mount_name):
                raise OperationFailedError(
                    f"Failed to unmount nfs on {client.hostname}"
                )
            log.info("Removing nfs-ganesha mount dir on client:")
            client.exec_command(sudo=True, cmd=f"rm -rf  {mount_name}")
            sleep(3)

            # Delete all exports
            Ceph(clients[0]).nfs.export.delete(nfs_name, export_name)

    Ceph(clients[0]).nfs.cluster.delete(nfs_name)
    check_nfs_daemons_removed(clients[0], nfs_name)

    _remove_owned_ganesha_subvolumes(clients[0], owned_exports)
    _maybe_remove_ganeshagroup(clients[0])


def _nfs_mount_version_key_is_v3(key):
    """True if a mount-version key from config denotes NFSv3 (e.g. 3, 3.0, \"3\")."""
    if isinstance(key, bool):
        return False
    if isinstance(key, (int, float)):
        return float(key) >= 3 and float(key) < 4
    parts = str(key).strip().split(".", 1)
    return parts[0] == "3"


def _nfs_version_spec_includes_v3(version):
    """True if any client uses NFSv3, so the cluster must be created with nfs_version=3."""
    if version is None or isinstance(version, bool):
        return False
    if isinstance(version, (list, tuple)):
        if not version:
            return False
        if all(isinstance(e, dict) for e in version):
            return any(
                _nfs_mount_version_key_is_v3(k) for entry in version for k in entry
            )
        return 3 in version or "3" in version
    return _nfs_mount_version_key_is_v3(version)


def _get_client_specific_mount_versions(versions, clients):
    # Identify the multi mount versions specific to clients
    version_dict = {}
    if not isinstance(versions, list):
        version_dict[versions] = clients
        return version_dict
    ctr = 0
    for entry in versions:
        ver = list(entry.keys())[0]
        count = list(entry.values())[0]
        version_dict[ver] = clients[ctr : ctr + int(count)]
        ctr = ctr + int(count)
    return version_dict


def perform_failover(
    nfs_nodes, failover_node, vip, method="reboot", power_on_after=False
):
    """Fail over NFS VIP away from ``failover_node``.

    Args:
        nfs_nodes: NFS placement nodes used to locate the VIP after failover.
        failover_node: Node that currently holds the VIP.
        vip: Virtual IP (with optional ``/prefix``).
        method: ``reboot`` (default, historic behaviour) or ``poweroff``
            (``vm_node.shutdown`` — OpenStack / IBM / OCP-Virt ``virtctl stop``).
        power_on_after: When ``method=poweroff``, power the node back on after
            the VIP has moved (needed for failback / colocation checks).
    """
    method = (method or "reboot").lower()
    if method not in ("reboot", "poweroff"):
        raise OperationFailedError(
            f"Unsupported failover method {method!r}; use 'reboot' or 'poweroff'"
        )

    if method == "poweroff":
        vm_node = getattr(failover_node, "vm_node", None)
        if vm_node is None or not hasattr(vm_node, "shutdown"):
            raise OperationFailedError(
                f"poweroff failover requires vm_node.shutdown on "
                f"{getattr(failover_node, 'hostname', failover_node)}"
            )
        log.info(
            "Powering off %s for VIP failover (vm_node.shutdown)",
            failover_node.hostname,
        )
        th = Thread(target=vm_node.shutdown, kwargs={"wait": True})
    else:
        th = Thread(target=reboot_node, args=(failover_node,))
    th.start()

    # Validate any of the other nodes has got the VIP
    flag = False

    # Remove the port from vip
    if "/" in vip:
        vip = vip.split("/")[0]

    # Perform the check with a timeout of 60 seconds
    for w in WaitUntil(timeout=120, interval=5):
        for node in nfs_nodes:
            if node != failover_node:
                assigned_ips = get_ip_from_node(node)
                log.info(f"IP addrs assigned to node : {assigned_ips}")
                # If vip is assigned, set the flag and exit
                if vip in assigned_ips:
                    flag = True
                    log.info(f"Failover success, VIP reassigned to {node.hostname}")
        if flag:
            break
    if w.expired:
        raise OperationFailedError(
            "The failover process failed and vip is not assigned to the available nodes"
        )
    # Wait for the node to complete reboot / power-off
    th.join()

    if method == "poweroff" and power_on_after:
        vm_node = failover_node.vm_node
        log.info("Powering on %s after VIP failover", failover_node.hostname)
        vm_node.power_on()
        try:
            failover_node.reconnect()
        except Exception as exc:
            log.warning(
                "reconnect after power_on on %s: %s",
                failover_node.hostname,
                exc,
            )


def Enable_nfs_coredump(nfs_nodes, conf_file="/etc/systemd/coredump.conf"):
    """nfs_coredump
    Args:
        nfs_nodes(obj): nfs server node
        conf_file: conf file path
    """
    if not isinstance(nfs_nodes, list):
        nfs_nodes = [nfs_nodes]

    required = ("Storage=external", "DefaultLimitCORE=infinity")
    for nfs_node in nfs_nodes:
        host = getattr(nfs_node, "hostname", nfs_node)
        try:
            out, _ = nfs_node.exec_command(
                sudo=True, cmd=f"cat {conf_file}", check_ec=False
            )
            active = {
                line.strip()
                for line in (out or "").splitlines()
                if line.strip() and not line.strip().startswith("#")
            }
            missing = [line for line in required if line not in active]
            if not missing:
                log.info(
                    "NFS coredump already configured on %s; skipping daemon-reexec",
                    host,
                )
                continue
            for line in missing:
                nfs_node.exec_command(sudo=True, cmd=f"echo {line} >> {conf_file}")
            nfs_node.exec_command(sudo=True, cmd="systemctl daemon-reexec")
        except Exception:
            raise OperationFailedError(f"failed enable coredump for {nfs_node}")


def get_nfs_pid_and_memory(nfs_nodes):
    """get nfs-ganesha pid and memory consumption(RSS)
    Args:
        nfs_nodes(obj): nfs server node
    Returns:
        nfs_server_info(dic): {"nfs server1": ["PID","RSS(MB)"], "nfs server2": ["PID","RSS(MB)"]}
    """
    nfs_server_info = {}
    if not isinstance(nfs_nodes, list):
        nfs_nodes = [nfs_nodes]

    for nfs_node in nfs_nodes:
        try:
            pid = nfs_node.exec_command(sudo=True, cmd="pgrep ganesha")[0].strip()
            rss = nfs_node.exec_command(sudo=True, cmd=f"ps -p {pid} -o rss=")[
                0
            ].strip()
            nfs_server_info[nfs_node.hostname] = [pid, rss]
        except Exception:
            raise OperationFailedError(
                f"failed get nfs process ID and rss for {nfs_node}"
            )
    return nfs_server_info


def permission(client, nfs_name, nfs_export, old_permission, new_permission):
    # Change export permissions to RO
    out = Ceph(client).nfs.export.get(nfs_name, f"{nfs_export}_0")
    client.exec_command(sudo=True, cmd=f"echo '{out}' > export.conf")
    client.exec_command(
        sudo=True,
        cmd=f'sed -i \'s/"access_type": "{old_permission}"/"access_type": "{new_permission}"/\' export.conf',
    )
    Ceph(client).nfs.export.apply(nfs_name, "export.conf")

    # Wait till the NFS daemons are up
    sleep(10)


def enable_v3_locking(installer, nfs_name, nfs_node, nfs_server_name):
    """
    Enable NLM (Network Lock Manager) support for NFSv3 locking.

    Args:
        installer: Ceph installer node
        nfs_name: Name of the NFS cluster
        nfs_node: NFS server node
        nfs_server_name: Hostname of the NFS server
    """
    log.info(f"Enabling v3 locking for NFS cluster: {nfs_name}")

    # Get Ceph version to determine which flags to add
    ceph_version = get_ceph_version(installer, prefix_cephadm=True)
    log.info(f"Detected Ceph version: {ceph_version}")

    # Build spec lines - enable_nlm is always required for v3 locking
    spec_lines = ["    enable_nlm: true"]
    log.info("Adding enable_nlm: true to NFS spec")

    # --enable-nfsv3 flag was introduced after 8.1z4 (19.2.1-292); only add for newer
    if LooseVersion(ceph_version) > LooseVersion("19.2.1-292"):
        log.info(
            f"Ceph version {ceph_version} is above 19.2.1-292, adding enable_nfsv3: true"
        )
        spec_lines.append("    enable_nfsv3: true")

    spec_block = "\n".join(spec_lines)
    content = f"""service_type: nfs
service_id: {nfs_name}
placement:
    hosts:
        - {nfs_server_name}
spec:
{spec_block}"""

    log.info(f"Generated NFS Ganesha spec:\n{content}")

    # Write spec to local file
    with open("ganesha.yaml", "w") as f:
        yaml.dump(content, f)
    log.debug("Spec file written to local ganesha.yaml")

    # Adding the configurations into the ganesha.yaml file inside cephadm shell
    log.info("Creating ganesha.yaml inside cephadm shell")
    cmd = f"echo '{content}' >> ganesha.yaml"
    CephAdm(installer).shell(cmd=cmd)

    # Mount the spec file inside shell and apply changes
    log.info("Applying NFS Ganesha spec using ceph orch apply")
    cmd = (
        "--mount ganesha.yaml:/var/lib/ceph/ganesha.yaml -- "
        "ceph orch apply -i /var/lib/ceph/ganesha.yaml"
    )
    CephAdm(installer).shell(cmd=cmd)

    # Restart the NFS Ganesha service
    log.info(f"Redeploying NFS Ganesha service: nfs.{nfs_name}")
    CephAdm(installer).ceph.orch.redeploy(service=f"nfs.{nfs_name}")

    # Wait till the NFS daemons are up
    log.info("Waiting for NFS daemons to be ready...")
    sleep(10)

    verify_nfs_ganesha_service(node=installer, timeout=300)
    log.info("NFS Ganesha service is up and running")

    # Verify the NFS spec has enable_nlm set after applying config
    log.info("Verifying NFS service spec contains enable_nlm configuration")
    cmd = f"cephadm shell -- ceph orch ls --service-name nfs.{nfs_name} --export"
    out, _ = installer.exec_command(sudo=True, cmd=cmd)
    log.debug(f"NFS service spec after apply:\n{out}")
    if "enable_nlm: true" not in out:
        log.error("enable_nlm: true not found in NFS service spec")
        log.error(f"Exported spec output: {out}")
        raise OperationFailedError(
            "NFS service spec does not contain enable_nlm: true after applying config"
        )
    log.info("NFS service spec verified: enable_nlm is set to true")

    # Start the rpc-statd service on server for NLM support
    log.info(f"Starting rpc-statd service on NFS node: {nfs_node.hostname}")
    cmd = "sudo systemctl start rpc-statd"
    nfs_node.exec_command(cmd=cmd)
    log.info("rpc-statd service started successfully")

    # Open the NLM port in firewall
    log.info("Opening NLM (nlockmgr) port in firewall")
    ports_to_open = ["nlockmgr", "mountd"]
    open_mandatory_v3_ports(nfs_node, ports_to_open)
    log.info("NFSv3 locking (NLM) enabled successfully")


def getfattr(client, file_path, attribute_name=None):
    # Fetch the extended attribute for file or directory
    """
    Args:
    attribute_name (str): Specific attribute name to retrieve. If None, retrieves all attributes.
    file_path (str): Path to the file/dir whose extended attribute is to be retrieved.
    """
    cmd = f"getfattr -d {file_path}"
    if attribute_name:
        cmd += " -n user.{attribute_name}"
    out = client.exec_command(sudo=True, cmd=cmd)
    log.info(out)
    return out


def setfattr(client, file_path, attribute_name, attribute_value):
    """
    Sets the value of an extended attribute on a file using setfattr command.

    Args:
    - file_path (str): Path to the file/dir where the extended attribute is to be set.
    - attribute_name (str): Name of the extended attribute to set.
    - attribute_value (str): Value to set for the extended attribute.
    """
    cmd = f"setfattr -n user.{attribute_name} -v {attribute_value} {file_path}"
    out = client.exec_command(sudo=True, cmd=cmd)
    return out


def removeattr(client, file_path, attribute_name):
    """
    Remove the value of an extended attribute on a file.

    Args:
    - file_path (str): Path to the file/dir where the extended attribute needs tp be removed.
    - attribute_name (str): Name of the extended attribute to be removed.
    """
    cmd = f"setfattr -x user.{attribute_name} {file_path}"
    out = client.exec_command(sudo=True, cmd=cmd)
    return out


def _assert_no_stale_nfs_deps(client, nfs_name, prefix_cephadm=False):
    names = [nfs_name] if isinstance(nfs_name, str) else list(nfs_name)
    prefixes = tuple(f"nfs.{n}." for n in names)
    prefix = "cephadm shell -- " if prefix_cephadm else ""
    out, _ = client.exec_command(
        sudo=True, cmd=f"{prefix}ceph config-key ls -f json", check_ec=False
    )
    keys = [
        k
        for k in json.loads(out or "[]")
        if k.startswith("mgr/cephadm/host.") and ".devices." not in k
    ]
    stale = {}
    for key in keys:
        out, _ = client.exec_command(
            sudo=True, cmd=f"{prefix}ceph config-key get '{key}'", check_ec=False
        )
        if not out:
            continue
        cache = json.loads(out)
        host = key.split("mgr/cephadm/host.", 1)[1].split(";")[0]
        bad = [
            d
            for d in cache.get("daemon_config_deps", {})
            if d.startswith(prefixes) and d not in cache.get("daemons", {})
        ]
        if bad:
            stale[host] = bad
    if stale:
        raise OperationFailedError(f"Stale daemon_config_deps for {names}: {stale}")
    log.info("No stale daemon_config_deps for NFS cluster(s) %s", names)


def check_nfs_daemons_removed(client, nfs_name=None, prefix_cephadm=False):
    """Check NFS daemons are removed; verify deleted cluster deps are cleared.

    Use prefix_cephadm=True when running on installer (no host ceph binary).
    When ``nfs_name`` is set, only that cluster must be gone — other NFS
    services may remain (e.g. suite cluster during upgrade + rotate-key).
    """
    if not prefix_cephadm:
        check_nfs_daemons_removed_retry(client, nfs_name)
    if nfs_name:
        ceph_version = get_ceph_version(client, prefix_cephadm=prefix_cephadm)
        if ceph_version and LooseVersion(ceph_version) >= LooseVersion("20.2.2-75"):
            _assert_no_stale_nfs_deps(client, nfs_name, prefix_cephadm=prefix_cephadm)


@retry(OperationFailedError, tries=30, delay=10, backoff=1)
def check_nfs_daemons_removed_retry(client, nfs_name=None):
    """
    Helper function to check if NFS daemons are removed.
    Raises OperationFailedError if daemons are still present (to trigger retry).
    Returns True if all daemons are removed.

    When nfs_name is set, only that cluster's orch service is checked
    (``ceph orch ls --service-name nfs.<name>``), so unrelated NFS services
    do not block cleanup (e.g. suite cluster during upgrade + rotate-key).
    """
    # We are increasing the timeout to 300 seconds to avoid the timeout error
    # with some of the QoS tests which were intermittently failing to cleanup
    if nfs_name:
        names = [nfs_name] if isinstance(nfs_name, str) else list(nfs_name)
        for name in names:
            out, _ = client.exec_command(
                sudo=True,
                cmd=f"ceph orch ls --service-name nfs.{name}",
                check_ec=False,
            )
            log.info(out)
            out = (out or "").strip()
            if out and "No services reported" not in out:
                raise OperationFailedError(f"NFS service nfs.{name} still present")
        log.info("NFS service(s) removed: %s", names)
        return True

    out, _ = client.exec_command(sudo=True, cmd="ceph orch ls --service-type=nfs")
    log.info(out)
    out = out.strip()
    if "No services reported" in out:
        log.info("All NFS daemons have been removed.")
        return True
    raise OperationFailedError("NFS daemons still present")


def _orch_ps_json_stdout(installer_node, cmd):
    """Return stripped stdout from ``ceph orch ps`` as a string (handles str or file-like)."""
    raw, _ = installer_node.exec_command(
        sudo=True, cmd=cmd, timeout=120, check_ec=False
    )
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw.strip()
    return raw.read().decode().strip()


def _resolve_nfs_nodes_for_service_ids(installer_node, nfs_objects, cluster_nodes):
    """
    Map ``ceph orch ps`` hostnames for ``nfs.<service_id>`` to Ceph test node objects.

    Used when ``create_nfs_via_file_and_verify`` is called without an explicit ``nfs_nodes``
    list (for example multi-instance spec apply from a single installer).
    """
    if not cluster_nodes:
        return []
    service_ids = [
        o.get("service_id")
        for o in nfs_objects
        if isinstance(o, dict) and o.get("service_id")
    ]
    if not service_ids:
        return []
    hostnames = set()
    for sid in service_ids:
        text = _orch_ps_json_stdout(
            installer_node,
            f"ceph orch ps --service_name nfs.{sid} --format json",
        )
        if not text:
            continue
        try:
            daemons = json.loads(text)
        except json.JSONDecodeError:
            log.warning("Could not parse orch ps JSON for nfs.%s", sid)
            continue
        for d in daemons:
            h = d.get("hostname")
            if h:
                hostnames.add(h)
    return [n for n in cluster_nodes if getattr(n, "hostname", None) in hostnames]


def _first_kmip_pem(val):
    """BYOK specs may store PEM as a bare string or a one-element tuple/list."""
    if isinstance(val, (list, tuple)):
        return val[0]
    return val


def create_nfs_via_file_and_verify(
    installer_node,
    nfs_objects,
    timeout,
    nfs_nodes=None,
    cluster_nodes=None,
    service_id=None,
    **kwargs,
):
    """
    Create a temporary YAML file with NFS Ganesha configuration.
    Args:
        installer_node: The node where the NFS Ganesha configuration will be applied.
                      Can be a single node or list of nodes (first node will be used)
        nfs_objects: List of NFS Ganesha configuration objects.
        nfs_nodes: Optional node objects for Enable_nfs_coredump after apply.
        cluster_nodes: Optional full cluster node list; when ``nfs_nodes`` does not
            resolve to any host, used with ``ceph orch ps`` via
            ``_resolve_nfs_nodes_for_service_ids`` to find Ganesha daemon nodes.
        service_id (str, optional): Passed to ``verify_nfs_ganesha_service`` so
            only the newly applied NFS cluster must be healthy.
        **kwargs: Optional ``timings`` dict and ``timings_key`` str to record when
            ``ceph orch apply`` completes. Optional ``nfs_name`` is an alias for
            ``service_id`` (OC/PEC helpers).
    Returns:
        bool: True if apply and verification succeeded, else False.
    """
    # Handle case where installer_node is a list
    if isinstance(installer_node, list):
        installer_node = installer_node[0]

    remote_spec = "/tmp/cephci_nfs_spec_{}.yaml".format(uuid.uuid4().hex)
    spec_fp = None
    try:
        spec_fp = installer_node.remote_file(
            sudo=True, file_name=remote_spec, file_mode="wb"
        )
        spec_fp.write(
            yaml.dump_all(
                nfs_objects,
                sort_keys=False,
                indent=2,
                default_flow_style=False,
                Dumper=_LiteralPemDumper,
            ).encode("utf-8")
        )
        spec_fp.flush()
    finally:
        if spec_fp is not None:
            try:
                spec_fp.close()
            except OSError:
                pass

    try:
        pos_args = []
        out, _ = installer_node.exec_command(sudo=True, cmd=f"cat {remote_spec}")
        log.info("NFS orch spec %s:\n%s", remote_spec, (out or "").strip())
        CephAdm(installer_node, mount="/tmp/").ceph.orch.apply(
            input=remote_spec, check_ec=True, pos_args=pos_args
        )
        timings = kwargs.get("timings")
        timings_key = kwargs.get("timings_key")
        if timings is not None and timings_key:
            from datetime import datetime

            triggered_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            timings[timings_key] = triggered_at
            log.info(
                "Orchestrator apply recorded at %s (key=%s)",
                triggered_at,
                timings_key,
            )
        scoped_id = service_id or kwargs.get("nfs_name")
        verify_nfs_ganesha_service(
            node=installer_node, timeout=timeout, service_id=scoped_id
        )
        log.info("NFS Ganesha spec file applied successfully.")
        nodes_for_coredump = None
        if nfs_nodes:
            nodes_for_coredump = (
                nfs_nodes if isinstance(nfs_nodes, list) else [nfs_nodes]
            )
        if not nodes_for_coredump and cluster_nodes:
            resolved = _resolve_nfs_nodes_for_service_ids(
                installer_node, nfs_objects, cluster_nodes
            )
            if resolved:
                nodes_for_coredump = resolved
        if nodes_for_coredump:
            log.info(
                "Enabling NFS coredump on node(s): %s",
                [getattr(n, "hostname", n) for n in nodes_for_coredump],
            )
            Enable_nfs_coredump(nodes_for_coredump)
        else:
            log.warning(
                "Enable_nfs_coredump skipped: provide nfs_nodes or cluster_nodes "
                "to create_nfs_via_file_and_verify so Ganesha hosts can be resolved."
            )
        return True
    except Exception as err:
        log.error(f"Failed to apply NFS Ganesha spec file: {err}")
        return False
    finally:
        installer_node.exec_command(
            sudo=True, cmd="rm -f {}".format(remote_spec), check_ec=False
        )


def delete_nfs_clusters_in_parallel(installer_node, timeout=300, clusters=None):
    """
    Delete NFS clusters in batch.
    Args:
        installer_node: The node where the NFS Ganesha configuration will be applied.
        nfs_objects: List of NFS Ganesha configuration objects.
    """
    if not clusters:
        clusters = CephAdm(installer_node).ceph.nfs.cluster.ls()
    else:
        clusters = clusters
    with ThreadPoolExecutor(max_workers=None) as executor:
        futures = [
            executor.submit(
                CephAdm(installer_node).ceph.nfs.cluster.delete,
                cluster,
            )
            for cluster in clusters
        ]
        for future in futures:
            future.result()
    log.info("All NFS clusters deletion initiated.")
    # Check if any NFS Ganesha service is still running
    for w in WaitUntil(timeout=timeout, interval=5):
        raw_ls = CephAdm(installer_node).ceph.orch.ls(format="json", service_type="nfs")
        try:
            result = json.loads(raw_ls)
        except (ValueError, TypeError) as exc:
            # t166: while teardown is in flight, orch ls prints
            # 'No services reported' (or an empty body) instead of JSON —
            # treat as "not yet gone" and keep polling until the deadline
            # rather than failing the cleanup on a transient status line.
            log.error(
                "orch ls output not JSON yet (deletion in flight): %r (%s)",
                raw_ls,
                exc,
            )
            result = None
        if (
            result is None
            or all(x["status"]["running"] == 0 for x in result)
            or not result
        ):
            log.info("sleep(10)  # Allow some time for the service to stabilize")
            sleep(10)
            log.info(
                "\n"
                + "=" * 30
                + "\n"
                + "All NFS Ganesha services are down. Time taken : -- %s seconds \n"
                + "=" * 30,
                w._attempt * w.interval,
            )
            # Installer has no host ceph binary; use cephadm shell for host-cache check
            check_nfs_daemons_removed(installer_node, clusters, prefix_cephadm=True)
            return True
        else:
            log.error(
                "\n \n NFS Ganesha services are still running after deletion trying again...... "
                "Time remaining : -- %s seconds \n",
                int(max(0, timeout - (time() - w._start))),
            )
            log.debug("Current status: %s", result)
    if w.expired:
        raise OperationFailedError(
            "NFS Ganesha services are still running after deletion. Timeout expired. -- %s seconds"
            % timeout
        )


def _add_firewalld_tcp_port(nfs_node, port):
    """Open a public-zone TCP port in the runtime and permanent rulesets.

    Do not reload firewalld. ``firewall-cmd --reload`` replaces the runtime
    ruleset with the permanent one and drops ports cephadm opened only at
    runtime, including NFS 2049. The client then gets firewalld REJECT, which
    ``mount.nfs`` reports as ``No route to host`` for the whole retry window.
    """
    for permanent in (False, True):
        cmd = "sudo firewall-cmd --zone=public --add-port=%s/tcp" % port
        if permanent:
            cmd += " --permanent"
        out, err, exit_code, _ = nfs_node.exec_command(
            sudo=True, cmd=cmd, verbose=True, check_ec=False
        )
        text = "%s\n%s" % (out or "", err or "")
        if exit_code == 0 or "ALREADY_ENABLED" in text:
            log.info(
                "Opened firewall port %s/tcp (%s) on %s",
                port,
                "permanent" if permanent else "runtime",
                nfs_node.hostname,
            )
            continue
        raise OperationFailedError(
            "Failed to open firewall port %s/tcp on %s: %s"
            % (port, nfs_node.hostname, text.strip())
        )


def _remember_rpc_port(service_ports, service, proto, port):
    """Keep the TCP port when rpcinfo lists both TCP and UDP."""
    current = service_ports.get(service)
    if current is None or proto == "tcp":
        service_ports[service] = port


@retry(OperationFailedError, tries=4, delay=5, backoff=2)
def open_mandatory_v3_ports(nfs_node, ports_to_open):
    """
    Open the required ports for NFSv3 mount based on rpcinfo output.
    (portmapper, mountd, nlockmgr) and opens them in the firewall.

    Also opens TCP 2049. Mounts use that port, and cephadm's runtime rule for
    it must stay in place. Ports are added to the runtime and permanent
    rulesets without ``firewall-cmd --reload``.

    Args:
        nfs_node: NFS server node where ports need to be opened
        ports_to_open: List of service names to open (e.g., ["nlockmgr", "mountd"])

    Raises:
        OperationFailedError: If rpcinfo fails or required service port is not found
    """
    log.info(f"Opening NFSv3 ports on node: {nfs_node.hostname}")
    log.info(f"Services to open: {ports_to_open}")

    service_ports_mapping = {
        "portmapper": None,
        "mountd": None,
        "nlockmgr": None,
        "nfs": None,
    }

    log.info("Querying rpcinfo for service ports")
    cmd = "sudo rpcinfo -p"
    out, _ = nfs_node.exec_command(sudo=True, cmd=cmd)
    log.debug(f"rpcinfo output:\n{out}")

    if not out:
        log.error(f"Failed to execute rpcinfo -p on {nfs_node.hostname}")
        raise OperationFailedError(
            f"rpcinfo -p returned empty output on {nfs_node.hostname}"
        )

    for line in out.splitlines():
        if "program vers proto port service" in line or not line.strip():
            continue
        columns = line.split()
        if len(columns) < 5:
            continue
        proto, port, service = columns[2], columns[3], columns[4]
        if service in service_ports_mapping:
            _remember_rpc_port(service_ports_mapping, service, proto, port)

    log.debug(f"Discovered service ports: {service_ports_mapping}")

    ports = []
    for service in ports_to_open:
        port_to_open = service_ports_mapping.get(service)
        if not port_to_open:
            log.error(f"{service} port not found in rpcinfo output")
            log.error(f"Available services: {service_ports_mapping}")
            raise OperationFailedError(f"{service} port not found in rpcinfo output")
        if port_to_open not in ports:
            ports.append(port_to_open)

    nfs_port = service_ports_mapping.get("nfs") or "2049"
    if nfs_port not in ports:
        ports.append(nfs_port)

    for port_to_open in ports:
        _add_firewalld_tcp_port(nfs_node, port_to_open)

    listed, _ = nfs_node.exec_command(
        sudo=True, cmd="sudo firewall-cmd --list-ports", check_ec=False
    )
    log.info(
        "Active firewall ports on %s: %s",
        nfs_node.hostname,
        (listed or "").strip(),
    )


def chown_mount_for_cephuser(client, mount_name):
    """Transfer mount point ownership to cephuser for non-root client IO."""
    # Verify cephuser exists
    try:
        client.exec_command(sudo=True, cmd="id cephuser")
    except CommandFailed:
        log.error("cephuser does not exist on client")
        raise OperationFailedError("cephuser not found - cannot transfer ownership")

    # Perform chown with verification
    try:
        client.exec_command(sudo=True, cmd=f"chown cephuser:cephuser {mount_name}")
        # Verify ownership changed
        out, _ = client.exec_command(sudo=True, cmd=f"stat -c '%U:%G' {mount_name}")
        if "cephuser:cephuser" not in out:
            raise OperationFailedError(f"Ownership verification failed: {out}")
        log.info("Transferred ownership of %s to cephuser", mount_name)
    except CommandFailed as e:
        log.error(f"Failed to chown {mount_name}: {e}")
        raise OperationFailedError(f"chown operation failed: {e}")


@retry((OperationFailedError, MountFailedError), tries=3, delay=5, backoff=2)
def mount_retry(
    client,
    mount_name,
    version,
    port,
    nfs_server,
    export_name,
    **kwargs,
):
    chown_cephuser = kwargs.pop("chown_cephuser", False)
    nfs_mount(
        client,
        mount_name,
        version,
        port,
        nfs_server,
        export_name,
        **kwargs,
    )
    if chown_cephuser:
        chown_mount_for_cephuser(client, mount_name)
    return True


def nfs_mount(client, mount_name, version, port, nfs_server, export_name, **kwargs):
    """Mount NFS without passing unsupported ``-o mounttimeout`` on RHEL."""
    Mount(client).nfs(
        mount=mount_name,
        version=version,
        port=port,
        server=nfs_server,
        export=export_name,
        **normalize_mount_kwargs(kwargs),
    )


def _cleanup_stale_nfs_mount(client, mount_name):
    """Best-effort unmount when a probe mount failed partway."""
    try:
        Unmount(client).unmount(mount_name)
    except Exception as exc:
        log.debug("Ignoring unmount cleanup for %s: %s", mount_name, exc)


def wait_for_nfs_and_mount(
    client,
    mount_name,
    version,
    port,
    nfs_server,
    export_name,
    installer_node=None,
    nfs_name=None,
    nfs_wait_timeout=300,
    mount_timeout=120,
    mount_tries=2,
    chown_cephuser=False,
    **kwargs,
):
    """
    Mount NFS after Ganesha is healthy, using fail-fast mount timeouts.

    Intended for post-create and upgrade scenarios where ``mount -t nfs`` can
    block for minutes if Ganesha is still starting or in NFSv4 grace.

    Each retry cycle:

    1. :func:`wait_for_nfs_ganesha_daemons` — ``ceph orch ps`` shows NFS daemons
       ``running`` with a container (when *installer_node* is set).
    2. :func:`wait_for_nfs_endpoint_ready` — NFS TCP port accepts connections
       from *client*.
    3. ``mount -t nfs`` with cephci ``timeout`` (not ``-o mounttimeout``).

    Polls until *nfs_wait_timeout* or mount succeeds.

    Args:
        client: Client node to mount on.
        mount_name: Local mount path (must exist or be created by caller).
        version: NFS version (e.g. ``4.1``).
        port: NFS data port.
        nfs_server: Backend IP or hostname from cluster info.
        export_name: Export pseudo path.
        installer_node: Installer for orchestrator daemon polling.
        nfs_name: NFS cluster name to scope ``ceph orch ps``.
        nfs_wait_timeout: Max seconds for the full poll-and-mount loop.
        mount_timeout: Per-mount command timeout.
        mount_tries: Unused legacy parameter; retries are driven by WaitUntil.
        chown_cephuser: Chown mount dir to cephuser after success.
        **kwargs: Extra mount options passed to :func:`nfs_mount`.

    Returns:
        bool: True on successful mount.

    Raises:
        OperationFailedError: On timeout or repeated mount failure.
    """
    mount_kwargs = normalize_mount_kwargs(
        {
            "timeo": kwargs.pop("timeo", 30),
            "retrans": kwargs.pop("retrans", 2),
            "timeout": kwargs.pop("timeout", min(mount_timeout, 60)),
            **kwargs,
        }
    )
    last_err = None
    per_check_timeout = min(60, nfs_wait_timeout)

    for w in WaitUntil(timeout=nfs_wait_timeout, interval=5):
        if installer_node is not None:
            wait_for_nfs_ganesha_daemons(
                installer_node,
                timeout=per_check_timeout,
                nfs_name=nfs_name,
            )
        wait_for_nfs_endpoint_ready(
            client,
            nfs_server,
            port,
            timeout=per_check_timeout,
        )
        try:
            nfs_mount(
                client,
                mount_name,
                version,
                port,
                nfs_server,
                export_name,
                **mount_kwargs,
            )
            if chown_cephuser:
                chown_mount_for_cephuser(client, mount_name)
            return True
        except (OperationFailedError, MountFailedError) as err:
            last_err = err
            _cleanup_stale_nfs_mount(client, mount_name)
            log.warning(
                "NFS mount not ready for %s:%s on %s (attempt %s, ~%ss): %s",
                nfs_server,
                export_name,
                mount_name,
                w._attempt,
                w._attempt * w.interval,
                err,
            )

    if last_err is not None:
        raise last_err
    raise OperationFailedError(
        "Timed out after %ss waiting to mount %s:%s on %s"
        % (nfs_wait_timeout, nfs_server, export_name, mount_name)
    )


@retry(OperationFailedError, tries=5, delay=10, backoff=2)
def mount_cleanup_retry(client, mount_name):
    try:
        _, err = client.exec_command(
            sudo=True, cmd=f"rm -rf {mount_name}/*", timeout=120
        )
        if err:
            raise OperationFailedError("Failed to cleanup the mount directory")
    except CommandFailed as e:
        log.warning(
            "rm -rf %s/* failed on %s: %s — skipping, will proceed to unmount",
            mount_name,
            client.hostname,
            e,
        )
    return True


@retry(OperationFailedError, tries=4, delay=5, backoff=2)
def fuse_mount_retry(client, mount, **kwargs):
    """
    Retry mounting NFS using FUSE.
    Args:
        client: Client node where the mount is to be performed.
        mount: Mount point path.
        **kwargs: Additional arguments for the Mount method.
    """
    if FuseMount(client).mount(
        client_hostname=client.hostname, mount_point=mount, **kwargs
    ):
        raise OperationFailedError("Failed to fuse mount nfs on %s" % client.hostname)
    return True


def _nfs_daemon_not_ready(daemon):
    return str(
        daemon.get("status_desc", "")
    ).strip().lower() != "running" or not daemon.get("container_id")


def wait_for_nfs_ganesha_daemons(node, timeout=300, interval=5, nfs_name=None):
    """
    Poll ``ceph orch ps`` until every NFS daemon is running with a container.

    This is the **orchestrator readiness** check — Ganesha containers exist and
    report ``running``. It does not guarantee ``ceph nfs cluster info`` already
    lists ``backend`` entries; pair with
    :func:`wait_for_nfs_cluster_backend_endpoint` for full cluster readiness.

    Aggregate ``orch ls`` counts can report success while individual daemons
    are still in ``starting``; per-daemon ``orch ps`` avoids mounting too early.

    Args:
        node: Installer (or any node that can run ``cephadm orch ps``).
        timeout: Max seconds to wait.
        interval: Seconds between polls.
        nfs_name: Optional cluster name; scopes poll to ``nfs.<nfs_name>``.

    Returns:
        bool: True when all matching daemons are ready.

    Raises:
        OperationFailedError: On timeout.
    """
    cephadm = CephAdm(node)
    for w in WaitUntil(timeout=timeout, interval=interval):
        ps_kw = {"format": "json", "daemon_type": "nfs"}
        if nfs_name:
            ps_kw["service_name"] = f"nfs.{nfs_name}"
        raw = cephadm.ceph.orch.ps(**ps_kw)
        daemons = json.loads(raw) if raw else []
        if not daemons:
            log.info(
                "Waiting for NFS daemons: none reported yet (~%ss elapsed)",
                w._attempt * w.interval,
            )
            continue

        pending = [d for d in daemons if _nfs_daemon_not_ready(d)]
        if not pending:
            log.info(
                "\n"
                + "=" * 30
                + "\n"
                + "NFS Ganesha daemons are running. Time taken: %s seconds\n"
                + "=" * 30,
                w._attempt * w.interval,
            )
            return True

        for daemon in pending:
            log.info(
                "Waiting for NFS daemon %s on %s: status=%s container_id=%s",
                daemon.get("daemon_name"),
                daemon.get("hostname"),
                daemon.get("status_desc"),
                daemon.get("container_id") or "none",
            )
        log.info(
            "NFS Ganesha not ready yet; %ss remaining",
            timeout - (w._attempt * w.interval),
        )

    raise OperationFailedError(
        "Timed out after %ss waiting for NFS daemons to reach running state" % timeout
    )


def wait_for_nfs_endpoint_ready(node, server, port, timeout=300, interval=5):
    """
    Poll until the NFS server TCP port accepts connections from *node*.

    **Endpoint readiness** — Ganesha is listening on the backend IP:port even
    if the orchestrator already reports daemons running. Used after daemon
    polls before ``mount -t nfs``, especially after restarts or NFSv4 grace.

    Args:
        node: Node that probes connectivity (usually the mounting client).
        server: Backend IP or hostname.
        port: NFS data port.
        timeout: Max seconds to wait.
        interval: Seconds between probes.

    Returns:
        bool: True when the port is reachable.

    Raises:
        OperationFailedError: On timeout.
    """
    server_ip = str(server).split("/")[0]
    port = int(port)
    for w in WaitUntil(timeout=timeout, interval=interval):
        for cmd in (
            f"nc -z -w 3 {server_ip} {port} 2>/dev/null",
            f"timeout 3 bash -c 'cat < /dev/null > /dev/tcp/{server_ip}/{port}'",
        ):
            node.exec_command(sudo=True, cmd=cmd, check_ec=False)
            if int(getattr(node, "exit_status", 1)) == 0:
                log.info(
                    "NFS endpoint %s:%s reachable from %s after ~%ss",
                    server_ip,
                    port,
                    node.hostname,
                    w._attempt * w.interval,
                )
                return True
        log.info(
            "NFS endpoint %s:%s not reachable from %s yet; %ss remaining",
            server_ip,
            port,
            node.hostname,
            timeout - (w._attempt * w.interval),
        )

    raise OperationFailedError(
        "Timed out after %ss waiting for NFS endpoint %s:%s on %s"
        % (timeout, server_ip, port, node.hostname)
    )


def verify_nfs_ganesha_service(node, timeout, service_id=None, nfs_name=None):
    """
    Verify NFS-Ganesha orchestrator daemons are running.

    Thin wrapper around :func:`wait_for_nfs_ganesha_daemons` used by tests that
    redeploy NFS specs and need a simple pass/fail readiness gate.

    Args:
        node: Installer node for ``ceph orch ps``.
        timeout: Max seconds to wait for daemons.
        service_id (str, optional): NFS cluster service_id to scope the poll.
        nfs_name (str, optional): Alias for ``service_id`` (upgrade/legacy callers).
    Returns:
        bool: True when daemons are ready.
    """
    cluster = service_id or nfs_name
    wait_for_nfs_ganesha_daemons(node, timeout=timeout, nfs_name=cluster)
    return True


def create_multiple_nfs_instance_via_spec_file(
    spec, replication_number, installer, timeout=300, **kwargs
):
    """
    Create multiple NFS Ganesha service instances from a base spec file.

    This function takes a service specification dictionary (as used in Ceph orchestrator),
    clones it `replication_number` times, and increments the `service_id`, `port`, and
    `monitoring_port` fields for each replica. The generated spec list is then used to
    deploy the instances on the Ceph cluster via `create_nfs_via_file_and_verify`.

    Args:
        spec (dict): Base NFS Ganesha service spec containing:
                     - service_type (str): common name for nfs instances
                     - service_id (str): Base identifier for the service
                     - placement.host_pattern (str): Node(s) to host the service(s)
                     - spec.port (int): Base NFS server port
                     - spec.monitoring_port (int): Base prometheus exporter port
        replication_number (int): Number of NFS instances to create.
        installer (CephAdm or str): Installer node or handler used for deployment.
        timeout (int, optional): Timeout in seconds for instance creation and verification.
                                 Defaults to 300.
        cluster_nodes (list, optional): All Ceph cluster nodes; used to resolve NFS
            daemon hosts for ``Enable_nfs_coredump`` when ``nfs_nodes`` is not passed
            to ``create_nfs_via_file_and_verify``.

    Returns:
        list: One spec dict per instance on success.
        int: ``1`` on failure.
    """
    cluster_nodes = kwargs.get("cluster_nodes")
    try:
        new_objects = []
        for i in range(replication_number):
            service_id = f"{spec['service_id']}{i if i != 0 else ''}"
            port = spec["spec"]["port"] + i
            monitoring_port = spec["spec"]["monitoring_port"] + i

            new_object = {
                "service_type": spec["service_type"],
                "service_id": service_id,
                "placement": {"host_pattern": spec["placement"]["host_pattern"]},
                "spec": {
                    "port": port,
                    "monitoring_port": monitoring_port,
                    "kmip_cert": _first_kmip_pem(spec["kmip_cert"]),
                    "kmip_key": _first_kmip_pem(spec["kmip_key"]),
                    "kmip_ca_cert": _first_kmip_pem(spec["kmip_ca_cert"]),
                    "kmip_host_list": spec["kmip_host_list"],
                },
            }

            new_objects.append(new_object)

            log.debug(
                f"Prepared spec for NFS instance {i + 1}/{replication_number}: "
                f"service_id={service_id}, port={port}, monitoring_port={monitoring_port}"
            )

        log.info(
            f"Creating {replication_number} NFS Ganesha instance(s) "
            f"using base spec service_id='{spec['service_id']}'..."
        )
        log.debug("Full generated specs: %s", _redact_kmip_key_for_log(new_objects))

        # Deploy the NFS service(s) via orchestrator
        if not create_nfs_via_file_and_verify(
            installer, new_objects, timeout, cluster_nodes=cluster_nodes
        ):
            log.error("NFS Ganesha instance creation failed during verification.")
            return 1

        log.info(
            f"Successfully created {replication_number} NFS Ganesha instance(s) "
            f"with IDs: {[obj['service_id'] for obj in new_objects]}"
        )
        return new_objects

    except KeyError as e:
        log.error(f"Missing required key in spec: {e}")
        return 1
    except Exception as e:
        log.error(f"Unexpected error creating NFS Ganesha instances: {e}")
        return 1


def dynamic_cleanup_common_names(
    clients, mounts_common_name, clusters=None, mount_point="/mnt/", group_name=None
):
    """
    Dynamically clean up NFS resources by common name.

    Steps performed:
        1. Unmount and remove all directories matching the given mount name prefix on all clients.
        2. Delete all NFS exports in the specified clusters.
        3. Delete all CephFS subvolumes associated with the exports.
        4. Delete all NFS clusters.
        5. Check for NFS coredumps and raise if found.

    Args:
        clients (list): List of client nodes.
        mounts_common_name (str): Prefix for mount directories to clean up.
        clusters (list, optional): List of NFS cluster names to clean up. If None, will auto-discover.
        mount_point (str, optional): Base mount directory. Default is "/mnt/".
        group_name (str, optional): CephFS subvolume group name.
    Raises:
        NfsCleanupFailed: If coredump is found or cleanup times out.
        OperationFailedError: If unmount or resource deletion fails.
    """
    if not isinstance(clients, list):
        clients = [clients]
    # Check for NFS coredump on all NFS nodes before cleanup
    nfs_nodes = []
    coredump_path = "/var/lib/systemd/coredump"
    if ceph_cluster_obj:
        nfs_nodes = ceph_cluster_obj.get_nodes("nfs")

    # Step 1: Unmount and remove all matching mount directories on each client
    for client in clients:
        log.info(f"Starting mount cleanup on client {client.hostname}")
        for w in WaitUntil(timeout=600, interval=10):
            # Find all mounts matching the common name prefix
            mounts = [
                x
                for x in client.get_dir_list(mount_point)
                if x.startswith(mounts_common_name)
            ]
            if not mounts:
                log.info(
                    f"No mounts found with prefix '{mounts_common_name}' on {client.hostname}"
                )
                break
            for mount in mounts:
                log.info(f"Removing files from mount {mount} on {client.hostname}")
                client.remove_file(f"{mount_point}{mount}/*")
                log.info(f"Unmounting {mount_point}{mount} on {client.hostname}")
                if Unmount(client).unmount(mount_point + mount):
                    log.error(
                        f"Failed to unmount {mount_point}{mount} on {client.hostname}"
                    )
                    raise OperationFailedError(
                        f"Failed to unmount {mount_point}{mount} nfs on {client.hostname}"
                    )
                client.exec_command(sudo=True, cmd=f"rm -rf {mount_point}{mount}")
                log.info(
                    f"Removed mount directory {mount_point}{mount} on {client.hostname}"
                )
            break
        if w.expired:
            log.error(f"Timeout while cleaning up mounts on {client.hostname}")
            raise NfsCleanupFailed(
                "Failed to cleanup nfs mount dir even after multiple iterations. Timed out!"
            )

    # Step 2: Delete all exports in each cluster
    client = clients[0]
    if not clusters:
        clusters = Ceph(client).nfs.cluster.ls()
        log.info(f"Auto-discovered clusters for cleanup: {clusters}")
    if not isinstance(clusters, list):
        clusters = [clusters]

    # Step 3: Delete all CephFS subvolumes associated with the exports
    subvols = json.loads(
        Ceph(client).fs.sub_volume.ls(volume="cephfs", group_name=group_name)
    )
    for cluster in clusters:
        try:
            exports = json.loads(Ceph(client).nfs.export.ls(cluster))
        except json.JSONDecodeError:
            log.warning(
                f"Failed to list exports for cluster '{cluster}'. Skipping export cleanup."
            )
            exports = []
        log.info(f"Found {len(exports)} exports in cluster '{cluster}': {exports}")

        for export in exports:
            Ceph(client).nfs.export.delete(cluster, export)
            log.info(f"Deleted export '{export}' in cluster '{cluster}'")

        sub_vols_infos = []
        for subvol in subvols:
            subvol_info = Ceph(client).fs.sub_volume.info(
                volume="cephfs", subvolume=subvol["name"], group_name=group_name
            )
            sub_vols_infos.append(subvol_info)
            for export in exports:
                # Check if export is referenced in the subvolume's pool_namespace
                if re.findall(export, subvol_info["pool_namespace"])[1:]:
                    log.info(f"Export '{export}' found in subvolume '{subvol['name']}'")
                    Ceph(client).fs.sub_volume.rm(
                        volume="cephfs",
                        subvolume=subvol["name"],
                        group_name=group_name,
                        force=True,
                    )
                    log.info(
                        f"Deleted subvolume '{subvol['name']}' in group '{group_name}'"
                    )

        # Step 4: Remove the NFS cluster itself
        Ceph(clients[0]).nfs.cluster.delete(cluster)
        log.info(f"Deleted NFS cluster '{cluster}'")

    # Step 5: Wait for all NFS daemons to be removed
    log.info("Waiting for all NFS daemons to be removed from the cluster...")
    check_nfs_daemons_removed(client, clusters)
    for nfs_node in nfs_nodes:
        if check_coredump_generated(nfs_node, coredump_path, setup_start_time):
            log.error(f"Coredump found on {nfs_node.hostname} after test execution.")
            raise NfsCleanupFailed(
                "Coredump generated post execution of the current test case"
            )
    log.info("Dynamic cleanup of NFS resources completed")


def get_ganesha_info_from_container(installer, nfs_service_name, nfs_host_node):
    """
    Retrieves Ganesha NFS daemon information from a containerized NFS service.
    This function extracts the process ID (PID) and related container information
    for a Ganesha NFS daemon running inside a container managed by Ceph orchestrator.
    Args:
        installer: CephAdm installer object used to execute ceph orchestrator commands
        nfs_service_name (str): Name of the NFS service to query (without 'nfs.' prefix)
        nfs_host_node: Host node object where the NFS container is running, used for
                       executing commands on the host system
    Returns:
        tuple: A tuple containing:
            - int or None: Host PID of the Ganesha process, or None if not found
            - dict or None: Dictionary containing container information with keys:
                - 'container_id': Container ID of the NFS service
                - 'hostname': Hostname where the container is running
                - 'container_pid': PID of the container process on the host
                - 'ganesha_pid_in_container': PID of Ganesha process inside container
                - 'host_ganesha_pid': Host PID of the Ganesha process
              Returns None if information cannot be retrieved
    Raises:
        Exception: Catches and logs any exceptions that occur during the process,
                   returning (None, None) on failure
    Note:
        This function uses podman commands to inspect containers and find process IDs.
        It requires sudo privileges on the host node to execute container inspection
        and process listing commands.

    """
    try:
        log.info(f"Getting Ganesha PID for service: {nfs_service_name}")

        # Get NFS service container information
        out = CephAdm(installer).ceph.orch.ps(
            service_name=f"nfs.{nfs_service_name}", format="json"
        )

        nfs_processes = json.loads(out)

        if not nfs_processes:
            log.error(f"No running processes found for NFS service {nfs_service_name}")
            return (None, None)

        host_name = getattr(nfs_host_node, "hostname", "")
        # HA deployments: orch ps lists every daemon and entry [0] may live
        # on a different host than nfs_host_node — podman inspect would then
        # hit the wrong node and every delegation capture dies with
        # 'no such object' (tentacle-exec 3911: all 8 delegation rows).
        # Prefer the daemon running on nfs_host_node.
        matching = [p for p in nfs_processes if p.get("hostname") == host_name]
        nfs_process = (matching or nfs_processes)[0]
        container_id = nfs_process.get("container_id", "")
        hostname = nfs_process.get("hostname", "")

        if not container_id:
            log.error("Container ID not found for NFS service")
            return (None, None)

        log.info(f"NFS container ID: {container_id} on host: {hostname}")

        # Method 1: Get PID from container inspection.
        # The daemon can be redeployed between the orch ps capture above and this
        # inspect (the delegation suite issues many orch redeploy/restart calls),
        # which invalidates the container ID with 'no such object'. Re-fetch the
        # ID fresh from orch ps on failure before giving up (t-reg#164: 8 rows).
        cmd = f"podman inspect {container_id} --format '{{{{.State.Pid}}}}'"
        out, err = nfs_host_node.exec_command(cmd=cmd, sudo=True, check_ec=False)

        if "no such object" in (str(out) + str(err)).lower():
            log.warning(
                f"Container {container_id} not found on {hostname};"
                " daemon likely redeployed — re-fetching container ID"
            )
            out = CephAdm(installer).ceph.orch.ps(
                service_name=f"nfs.{nfs_service_name}", format="json"
            )
            try:
                refreshed = json.loads(out)
                if refreshed:
                    refreshed_match = [
                        p for p in refreshed if p.get("hostname") == host_name
                    ]
                    refreshed_proc = (refreshed_match or refreshed)[0]
                    container_id = refreshed_proc.get("container_id", container_id)
                    hostname = refreshed_proc.get("hostname", hostname)
                    log.info(
                        f"Refreshed NFS container ID: {container_id} on {hostname}"
                    )
                    cmd = f"podman inspect {container_id} --format '{{{{.State.Pid}}}}'"
                    out, err = nfs_host_node.exec_command(
                        cmd=cmd, sudo=True, check_ec=False
                    )
                    if "no such object" in (str(out) + str(err)).lower():
                        # Still host-mismatched or mid-redeploy: fall back to
                        # every daemon until one inspects cleanly on this host.
                        for proc in refreshed:
                            cid = proc.get("container_id", "")
                            if not cid or cid == container_id:
                                continue
                            out, err = nfs_host_node.exec_command(
                                cmd=f"podman inspect {cid}"
                                " --format '{{.State.Pid}}'",
                                sudo=True,
                                check_ec=False,
                            )
                            if "no such object" not in (str(out) + str(err)).lower():
                                container_id = cid
                                hostname = proc.get("hostname", hostname)
                                log.info(
                                    "Fallback daemon found:"
                                    f" {container_id} on {hostname}"
                                )
                                break
            except (ValueError, IndexError) as e:
                # The refresh is best-effort: on a malformed/empty orch ps
                # response we keep the original inspect result and fall
                # through to the function's existing failure handling.
                log.warning(
                    f"Could not refresh NFS container ID from orch ps ({e});"
                    " keeping original inspect result"
                )

        if not err and out.strip().isdigit():
            container_pid = int(out.strip())
            log.info(f"Container PID: {container_pid}")

            # Method 2: Find Ganesha process inside container
            cmd = f"podman exec {container_id} ps aux | grep '[g]anesha.nfsd' | awk '{{print $2}}'"
            out, err = nfs_host_node.exec_command(cmd=cmd, sudo=True)

            if not err and out.strip():
                ganesha_pid_in_container = out.strip()
                log.info(f"Ganesha PID inside container: {ganesha_pid_in_container}")

                # Get the actual host PID (container PID + offset usually)
                # For most container runtimes, we can find the host PID through /proc
                cmd = "ps -ef | grep '[g]anesha.nfsd' | grep -v grep | awk '{print $2}'"
                out, err = nfs_host_node.exec_command(cmd=cmd, sudo=True)

                if not err and out.strip():
                    host_ganesha_pid = out.strip().split("\n")[0]
                    log.info(f"Ganesha host PID: {host_ganesha_pid}")

                    return (
                        int(host_ganesha_pid),
                        {
                            "container_id": container_id,
                            "hostname": hostname,
                            "container_pid": container_pid,
                            "ganesha_pid_in_container": ganesha_pid_in_container,
                            "host_ganesha_pid": host_ganesha_pid,
                        },
                    )

        log.error("Could not determine Ganesha PID")
        return (None, None)

    except Exception as e:
        log.error(f"Failed to get Ganesha PID: {e}")
        return (None, None)


def _nfs_service_daemon_names(client, nfs_name):
    """Return ``ceph orch ps`` daemon names for an NFS cluster/service id."""
    service = nfs_name if nfs_name.startswith("nfs.") else "nfs.{}".format(nfs_name)
    raw, _ = client.exec_command(
        sudo=True,
        cmd="ceph orch ps --service_name {} --format json".format(service),
        check_ec=False,
    )
    text = (raw or "").strip()
    if text:
        try:
            entries = json.loads(text)
            if isinstance(entries, dict):
                entries = [entries]
            names = [
                entry.get("daemon_name")
                for entry in entries
                if entry.get("daemon_name")
            ]
            if names:
                return names
        except json.JSONDecodeError:
            log.debug("Could not parse orch ps JSON for %s: %s", service, text[:200])

    out, _ = client.exec_command(
        sudo=True,
        cmd="ceph orch ps | grep {}".format(nfs_name),
        check_ec=False,
    )
    names = []
    for line in (out or "").splitlines():
        parts = line.split()
        if parts and parts[0].startswith("nfs."):
            names.append(parts[0])
    return names


def _cluster_fsid(node):
    """Return cluster FSID using ``ceph fsid`` with filesystem fallback."""
    fsid = Ceph(node).fsid()
    if fsid and len(fsid.strip()) >= 32 and "-" in fsid:
        return fsid.strip().split()[0]
    out, _ = node.exec_command(
        sudo=True,
        cmd="ls /var/lib/ceph 2>/dev/null",
        check_ec=False,
    )
    text = out if isinstance(out, str) else (out[0] if out else "")
    for name in (text or "").split():
        if len(name) == 36 and name.count("-") == 4:
            return name
    return None


def _daemon_hostname(daemon_name):
    """Extract host shortname from ``nfs.<cluster>.<id>.<host>.<suffix>``."""
    parts = daemon_name.split(".")
    return parts[-2] if len(parts) >= 6 else None


def _resolve_nfs_log_node(client, nfs_node, daemon_name):
    """Prefer the node hosting the daemon for local ``cephadm logs``."""
    host = _daemon_hostname(daemon_name)
    candidates = []
    if nfs_node:
        nodes = nfs_node if isinstance(nfs_node, (list, tuple)) else [nfs_node]
        for node in nodes:
            if getattr(node, "hostname", None) == host:
                return node
        candidates.extend(nodes)
    if client not in candidates:
        candidates.append(client)
    return candidates[0]


def _fetch_cephadm_daemon_log(client, daemon_name, log_path="nfs_log", nfs_node=None):
    """Fetch daemon logs; try ``--fsid`` from client, then local fetch on daemon host."""
    fsid = _cluster_fsid(client)
    log_node = _resolve_nfs_log_node(client, nfs_node, daemon_name)
    attempts = []
    if fsid:
        attempts.append(
            (
                log_node,
                "cephadm logs --fsid {} --name {} > {}".format(
                    fsid, daemon_name, log_path
                ),
            )
        )
    attempts.append(
        (
            log_node,
            "cephadm logs --name {} > {}".format(daemon_name, log_path),
        )
    )
    if log_node is not client:
        attempts.append(
            (
                client,
                "cephadm logs --name {} > {}".format(daemon_name, log_path),
            )
        )
        if fsid:
            attempts.insert(
                1,
                (
                    client,
                    "cephadm logs --fsid {} --name {} > {}".format(
                        fsid, daemon_name, log_path
                    ),
                ),
            )

    last_err = None
    for node, cmd in attempts:
        try:
            node.exec_command(sudo=True, cmd=cmd)
            return node
        except BaseException as ex:
            last_err = ex
            log.debug(
                "cephadm log fetch failed on %s (%s): %s",
                node.hostname,
                cmd.split(">")[0].strip(),
                ex,
            )
    raise OperationFailedError(
        "Failed to fetch cephadm logs for {}: {}".format(daemon_name, last_err)
    )


def nfs_log_parser(client, nfs_node, nfs_name, expect_list=None, expect_quiet=False):
    """
    This method parses the nfs debug log for given list of strings and returns 0 on Success
    and 1 on failure
    Required args:
    client : for ceph cmds
    nfs_node : Node object where nfs_daemon is hosted
    nfs_name : Name of nfs cluster
    expect_list : List of strings to be parsed
    """
    results = {"expect": {}}
    if expect_list:
        daemon_names = _nfs_service_daemon_names(client, nfs_name)
        if not daemon_names:
            msg = "No NFS daemons found for {}".format(nfs_name)
            if expect_quiet:
                log.debug(msg)
            else:
                log.error(msg)
            return 1

        for daemon_name in daemon_names:
            log_node = _fetch_cephadm_daemon_log(client, daemon_name, nfs_node=nfs_node)
            for search_str in expect_list:
                if search_str in results["expect"]:
                    continue
                try:
                    out = log_node.exec_command(
                        sudo=True,
                        cmd='grep -F "{}" nfs_log'.format(search_str),
                    )
                    if out and (out[0] or "").strip():
                        log.info(
                            "Found %s in %s log via %s:\n %s",
                            search_str,
                            daemon_name,
                            log_node.hostname,
                            out,
                        )
                        results["expect"].update({search_str: log_node})
                except BaseException as ex:
                    log.info(ex)

        expect_not_found = []
        for exp_str in expect_list:
            if exp_str not in results["expect"]:
                expect_not_found.append(exp_str)
        if len(expect_not_found):
            msg = (
                "Some of expected strings not found in debug logs for "
                "{} daemons {}: {}".format(nfs_name, daemon_names, expect_not_found)
            )
            if expect_quiet:
                log.debug(msg)
            else:
                log.error(msg)
            return 1
        return 0

    else:
        if type(nfs_node) is not list:
            nfs_node = [nfs_node]
        for node in nfs_node:
            try:
                log.info(
                    "\n\n" + "-" * 30 + "Fetching logs and Ganesha confs" + "-" * 30
                )
                log.info(Ceph(client).orch.ls())
                nfs_containers_deatail = [
                    x
                    for x in node.exec_command(
                        sudo=True, cmd=f"podman ps | grep {nfs_name}"
                    )[0].split("\n")
                    if x and "ceph/keepalived" not in x
                ]
                nfs_containers = [
                    x.split(" ")[0]
                    for x in node.exec_command(
                        sudo=True, cmd=f"podman ps | grep {nfs_name}"
                    )[0].split("\n")
                    if x and "ceph/keepalived" not in x
                ]
                container_logs = [
                    "\n".join(
                        node.exec_command(sudo=True, cmd=f"podman logs {container}")
                    )
                    for container in nfs_containers
                ]

                log.info("\n\nNFS containers logs on {0}\n".format(node.hostname))
                for idx, blob in enumerate(container_logs):
                    cid = nfs_containers[idx] if idx < len(nfs_containers) else "?"
                    log.info(
                        "--- podman logs %s on %s ---\n%s",
                        cid,
                        node.hostname,
                        blob or "(empty)",
                    )

                log.info(Ceph(client).version())
                log.info("\n Ceph Health :\n {0}".format(Ceph(client).status()))

                [fsid] = node.get_dir_list("/var/lib/ceph", sudo=True)
                nfs_conf_path = "/var/lib/ceph/{0}".format(fsid)
                nfs_full_names = [
                    x
                    for x in node.get_dir_list(nfs_conf_path, sudo=True)
                    if nfs_name in x
                ]
                nfs_instances_confs_path = [
                    os.path.join(nfs_conf_path + "/" + x + "/etc/ganesha/ganesha.conf")
                    for x in nfs_full_names
                ]
                for nfs_conf in nfs_instances_confs_path:
                    nfs_conf = node.exec_command(sudo=True, cmd=f"cat {nfs_conf}")[0]
                    log.info(
                        "\n Ganesha Conf for {0}: \n \n {1}".format(nfs_name, nfs_conf)
                    )

                # Dump every export definition (rados EXPORT blocks) for this
                # cluster. The ganesha.conf above is only the daemon stub; the
                # per-export squash/access_type live in these JSON objects.
                try:
                    log.info(
                        "\n\n"
                        + "-" * 30
                        + f"Fetching export info for cluster {nfs_name}"
                        + "-" * 30
                    )
                    all_exports = Ceph(client).nfs.export.ls(nfs_name)
                    if isinstance(all_exports, str):
                        try:
                            all_exports = json.loads(all_exports)
                        except Exception:
                            all_exports = [
                                x.strip() for x in all_exports.splitlines() if x.strip()
                            ]
                    for exp in all_exports or []:
                        exp_info = Ceph(client).nfs.export.get(nfs_name, exp)
                        log.info(
                            "\n Export info for {0}{1}: \n \n {2}".format(
                                nfs_name, exp, exp_info
                            )
                        )
                except Exception as ex:
                    log.info(
                        "Export info collection failed for %s (non-fatal): %s",
                        nfs_name,
                        ex,
                    )

                for container, logs in zip(nfs_containers_deatail, container_logs):
                    log.info("\nLogs for container {0}:\n{1}\n".format(container, logs))
            except Exception:
                log.info(
                    "Since we are collecting logs, ignoring the exception will not fail the test"
                )


def get_ceph_version(client, prefix_cephadm=False):
    """
    Retrieve the Ceph version installed on a cluster using the provided client.

    Args:
        client : An instance of the client used for executing commands.

    Returns:
        str or None: The Ceph version if installed, or None if Ceph is not installed.

    Raises:
        ValueError: If the JSON output does not contain the expected version information.
    """
    if prefix_cephadm:
        cmd = "cephadm shell -- ceph version -f json"
    else:
        cmd = "ceph version -f json"
    out, rc = client.exec_command(
        sudo=True,
        cmd=cmd,
        check_ec=False,
    )
    log.info(out)
    ceph_version = json.loads(out)
    version_string = ceph_version.get("version", None)
    log.info(version_string)
    if not version_string:
        log.error("Ceph is not installed please install ceph")
        return None
    version_pattern = r"ceph version (\S+).*"
    match = re.search(version_pattern, version_string)
    re.search(version_pattern, version_string)
    if not match:
        raise RuntimeError("Failed to get ceph version from cluster")
    ceph_version_installed = match.group(1)
    return ceph_version_installed


def init_cluster_health_check(ceph_cluster, config=None):
    """
    Create RadosOrchestrator and capture start timestamp for crash checks.

    Returns:
        tuple: (rados_obj, start_time) or (None, None) on failure.
    """
    try:
        from ceph.ceph_admin import CephAdmin
        from ceph.rados.core_workflows import RadosOrchestrator
        from ceph.rados.utils import get_cluster_timestamp

        # Only pass keys CephAdmin actually needs; NFS suite config must not
        # be spread into CephAdmin (would poison / shadow attributes).
        cephadm_config = {
            k: config[k] for k in ("build", "rhbuild") if config and k in config
        }
        cephadm = CephAdmin(cluster=ceph_cluster, **cephadm_config)
        rados_obj = RadosOrchestrator(node=cephadm)
        start_time = get_cluster_timestamp(rados_obj.node)
        log.debug(f"Crash-check window started at {start_time}")
        return rados_obj, start_time
    except Exception as e:
        log.warning(f"Failed to initialize cluster health check: {e}")
        return None, None


def log_cluster_health_and_check_crashes(rados_obj, start_time, check_nfs=True):
    """
    Log cluster health and check for crashes since start_time.

    Returns:
        True if a crash was detected, False otherwise.
    """
    from ceph.rados.utils import get_cluster_timestamp

    if not rados_obj or not start_time:
        log.warning("Skipping health/crash check: rados_obj or start_time missing")
        return False

    # Best-effort health dump — must not skip the crash check on failure.
    try:
        rados_obj.log_cluster_health()
    except Exception as e:
        log.error(f"log_cluster_health() failed: {e}")

    try:
        end_time = get_cluster_timestamp(rados_obj.node)
        log.debug(
            f"Crash-check window completed. Start time: {start_time}, "
            f"End time: {end_time}"
        )
        if rados_obj.check_crash_status(
            start_time=start_time,
            end_time=end_time,
            check_nfs=check_nfs,
        ):
            log.error("Crash detected during test window")
            return True
    except Exception as e:
        log.error(f"Crash status check failed: {e}")
    return False
