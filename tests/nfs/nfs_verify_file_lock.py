from threading import Thread
from time import sleep

from nfs_operations import cleanup_cluster, enable_v3_locking, setup_nfs_cluster

from cli.ceph.ceph import Ceph
from cli.exceptions import ConfigError, OperationFailedError
from cli.utilities.filesys import Mount, Unmount
from utility.log import Log

log = Log(__name__)


def get_file_lock(client):
    """
    Gets the file lock on the file
    Args:
        client (ceph): Ceph client node
    """
    cmd = """python3 -c 'from fcntl import flock, LOCK_EX, LOCK_NB, LOCK_UN;from time import sleep;f = open(
"/mnt/nfs_lock_mount/sample_file", "w");flock(f.fileno(), LOCK_EX | LOCK_NB);sleep(30);flock(f.fileno(), LOCK_UN)'"""
    client.exec_command(cmd=cmd, sudo=True)


def run(ceph_cluster, **kw):
    """Verify file lock operation
    Args:
        **kw: Key/value pairs of configuration information to be used in the test.
    """
    config = kw.get("config")
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    clients = ceph_cluster.get_nodes("client")

    port = config.get("port", "2049")
    version = config.get("nfs_version", "4.2")
    no_clients = int(config.get("clients", "2"))

    # If the setup doesn't have required number of clients, exit.
    if no_clients > len(clients):
        raise ConfigError("The test requires more clients than available")

    clients = clients[:no_clients]  # Select only the required number of clients
    nfs_node = nfs_nodes[0]
    fs_name = "cephfs"
    nfs_name = "cephfs-nfs"
    nfs_export = "/export"
    nfs_mount = "/mnt/nfs"
    fs = "cephfs"
    nfs_server_name = nfs_node.hostname
    installer = ceph_cluster.get_nodes("installer")[0]
    nfs_lock_mount = "/mnt/nfs_lock_mount"
    nfs_lock_export = "/nfs_lock_export"
    try:
        # Setup nfs cluster
        setup_nfs_cluster(
            clients,
            nfs_server_name,
            port,
            version,
            nfs_name,
            nfs_mount,
            fs_name,
            nfs_export,
            fs,
            ceph_cluster=ceph_cluster,
            enable_rdma=config.get("enable_rdma", False),
            rdma_port=config.get("rdma_port"),
        )
    except Exception as e:
        log.error(f"Failed to setup nfs cluster {e}")
        cleanup_cluster(clients, nfs_mount, nfs_name, nfs_export)
        return 1

    # Create export for locking test
    Ceph(clients[0]).nfs.export.create(
        fs_name=fs_name,
        nfs_name=nfs_name,
        nfs_export=nfs_lock_export,
        fs=fs_name,
        squash="none",
    )

    # Mount the export on 2 clients in parallel
    for client in clients[:2]:
        client.create_dirs(dir_path=nfs_lock_mount, sudo=True)
        if Mount(client).nfs(
            mount=nfs_lock_mount,
            version=version,
            port=port,
            server=nfs_server_name,
            export=nfs_lock_export,
        ):
            raise OperationFailedError(f"Failed to mount nfs on {client.hostname}")
    log.info("Mount succeeded on client")

    # Enable v3 locking if required (must be done before creating export and mounting)
    if version == 3:
        enable_v3_locking(installer, nfs_name, nfs_node, nfs_server_name)

    # Create a file on Client 1
    file_path = f"{nfs_lock_mount}/sample_file"
    log.info(f"Creating test file: {file_path}")
    clients[0].exec_command(cmd=f"touch {file_path}", sudo=True)

    # Perform File Lock from client 1
    log.info(f"Client 1 ({clients[0].hostname}) acquiring exclusive file lock...")
    c1 = Thread(target=get_file_lock, args=(clients[0],))
    c1.start()

    log.info("Waiting 5 seconds before Client 2 attempts to acquire lock...")

    # Adding a constant sleep as its required for the thread call to start the lock process
    sleep(5)
    log.info(
        f"Client 2 ({clients[1].hostname}) attempting to acquire lock (should fail)..."
    )
    try:
        get_file_lock(clients[1])
        log.error(
            "Unexpected: Client 2 was able to acquire file lock while Client 1 lock was active"
        )
        cleanup_cluster(clients, nfs_mount, nfs_name, nfs_export)
        return 1
    except Exception:
        log.info(
            f"Expected: Client 2 ({clients[1].hostname}) failed to acquire lock - "
            f"Client 1 ({clients[0].hostname}) is holding exclusive lock"
        )

    c1.join()
    log.info(f"Client 1 ({clients[0].hostname}) released the file lock")

    try:
        get_file_lock(clients[1])
        log.info(
            f"Expected: Client 2 ({clients[1].hostname}) successfully acquired lock "
            f"after Client 1 released it"
        )
    except Exception as e:
        log.error(
            f"Unexpected: Client 2 ({clients[1].hostname}) failed to acquire lock "
            f"after Client 1 released it. Error: {e}"
        )
        cleanup_cluster(clients, nfs_mount, nfs_name, nfs_export)
        return 1

    # Cleaning up the locking mount point
    log.info("Unmounting nfs-ganesha lock mount on client:")
    for client in clients[:2]:
        if Unmount(client).unmount(nfs_lock_mount):
            raise OperationFailedError(f"Failed to unmount nfs on {client.hostname}")
        log.info("Removing nfs-ganesha lock mount dir on client:")
        client.exec_command(sudo=True, cmd=f"rm -rf  {nfs_lock_mount}")
    Ceph(clients[0]).nfs.export.delete(nfs_name, nfs_lock_export)

    cleanup_cluster(clients, nfs_mount, nfs_name, nfs_export, nfs_nodes=nfs_node)
    return 0
