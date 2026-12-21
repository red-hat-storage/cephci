import re
import time

from smb_operations import (
    check_smb_cluster,
    get_smb_shares,
    remove_smb_share,
    smb_cleanup,
    verify_smb_service,
    win_mount,
)

from cli.exceptions import OperationFailedError
from tests.smb.smb_ph_utils import (
    close_held_file,
    get_smb_connections,
    hold_file_open,
    run_powershell,
)
from utility.log import Log

log = Log(__name__)


def check_smbstatus(smb_node, smb_cluster_id, file_name):
    """Check smbstatus on samba container
    Args:
        smb_node (obj): samba server node obj
        smb_cluster_id (str): smb cluster id, for example smb1
        file_name (str): file held open on the share
    Returns:
        "yes" / "no" from the Persistent column for the file, None if the
        file is not listed on this node
    """
    cmd = (
        "cephadm ls --no-detail | "
        f"jq -r 'map(select(.name | startswith(\"smb.{smb_cluster_id}.\")))[-1].name'"
    )
    daemon = smb_node.exec_command(sudo=True, cmd=cmd)[0].strip()
    if not daemon or daemon == "null":
        raise OperationFailedError(f"No smb daemon for {smb_cluster_id}")

    out = smb_node.exec_command(
        sudo=True, cmd=f"cephadm enter -n {daemon} -- smbstatus -L"
    )[0]
    log.info(out)

    # Row: Pid User DenyMode Access R/W Oplock Persistent SharePath Name Time
    pattern = re.compile(rf"\s(yes|no)\s+/\S+\s+{re.escape(file_name)}\s")
    for line in out.splitlines():
        m = pattern.search(line)
        if m:
            return m.group(1)
    return None


def run(ceph_cluster, **kw):
    """Deploy samba with auth_mode 'user' using imperative style(CLI Commands)
    Args:
        **kw: Key/value pairs of configuration information to be used in the test
    """
    # Get config
    config = kw.get("config")

    # Get installer node
    installer_node = ceph_cluster.get_nodes(role="installer")[0]

    # Get smb nodes
    smb_nodes = ceph_cluster.get_nodes("smb")

    # Get gRPC operations to perform
    ph_operation = config.get("ph_operation")

    # Get smb cluster id
    smb_cluster_id = config.get("smb_cluster_id")

    # Check smb cluster
    check_smb_cluster(installer_node, smb_cluster_id)

    # Check smb service
    verify_smb_service(installer_node, service_name="smb")

    # Get smb shares
    smb_shares = get_smb_shares(installer_node, smb_cluster_id)
    log.info("smb_shares: {}".format(smb_shares))
    print(type(smb_shares))

    ca_share = smb_shares[0]

    file_name = f"ph_check_{int(time.time())}.bin"
    mounted = False

    # Get smb user name
    smb_user_name = config.get("smb_user_name", "user1")

    # Get smb user password
    smb_user_password = config.get("smb_user_password", "passwd")

    # Get window mount point
    mount_point = config.get("mount_point", "Z:")

    # Get windows clients
    windows_clients = config.get("windows_clients")
    # TODO:Windows client Tests to be added when CI runs supports latest windows.
    # windows_clients = setup_windows_clients(windows_clients)
    # windows_client = windows_clients[0]
    # Get cleanup value, True if cleanup has to be done, False by default
    smb_cluster_cleanup = config.get("smb_cluster_cleanup", False)

    try:
        if ph_operation == "test_ca_share":

            win_mount(
                windows_clients,
                mount_point,
                installer_node.ip_address,
                ca_share,
                smb_user_name,
                smb_user_password,
            )
            mounted = True

            conns = get_smb_connections(
                windows_clients,
                installer_node.ip_address,
                ca_share,
            )
            log.info(f"SMB connection: {conns}")
            if not conns:
                raise OperationFailedError(
                    f"{ca_share} is not connected on the windows client"
                )
            if conns[0]["ContinuouslyAvailable"] is not True:
                raise OperationFailedError(
                    f"{ca_share} is not Continuously Available on the client"
                )
            if int(conns[0]["Dialect"].split(".")[0]) < 3:
                raise OperationFailedError(
                    f"Dialect {conns[0]['Dialect']} is below SMB 3.0"
                )

            hold_file_open(windows_clients, mount_point, file_name)
            flags = {
                node.hostname: check_smbstatus(node, smb_cluster_id, file_name)
                for node in smb_nodes
            }
            log.info(f"Persistent flag per node: {flags}")
            if "no" in flags.values():
                raise OperationFailedError(f"File listed with Persistent=no: {flags}")
            if "yes" not in flags.values():
                raise OperationFailedError(
                    f"No persistent handle found for {file_name}: {flags}"
                )

        elif ph_operation == "test_delete_ph_share":
            remove_smb_share(installer_node, [smb_shares[0]], smb_cluster_id)
            ls = get_smb_shares(installer_node, smb_cluster_id)
            if smb_shares[0] in ls:
                raise OperationFailedError("Persistent enabled shares not deleted")

    except Exception as e:
        log.error(f"Failed to perform PH operations {ph_operation} : {e}")
        return 1
    finally:
        if mounted:
            close_held_file(windows_clients, file_name)
            run_powershell(windows_clients, f"net use {mount_point} /delete /y")
        if smb_cluster_cleanup:
            smb_cleanup(installer_node, smb_shares, smb_cluster_id)

    return 0
