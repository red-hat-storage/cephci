from smb_operations import (
    deploy_smb_service_declarative,
    smbclient_check_shares,
)

from cli.exceptions import ConfigError, OperationFailedError
from utility.log import Log

log = Log(__name__)


def check_persistent_handles_conf(smb_node, smb_cluster_id, conf):
    """Check if persistent handles is enabled for samba service.
    Args:
        smb_node (obj): samba installer server node obj
        smb_cluster_id (str): smb cluster id
        conf (dict): samba configuration
    """
    # Check samba configuration

    cmd = f"cephadm ls --no-detail | jq -r 'map(select(.name | startswith(\"smb.{smb_cluster_id}\")))[-1].name'"
    out = smb_node.exec_command(sudo=True, cmd=cmd, pretty_print=True)[0].strip()
    parameter = list(conf.keys())[0]
    cmd = f"cephadm enter -n {out} -- testparm -s --parameter-name='{parameter}'"
    out = smb_node.exec_command(sudo=True, cmd=cmd)[0]
    value = out.strip().splitlines()[-1].strip()
    if str(conf[parameter]).lower() in value.lower():
        log.info(
            f"SMB service is created successfully with persistent handle enabled: {value}"
        )
    else:
        raise OperationFailedError(
            f"SMB service does not have persistent handles enabled. {value}"
        )


def run(ceph_cluster, **kw):
    """Deploy samba with auth_mode 'user' using imperative style(CLI Commands)
    Args:
        **kw: Key/value pairs of configuration information to be used in the test
    """
    # Get config
    config = kw.get("config")

    # Check mandatory parameter file_type
    if not config.get("file_type"):
        raise ConfigError("Mandatory config 'file_type' not provided")

    # Get spec file type
    file_type = config.get("file_type")

    # Check mandatory parameter spec
    if not config.get("spec"):
        raise ConfigError("Mandatory config 'spec' not provided")

    # Get smb spec file mount path
    file_mount = config.get("file_mount", "/tmp")

    # Get smb subvolume mode
    smb_subvolume_mode = config.get("smb_subvolume_mode", "0777")

    # Check smb conf
    smb_conf = config.get("smb_conf", "persistent handles")[0]

    # Get smb spec
    smb_spec = config.get("spec")
    log.info("smb_spec_log: {} ".format(smb_spec))

    # Get smb service value from spec file
    smb_shares = []
    smb_subvols = []
    for spec in smb_spec:
        if spec["resource_type"] == "ceph.smb.cluster":
            smb_cluster_id = spec["cluster_id"]
            auth_mode = spec["auth_mode"]
            if "domain_settings" in spec:
                domain_realm = spec["domain_settings"]["realm"]
            else:
                domain_realm = None
        elif spec["resource_type"] == "ceph.smb.usersgroups":
            smb_user_name = spec["values"]["users"][0]["name"]
            smb_user_password = spec["values"]["users"][0]["password"]
        elif spec["resource_type"] == "ceph.smb.join.auth":
            smb_user_name = spec["auth"]["username"]
            smb_user_password = spec["auth"]["password"]
        elif spec["resource_type"] == "ceph.smb.share":
            cephfs_vol = spec["cephfs"]["volume"]
            smb_subvol_group = spec["cephfs"]["subvolumegroup"]
            smb_subvols.append(spec["cephfs"]["subvolume"])
            smb_shares.append(spec["share_id"])

    # Get installer node
    installer_node = ceph_cluster.get_nodes(role="installer")[0]

    # Get smb nodes
    smb_nodes = ceph_cluster.get_nodes("smb")

    # Get client node
    client = ceph_cluster.get_nodes(role="client")[0]

    try:
        # deploy smb services
        deploy_smb_service_declarative(
            installer_node,
            cephfs_vol,
            smb_subvol_group,
            smb_subvols,
            smb_cluster_id,
            smb_subvolume_mode,
            file_type,
            smb_spec,
            file_mount,
        )

        # Check smb share using smbclient
        smbclient_check_shares(
            smb_nodes,
            client,
            smb_shares,
            smb_user_name,
            smb_user_password,
            auth_mode,
            domain_realm,
        )

        # Check grpc remotectl service on server node
        check_persistent_handles_conf(installer_node, smb_cluster_id, smb_conf)

    except Exception as e:
        log.error(f"Failed to deploy samba with persistent handles. {auth_mode} : {e}")
        return 1
    return 0
