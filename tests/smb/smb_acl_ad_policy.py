"""Validate SMB ACL policy behavior with Active Directory identities."""

import os
import shlex
from uuid import uuid4

from smb_acl_policy import (
    _apply_checked,
    _assert_runtime_policy,
    _auth_file,
    _command_result,
    _smbcacls,
    _smbclient,
    _wait_for_share,
)
from smb_operations import enable_smb_module, generate_smb_spec

from cli.exceptions import ConfigError
from utility.log import Log

log = Log(__name__)

REQUIRED_ENV = (
    "SMB_AD_REALM",
    "SMB_AD_DNS",
    "SMB_AD_JOIN_USER",
    "SMB_AD_JOIN_PASSWORD",
    "SMB_AD_OWNER",
    "SMB_AD_OWNER_PASSWORD",
    "SMB_AD_READER",
    "SMB_AD_READER_PASSWORD",
    "SMB_AD_OUTSIDER",
    "SMB_AD_OUTSIDER_PASSWORD",
)


def _remove_resources(
    installer, cluster_id, share_id, auth_id, volume, group, subvolume, spec_files
):
    commands = (
        f"cephadm shell -- ceph smb share rm {cluster_id} {share_id}",
        f"cephadm shell -- ceph smb cluster rm {cluster_id}",
        f"cephadm shell -- ceph fs subvolume rm {volume} {subvolume} --group_name {group}",
        f"cephadm shell -- ceph fs subvolumegroup rm {volume} {group} --force",
    )
    for command in commands:
        _command_result(installer, command)
    try:
        removal = generate_smb_spec(
            installer,
            "yaml",
            [
                {
                    "resource_type": "ceph.smb.join.auth",
                    "auth_id": auth_id,
                    "intent": "removed",
                }
            ],
        )
        spec_files.append(removal)
        _apply_checked(installer, removal)
    except Exception as exc:
        log.warning("AD join-auth cleanup failed: %s", exc)
    if spec_files:
        installer.exec_command(
            sudo=True,
            cmd="rm -f " + " ".join(shlex.quote(path) for path in spec_files),
            check_ec=False,
        )


def run(ceph_cluster, **kw):
    config = kw.get("config") or {}
    missing = [name for name in REQUIRED_ENV if not os.getenv(name)]
    if missing:
        log.warning(
            "Skipping AD ACL scenario; missing environment variables: %s",
            ", ".join(missing),
        )
        return -1

    policy = config.get("share_acl")
    if policy not in ("default", "disabled"):
        raise ConfigError("AD ACL scenario requires share_acl=default or disabled")

    installer = ceph_cluster.get_nodes(role="installer")[0]
    client = ceph_cluster.get_nodes(role="client")[0]
    smb_nodes = ceph_cluster.get_nodes(role="smb")
    suffix = uuid4().hex[:7]
    volume = config.get("cephfs_volume", "cephfs")
    group = f"adg{suffix}"
    subvolume = f"adv{suffix}"
    cluster_id = f"adc{suffix}"
    share_id = f"ads{suffix}"
    auth_id = f"ada{suffix}"
    spec_files = []
    auth_files = []
    result = 0

    realm = os.environ["SMB_AD_REALM"]
    try:
        enable_smb_module(installer, cluster_id)
        installer.exec_command(
            sudo=True,
            cmd=f"cephadm shell -- ceph fs subvolumegroup create {volume} {group} --mode 0777",
        )
        installer.exec_command(
            sudo=True,
            cmd=(
                f"cephadm shell -- ceph fs subvolume create {volume} {subvolume} "
                f"--group_name {group} --mode 0777"
            ),
        )
        resources = [
            {
                "resource_type": "ceph.smb.cluster",
                "cluster_id": cluster_id,
                "auth_mode": "active-directory",
                "domain_settings": {
                    "realm": realm,
                    "join_sources": [{"source_type": "resource", "ref": auth_id}],
                },
                "custom_dns": [os.environ["SMB_AD_DNS"]],
                "placement": {"label": "smb"},
            },
            {
                "resource_type": "ceph.smb.join.auth",
                "auth_id": auth_id,
                "auth": {
                    "username": os.environ["SMB_AD_JOIN_USER"],
                    "password": os.environ["SMB_AD_JOIN_PASSWORD"],
                },
            },
            {
                "resource_type": "ceph.smb.share",
                "cluster_id": cluster_id,
                "share_id": share_id,
                "acl_support": policy,
                "cephfs": {
                    "volume": volume,
                    "subvolumegroup": group,
                    "subvolume": subvolume,
                    "path": "/",
                },
            },
        ]
        spec_file = generate_smb_spec(installer, "yaml", resources)
        spec_files.append(spec_file)
        _apply_checked(installer, spec_file)

        _, daemon_node, output = _wait_for_share(
            installer, smb_nodes, cluster_id, share_id, timeout=600
        )
        _assert_runtime_policy(output, policy)

        identities = (
            ("SMB_AD_OWNER", "SMB_AD_OWNER_PASSWORD"),
            ("SMB_AD_READER", "SMB_AD_READER_PASSWORD"),
            ("SMB_AD_OUTSIDER", "SMB_AD_OUTSIDER_PASSWORD"),
        )
        for user_key, password_key in identities:
            auth_files.append(
                _auth_file(
                    client,
                    f"{realm}\\{os.environ[user_key]}",
                    os.environ[password_key],
                    suffix,
                )
            )
        owner_auth, reader_auth, outsider_auth = auth_files
        _smbclient(
            client,
            daemon_node.ip_address,
            share_id,
            owner_auth,
            "put /etc/hosts ad-acl-file",
        )
        owner = f"{realm}\\{os.environ['SMB_AD_OWNER']}"
        reader = f"{realm}\\{os.environ['SMB_AD_READER']}"
        acl = f"ACL:{owner}:ALLOWED/0x0/FULL,ACL:{reader}:ALLOWED/0x0/READ"
        _smbcacls(
            client,
            daemon_node.ip_address,
            share_id,
            owner_auth,
            "ad-acl-file",
            f"--set {shlex.quote(acl)}",
        )
        _smbclient(
            client,
            daemon_node.ip_address,
            share_id,
            reader_auth,
            "get ad-acl-file /tmp/ad-reader-file",
        )
        _smbclient(
            client,
            daemon_node.ip_address,
            share_id,
            outsider_auth,
            "get ad-acl-file /tmp/ad-outsider-file",
            True,
        )
    except Exception as exc:
        log.error("AD ACL scenario failed: %s", exc)
        result = 1
    finally:
        if auth_files:
            client.exec_command(
                sudo=True,
                cmd="rm -f " + " ".join(shlex.quote(path) for path in auth_files),
                check_ec=False,
            )
        _remove_resources(
            installer,
            cluster_id,
            share_id,
            auth_id,
            volume,
            group,
            subvolume,
            spec_files,
        )
    return result
