import base64
import datetime
import getpass
import json
import os
import random
import re
import subprocess
import time
import traceback
from copy import deepcopy
from ipaddress import ip_address
from string import ascii_uppercase, digits
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

import requests
import yaml
from cryptography import x509
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.x509.oid import NameOID
from jinja2 import Environment, FileSystemLoader, select_autoescape
from jinja_markdown import MarkdownExtension
from packaging.version import InvalidVersion, Version

from cli.exceptions import ConfigError
from utility.log import Log

log = Log(__name__)

# variables
mounting_dir = "/mnt/cephfs/"
clients = []
md5sum_list1 = []
md5sum_list2 = []
fuse_clients = []
kernel_clients = []

mon_node = ""
mon_node_ip = ""
mds_nodes = []

md5sum_file_lock = []
active_mdss = []
RC = []
failure = {}
output = []

magna_server = "http://magna002.ceph.redhat.com"
magna_url = f"{magna_server}/cephci-jenkins/"
magna_rhcs_artifacts = f"{magna_server}/cephci-jenkins/latest-rhceph-container-info/"
KAFKA_HOME = "/usr/local/kafka"
GKLM_HOME = "/usr/local/gklm"
GKLM_CONFIGS_DIR = "/home/cephuser/configs/rgw/gklm"
MANIFEST_URL = (
    "https://raw.githubusercontent.com/ibmstorage/qe-ceph-manifest/refs/heads/main/"
)


class TestSetupFailure(Exception):
    pass


class GKLMSetupError(Exception):
    pass


def get_rhbuild_major_version(rhbuild) -> int:
    """Return RHCS major version as int from an rhbuild string.

    Examples:
        ``"10.0-rhel-10"`` -> ``10``
        ``"5.3"`` -> ``5``
        ``"4"`` -> ``4``

    Avoid string compares like ``rhbuild.split(".")[0] >= "5"`` (``"10" >= "5"``
    is False) and ``int(rhbuild[0])`` (``"10.x"`` becomes ``1``).

    Empty or malformed values return ``0`` so version gates fail closed, and a
    warning is logged so silent skips are visible.
    """
    if not rhbuild:
        log.warning(
            "Unable to parse rhbuild major version from %r; defaulting to 0",
            rhbuild,
        )
        return 0
    match = re.search(r"^\d+", str(rhbuild).strip())
    if not match:
        log.warning(
            "Unable to parse rhbuild major version from %r; defaulting to 0",
            rhbuild,
        )
        return 0
    return int(match.group(0))


def ibm_ceph_rpm_version_pin(ceph_version: str, os_major: str) -> str:
    """Build yum NEVRA suffix for IBM Storage Ceph RPMs (cephadm, ceph-common, …).

    IBM Storage Ceph RPMs use epoch ``2`` and the ``.elNcp`` dist tag across
    Tentacle and Umbrella builds, e.g. ``2:20.2.2-351.el10cp`` and
    ``2:21.1.1-9.el10cp``. Community / upstream packages may omit epoch and
    ``cp``; those paths use a different pin (``VR*``) and do not call this
    helper.

    Args:
        ceph_version: Version-release without dist tag (e.g. ``21.1.1-9``).
        os_major: RHEL major from platform (e.g. ``10`` from ``rhel-10``).

    Returns:
        String suitable for ``yum install <pkg>-<pin>``.
    """
    ver = (ceph_version or "").strip()
    major = (os_major or "").strip()
    return f"2:{ver}.el{major}cp"


def config_dict_to_string(data: Dict) -> str:
    """
    Convert the provided data to a string of optional arguments.

    Args:
        data (Dict):   Key/value pairs that are CLI optional arguments

    Return:
        string instead of the a data dict (Str)
    """
    rtn = ""
    for key, value in data.items():
        if isinstance(value, bool) and value is False:
            continue

        rtn += f" -{key}" if len(key) == 1 else f" --{key}"

        if not isinstance(value, bool):
            rtn += f" {value}"

    return rtn


# function for getting the clients
def get_client_info(ceph_nodes, clients):
    log.info("Getting Clients")

    for node in ceph_nodes:
        if node.role == "client":
            clients.append(node)

    # Identifying MON node
    for node in ceph_nodes:
        if node.role == "mon":
            mon_node = node
            out, err = mon_node.exec_command(cmd="sudo hostname -I")
            mon_node_ip = out.rstrip("\n")
            break

    for node in ceph_nodes:
        if node.role == "mds":
            mds_nodes.append(node)

    for node in clients:
        node.exec_command(cmd="sudo yum install -y attr")

    fuse_clients = clients[0:2]  # separating clients for fuse and kernel
    kernel_clients = clients[2:4]

    return (
        fuse_clients,
        kernel_clients,
        mon_node,
        mounting_dir,
        mds_nodes,
        md5sum_file_lock,
        mon_node_ip,
    )


# function for providing authorization to the clients from MON node
def auth_list(clients, mon_node):
    for node in clients:
        log.info("Giving required permissions for clients from MON node:")
        mon_node.exec_command(
            cmd="sudo ceph auth get-or-create client.%s mon 'allow *' mds 'allow *, allow rw path=/' "
            "osd 'allow rw pool=cephfs_data' -o /etc/ceph/ceph.client.%s.keyring"
            % (node.hostname, node.hostname)
        )
        keyring, err = mon_node.exec_command(
            sudo=True, cmd="cat /etc/ceph/ceph.client.%s.keyring" % (node.hostname)
        )
        key_file = node.remote_file(
            sudo=True,
            file_name="/etc/ceph/ceph.client.%s.keyring" % (node.hostname),
            file_mode="w",
        )
        key_file.write(keyring)

        key_file.flush()

        node.exec_command(
            cmd="sudo chmod 644 /etc/ceph/ceph.client.%s.keyring" % (node.hostname)
        )

        # creating mounting directory
        node.exec_command(cmd="sudo mkdir %s" % (mounting_dir))


# Mounting single FS with ceph-fuse
def fuse_mount(fuse_clients, mounting_dir):
    try:
        for client in fuse_clients:
            log.info("Creating mounting dir:")
            log.info("Mounting fs with ceph-fuse on client %s:" % (client.hostname))
            client.exec_command(
                cmd="sudo ceph-fuse -n client.%s %s" % (client.hostname, mounting_dir)
            )
            out, err = client.exec_command(cmd="mount")
            mount_output = out.split()

            log.info("Checking if fuse mount is is passed of failed:")
            if "fuse" in mount_output:
                log.info("ceph-fuse mounting passed")
            else:
                log.error("ceph-fuse mounting failed")

        return md5sum_list1
    except Exception as e:
        log.error(e)


def test_user_stats_consistency(primary_rgw_node, secondary_rgw_node):
    """
    verify and monitor sync consistency via user stats across sites.
    """
    log.info("Test number of users are consistent across sites")
    total_users_on_primary = json.loads(
        primary_rgw_node.exec_command(cmd="sudo radosgw-admin user list | wc -l")[0]
    )
    total_users_on_secondary = json.loads(
        secondary_rgw_node.exec_command(cmd="sudo radosgw-admin user list | wc -l")[0]
    )
    user_list_primary = json.loads(
        primary_rgw_node.exec_command(cmd="sudo radosgw-admin user list")[0]
    )
    if total_users_on_primary == total_users_on_secondary:
        total_user = total_users_on_secondary - 2
        for user in range(0, total_user):
            user_name = user_list_primary[user]
            (
                tenancy,
                uid,
                tenant,
                pri_size,
                sec_size,
                pri_objects,
                sec_objects,
            ) = test_tenancy(primary_rgw_node, secondary_rgw_node, user_name)
            if pri_size == sec_size and pri_objects == sec_objects:
                log.info(f"user stats are consistent across sites for {user_name}")
            else:
                log.info(
                    "user stats inconsistent, perform sync-stats on both sites and retest for consistency"
                )
                cmd = f"sudo radosgw-admin user stats --sync-stats --uid {uid}"
                if tenancy:
                    cmd = f"{cmd} --tenant {tenant}"
                primary_rgw_node.exec_command(cmd=cmd)
                secondary_rgw_node.exec_command(cmd=cmd)

                (
                    tenancy,
                    uid,
                    tenant,
                    pri_size,
                    sec_size,
                    pri_objects,
                    sec_objects,
                ) = test_tenancy(primary_rgw_node, secondary_rgw_node, user_name)

                if pri_size == sec_size and pri_objects == sec_objects:
                    log.info(
                        "user stats for {user_name} are consistent after sync-stats."
                    )

                else:
                    raise Exception(
                        "User {user_name} not synced across sites even after sync-stats, test failure."
                    )
    else:
        raise Exception("Users not synced across sites, test failure.")


def test_tenancy(primary_rgw_node, secondary_rgw_node, user_name):
    at_index = user_name.find("$")
    if at_index != -1:
        log.info("It is a tenanted user, find uid and tenant.")
        tenancy = "true"
        len_str = len(user_name)
        tenant = user_name[0:at_index]
        uid = user_name[at_index + 1 : len_str]
        cmd = f"sudo radosgw-admin user stats --uid {uid}"
        user_stat_pri_doc = json.loads(
            primary_rgw_node.exec_command(cmd=f"{cmd} --tenant {tenant}")[0]
        )
        user_stat_sec_doc = json.loads(
            secondary_rgw_node.exec_command(cmd=f"{cmd} --tenant {tenant}")[0]
        )

    else:
        log.info("It is a non-tenanted user.")
        tenancy = "false"
        uid = user_name
        tenant = "default"
        cmd = f"sudo radosgw-admin user stats --uid {uid}"

        user_stat_pri_doc = json.loads(primary_rgw_node.exec_command(cmd=f"{cmd}")[0])
        user_stat_sec_doc = json.loads(secondary_rgw_node.exec_command(cmd=f"{cmd}")[0])

    primary_size = user_stat_pri_doc["stats"]["size"]
    secondary_size = user_stat_sec_doc["stats"]["size"]
    primary_objects = user_stat_pri_doc["stats"]["num_objects"]
    secondary_objects = user_stat_sec_doc["stats"]["num_objects"]

    return (
        tenancy,
        uid,
        tenant,
        primary_size,
        secondary_size,
        primary_objects,
        secondary_objects,
    )


def test_sync_via_bucket_stats(
    primary_rgw_node, secondary_rgw_node, tertiary_rgw_node=None
):
    """
    verify and monitor sync consistency via bucket stats across sites.

    Supports 2-way (primary/secondary) and 3-way (primary/secondary/tertiary)
    multisite deployments.
    """
    bucket_stat_pri_doc = json.loads(
        primary_rgw_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
    )
    bucket_stat_sec_doc = json.loads(
        secondary_rgw_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
    )
    total_buckets_pri = json.loads(
        primary_rgw_node.exec_command(cmd="sudo radosgw-admin bucket list | wc -l")[0]
    )
    total_buckets_sec = json.loads(
        secondary_rgw_node.exec_command(cmd="sudo radosgw-admin bucket list | wc -l")[0]
    )
    bucket_stat_ter_doc = None
    total_buckets_ter = None
    if tertiary_rgw_node:
        bucket_stat_ter_doc = json.loads(
            tertiary_rgw_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
        )
        total_buckets_ter = json.loads(
            tertiary_rgw_node.exec_command(
                cmd="sudo radosgw-admin bucket list | wc -l"
            )[0]
        )

    buckets_synced = total_buckets_pri == total_buckets_sec
    if tertiary_rgw_node:
        buckets_synced = buckets_synced and total_buckets_pri == total_buckets_ter

    if buckets_synced:
        sites = "all sites" if tertiary_rgw_node else "both sites"
        log.info(f"Number of buckets same on {sites}, test data consistency now")
        for bucket in range(0, total_buckets_pri - 2):
            primary_objects = (
                bucket_stat_pri_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("num_objects", 0)
            )
            secondary_objects = (
                bucket_stat_sec_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("num_objects", 0)
            )
            primary_size_actual = (
                bucket_stat_pri_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("size_actual", 0)
            )
            secondary_size_actual = (
                bucket_stat_sec_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("size_actual", 0)
            )
            bucket_name = bucket_stat_sec_doc[bucket]["bucket"]
            consistent = (
                primary_objects == secondary_objects
                and primary_size_actual == secondary_size_actual
            )
            if tertiary_rgw_node:
                tertiary_bucket = next(
                    (b for b in bucket_stat_ter_doc if b.get("bucket") == bucket_name),
                    None,
                )
                if tertiary_bucket is None:
                    raise Exception(
                        f"bucket {bucket_name} not found on tertiary site, test failure."
                    )
                tertiary_objects = (
                    tertiary_bucket["usage"].get("rgw.main", {}).get("num_objects", 0)
                )
                tertiary_size_actual = (
                    tertiary_bucket["usage"].get("rgw.main", {}).get("size_actual", 0)
                )
                consistent = (
                    consistent
                    and primary_objects == tertiary_objects
                    and primary_size_actual == tertiary_size_actual
                )
            if consistent:
                log.info(f"bucket stats for bucket {bucket_name} is consistent")

            else:
                raise Exception(
                    f"bucket stats for bucket {bucket_name} is inconsistent, test failure."
                )
    else:
        raise Exception("Buckets not synced across sites, test failure.")


def test_bucket_stats_with_archive(
    primary_client_node, secondary_client_node, archive_client_node
):
    """
    verify and monitor sync consistency via bucket stats across sites.
    """
    bucket_stat_pri_doc = json.loads(
        primary_client_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
    )
    bucket_stat_sec_doc = json.loads(
        secondary_client_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
    )
    total_buckets_pri = json.loads(
        primary_client_node.exec_command(cmd="sudo radosgw-admin bucket list | wc -l")[
            0
        ]
    )
    total_buckets_sec = json.loads(
        secondary_client_node.exec_command(
            cmd="sudo radosgw-admin bucket list | wc -l"
        )[0]
    )
    total_buckets_arc = json.loads(
        archive_client_node.exec_command(cmd="sudo radosgw-admin bucket list | wc -l")[
            0
        ]
    )
    log.info(
        f"number of buckets at primary and secondary are {total_buckets_pri} and {total_buckets_sec}"
    )
    deleted_buckets_arc = json.loads(
        archive_client_node.exec_command(
            cmd="sudo radosgw-admin bucket list | grep deleted | wc -l"
        )[0]
    )
    actual_bucket_arc = total_buckets_arc - deleted_buckets_arc
    log.info(
        f"number of buckets at archive site is {total_buckets_arc} - {deleted_buckets_arc} = {actual_bucket_arc}"
    )

    if total_buckets_pri == total_buckets_sec == actual_bucket_arc:
        log.info("Number of buckets same on all sites, test data consistency now")
        for bucket in range(0, total_buckets_pri - 2):
            primary_objects = (
                bucket_stat_pri_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("num_objects", 0)
            )
            secondary_objects = (
                bucket_stat_sec_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("num_objects", 0)
            )
            bucket_stat_arc_doc = json.loads(
                archive_client_node.exec_command(
                    cmd=f"sudo radosgw-admin bucket stats --bucket {bucket_stat_sec_doc[bucket]['bucket']}"
                )[0]
            )
            archive_objects = (
                bucket_stat_arc_doc["usage"].get("rgw.main", {}).get("num_objects", 0)
            )
            primary_size_actual = (
                bucket_stat_pri_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("size_actual", 0)
            )
            secondary_size_actual = (
                bucket_stat_sec_doc[bucket]["usage"]
                .get("rgw.main", {})
                .get("size_actual", 0)
            )
            archive_size_actual = (
                bucket_stat_arc_doc["usage"].get("rgw.main", {}).get("size_actual", 0)
            )
            bucket_name = bucket_stat_sec_doc[bucket]["bucket"]
            if (
                primary_objects == secondary_objects == archive_objects
                and primary_size_actual == secondary_size_actual == archive_size_actual
            ):
                log.info(f"bucket stats for bucket {bucket_name} is consistent")

            else:
                raise Exception(
                    f"bucket stats for bucket {bucket_name} is inconsistent, test failure."
                )
    else:
        raise Exception("Buckets not synced across sites, test failure.")


def retain_bucket_pol_at_archive(
    primary_client_node, secondary_client_node, archive_client_node
):
    """
    Bucket policy shoud not disappear in archive zone when an object is inserted in master zone bucket.
    """
    bucket_stat_pri_doc = json.loads(
        primary_client_node.exec_command(cmd="sudo radosgw-admin bucket stats")[0]
    )
    total_buckets = json.loads(
        primary_client_node.exec_command(cmd="sudo radosgw-admin bucket list | wc -l")[
            0
        ]
    )
    bucket_name_list = json.loads(
        primary_client_node.exec_command(cmd="sudo radosgw-admin bucket list")[0]
    )
    for bucket in range(0, total_buckets - 2):
        bucket_id = bucket_stat_pri_doc[bucket]["id"]
        bucket_name = bucket_name_list[bucket]
        log.info(f"Test attrs are same for bucket {bucket_name} on all sites")
        json_doc_arc = json.loads(
            archive_client_node.exec_command(
                cmd=f"radosgw-admin metadata get bucket.instance:{bucket_name}:{bucket_id}"
            )[0]
        )
        json_doc_pri = json.loads(
            primary_client_node.exec_command(
                cmd=f"radosgw-admin metadata get bucket.instance:{bucket_name}:{bucket_id}"
            )[0]
        )
        attrs_arc = json_doc_arc["data"]["attrs"][0]
        attrs_pri = json_doc_pri["data"]["attrs"][0]
        if attrs_arc == attrs_pri:
            log.info(
                f"Bucket policy retained at archive archive site after writing objects to the bucket {bucket_name}"
            )
        else:
            raise Exception(
                "Bucket policy not retained after put objects, test failure."
            )


def verify_sync_status(verify_io_on_site_node, retry=25, delay=60):
    """
    verify RGW multisite sync status
    """
    ceph_version = verify_io_on_site_node.exec_command(cmd="sudo ceph version")
    ceph_version = ceph_version[0].split()[4]
    out = verify_io_on_site_node.exec_command(cmd="ceph orch ls | grep rgw")
    rgw_name = out[0].split()[0]
    if ceph_version == "pacific":
        out = verify_io_on_site_node.exec_command(cmd="ceph orch ps | grep rgw")
        rgw_process_name = out[0].split()[0]
        out = verify_io_on_site_node.exec_command(
            cmd=f"ceph config set client.{rgw_process_name} rgw_sync_lease_period 120"
        )
        verify_io_on_site_node.exec_command(cmd=f"ceph orch restart {rgw_name}")
        time.sleep(20)

    for retry_count in range(3):
        check_sync_status, err = verify_io_on_site_node.exec_command(
            cmd="sudo radosgw-admin sync status"
        )
        log.info(check_sync_status)
        if (
            "failed to fetch master sync status" in check_sync_status
            or "failed to retrieve sync info" in check_sync_status
            or "Input/output error" in check_sync_status
        ):
            verify_io_on_site_node.exec_command(cmd=f"ceph orch restart {rgw_name}")
            time.sleep(120)
        else:
            break
    else:
        raise Exception("input/output failure in sync status")

    check_sync_status, err = verify_io_on_site_node.exec_command(
        cmd="sudo radosgw-admin sync status"
    )

    # check for 'failed' or 'ERROR' in sync status.
    if "failed|ERROR" in check_sync_status:
        log.info("checking for any sync error")
        sync_error_list, err = verify_io_on_site_node.exec_command(
            cmd="sudo radosgw-admin sync error list"
        )
        log.error(err)
        raise Exception(sync_error_list)
    else:
        log.info("No errors or failures in sync status")

    log.info(
        f"check if sync is in progress, if sync is in progress retry {retry} times with {delay}secs of sleep"
    )
    if "behind" in check_sync_status or "recovering" in check_sync_status:
        log.info("sync is in progress")
        log.info(f"sleep of {delay}secs for sync to complete")
        for retry_count in range(retry):
            time.sleep(delay)
            check_sync_status, err = verify_io_on_site_node.exec_command(
                cmd="sudo radosgw-admin sync status"
            )
            if "behind" in check_sync_status or "recovering" in check_sync_status:
                log.info(f"sync is still in progress. sleep for {delay}secs and retry")
            else:
                log.info("sync completed")
                break

        if (retry_count > retry) and (
            "behind" in check_sync_status or "recovering" in check_sync_status
        ):
            raise Exception(
                f"sync is still in progress. with {retry} retries and sleep of {delay}secs between each retry"
            )

    log.info(check_sync_status)
    # check metadata sync status
    if "metadata is behind" in check_sync_status:
        raise Exception("metadata sync is either in progress or stuck")

    # check status for complete sync
    if "data is caught up with source" in check_sync_status:
        log.info("sync status complete")
    elif (
        "archive" in check_sync_status and "not syncing from zone" in check_sync_status
    ):
        log.info("data from archive zone does not sync to source zone as per design")
    else:
        raise Exception("sync is either in progress or stuck")

    # check for large omap in cluster status
    check_ceph_status(verify_io_on_site_node)


def check_ceph_status(site):
    """
    get the ceph cluster status and health
    """
    log.info("get ceph status")
    ceph_status = site.exec_command(cmd="sudo ceph status")
    log.info(ceph_status)
    if "HEALTH_ERR" in ceph_status or "large omap objects" in ceph_status:
        raise Exception(
            "ceph status is either in HEALTH_ERR or we have large omap objects."
        )


def _wait_for_osd_and_rgw_ready(node, timeout=600, interval=10):
    """Wait until OSDs and RGW restarted by set_config_param are serving again.

    ``ceph orch restart osd.all-available-devices`` leaves OSDs down on 9.1.
    The next multisite user-create then hits ``(2200) Unknown error 2200``
    (failed to fetch master sync status) while those OSDs and PGs are still out.
    """
    end = time.time() + timeout
    last_msg = ""
    attempts = 0
    while time.time() < end:
        attempts += 1
        try:
            osd_out, _ = node.exec_command(cmd="ceph osd stat --format json")
            stats = json.loads(osd_out)
            up = int(stats.get("num_up_osds", 0))
            total = int(stats.get("num_osds", 0))
            rgw_out, _ = node.exec_command(
                cmd="ceph orch ps --daemon_type rgw --format json"
            )
            rgws = json.loads(rgw_out) if str(rgw_out).strip() else []
            rgw_ready = bool(rgws) and all(
                d.get("status_desc") == "running" for d in rgws
            )
            osd_ps_out, _ = node.exec_command(
                cmd="ceph orch ps --daemon_type osd --format json"
            )
            osds = json.loads(osd_ps_out) if str(osd_ps_out).strip() else []
            osd_ready = bool(osds) and all(
                d.get("status_desc") == "running" for d in osds
            )
            status_out, _ = node.exec_command(cmd="ceph status")
            status = status_out or ""
            pgs_down = any(
                token in status
                for token in ("osds down", "osd down", "peering", "inactive")
            )
            last_msg = (
                f"OSDs {up}/{total} up; orch osd running={osd_ready}; "
                f"RGW running={rgw_ready}; pgs unavailable={pgs_down}"
            )
            log.info(last_msg)
            if total > 0 and up == total and osd_ready and rgw_ready and not pgs_down:
                if attempts > 1:
                    time.sleep(15)
                log.info("OSDs and RGW recovered after config restart")
                return
        except Exception as exc:
            last_msg = str(exc)
            log.warning("Waiting for OSD/RGW readiness: %s", exc)
        time.sleep(interval)
    raise Exception(
        f"OSDs/RGW did not recover within {timeout}s after set_config_param: {last_msg}"
    )


def set_config_param(node):
    """
    To set configuration parameters across sites
    :param node: exec_node from site
    """
    # select the rgw daemon name to set the configuration parameter/s
    rgw_process = node.exec_command(cmd="ceph orch ps | grep rgw")
    rgw_process_name = rgw_process[0].split()[0]

    # add the configuration/s to be set on service
    configs = ["rgw_max_objs_per_shard 5", "rgw_lc_debug_interval 30"]
    ceph_version = node.exec_command(cmd="sudo ceph version")
    ceph_version_num = ceph_version[0].split()[2].split(".")[0]
    if int(ceph_version_num) >= int(19):
        if "el9cp" in ceph_version[0].split()[2].split("-")[1]:
            configs += ["rgw_restore_debug_interval 30"]
    for config_cmd in configs:
        node.exec_command(cmd=f"ceph config set client.{rgw_process_name} {config_cmd}")

    # restart rgw service for changes to take effect
    rgw_service = node.exec_command(cmd="ceph orch ls | grep rgw")
    rgw_service_name = rgw_service[0].split()[0]
    node.exec_command(cmd=f"ceph orch restart {rgw_service_name}")

    # select osd service name to set configuration parameter/s
    osd_process = node.exec_command(cmd="ceph orch ls | grep osd")
    osd_process_name = osd_process[0].split()[0]

    # add the configuration/s to be set on service
    configs = ["osd_deep_scrub_large_omap_object_key_threshold 200"]
    for config_cmd in configs:
        node.exec_command(cmd=f"ceph config set osd {config_cmd}")
    # restart osd service
    node.exec_command(cmd=f"ceph orch restart {osd_process_name}")
    node.exec_command(cmd="ceph config dump")
    _wait_for_osd_and_rgw_ready(node)


def kernel_mount(mounting_dir, mon_node_ip, kernel_clients):
    try:
        from utility.odf_defaults import (
            format_mons_for_kernel_mount,
            is_msgr1_disabled,
            kernel_ms_mode_opt,
        )

        for client in kernel_clients:
            out, err = client.exec_command(
                cmd="sudo ceph auth get-key client.%s" % (client.hostname)
            )
            secret_key = out.rstrip("\n")
            mon_node_ip = mon_node_ip.replace(" ", "")
            use_msgr2 = is_msgr1_disabled(client)
            mons = format_mons_for_kernel_mount(mon_node_ip, use_msgr2)
            ms_opt = kernel_ms_mode_opt(use_msgr2)
            client.exec_command(
                cmd="sudo mount -t ceph %s:/ %s -o name=%s,secret=%s%s"
                % (mons, mounting_dir, client.hostname, secret_key, ms_opt)
            )
            out, err = client.exec_command(cmd="mount")
            mount_output = out.split()

            log.info("Checking if kernel mount is is passed of failed:")
            # Device may be bare IP:port or IP:3300 after msgr2 adjust
            if any(mounting_dir.rstrip("/") == m for m in mount_output) or any(
                mons in m for m in mount_output
            ):
                log.info("kernel mount passed")
            else:
                log.error("kernel mount failed")

        return md5sum_list2
    except Exception as e:
        log.error(e)


def fuse_client_io(client, mounting_dir):
    try:
        rand_count = random.randint(1, 5)
        rand_bs = random.randint(100, 300)
        log.info("Performing IOs on fuse-clients")
        client.exec_command(
            cmd="sudo dd if=/dev/zero of=%snewfile_%s bs=%dM count=%d"
            % (mounting_dir, client.hostname, rand_bs, rand_count),
            long_running=True,
        )
    except Exception as e:
        log.error(e)


def kernel_client_io(client, mounting_dir):
    try:
        rand_count = random.randint(1, 6)
        rand_bs = random.randint(100, 500)
        log.info("Performing IOs on kernel-clients")
        client.exec_command(
            cmd="sudo dd if=/dev/zero of=%snewfile_%s bs=%dM count=%d"
            % (mounting_dir, client.hostname, rand_bs, rand_count),
            long_running=True,
        )
    except Exception as e:
        log.error(e)


def fuse_client_md5(fuse_clients, md5sum_list1):
    try:
        log.info("Calculating MD5 sums of files in fuse-clients:")
        for client in fuse_clients:
            md5sum_list1.append(
                client.exec_command(
                    cmd="sudo md5sum %s* | awk '{print $1}' " % (mounting_dir),
                    long_running=True,
                )
            )

    except Exception as e:
        log.error(e)


def kernel_client_md5(kernel_clients, md5sum_list2):
    try:
        log.info("Calculating MD5 sums of files in kernel-clients:")
        for client in kernel_clients:
            md5sum_list2.append(
                client.exec_command(
                    cmd="sudo md5sum %s* | awk '{print $1}' " % (mounting_dir),
                    long_running=True,
                )
            )
    except Exception as e:
        log.error(e)


# checking file locking mechanism
def file_locking(client):
    try:
        to_lock_file = """
import fcntl
import subprocess
import time
try:
    f = open('/mnt/cephfs/to_test_file_lock', 'w+')
    fcntl.lockf(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
    print "locking file:--------------------------------"
    subprocess.check_output(["sudo","dd","if=/dev/zero","of=/mnt/cephfs/to_test_file_lock","bs=1M","count=2"])
except IOError as e:
    print e
finally:
    print "Unlocking file:------------------------------"
    fcntl.lockf(f,fcntl.LOCK_UN)
            """
        to_lock_code = client.remote_file(
            sudo=True, file_name="/home/cephuser/file_lock.py", file_mode="w"
        )
        to_lock_code.write(to_lock_file)
        to_lock_code.flush()
        output, err = client.exec_command(cmd="sudo python /home/cephuser/file_lock.py")
        output = output.split()
        if "Errno 11" in output:
            log.info("File locking achieved, data is not corrupted")
        elif "locking" in output:
            log.info("File locking achieved, data is not corrupted")
        else:
            log.error("Data is corrupted")

        out, err = client.exec_command(
            cmd="sudo md5sum %sto_test_file_lock | awk '{print $1}'" % (mounting_dir)
        )

        md5sum_file_lock.append(out)

    except Exception as e:
        log.error(e)


def activate_multiple_mdss(mds_nodes):
    try:
        log.info("Activating Multiple MDSs")
        for node in mds_nodes:
            out1, err = node.exec_command(
                cmd="sudo ceph fs set cephfs allow_multimds true --yes-i-really-mean-it"
            )
            out2, err = node.exec_command(cmd="sudo ceph fs set cephfs max_mds 2")
            break

    except Exception as e:
        log.error(e)


def mkdir_pinning(clients, range1, range2, dir_name, pin_val):
    try:
        log.info("Creating Directories and Pinning to MDS %s" % (pin_val))
        for client in clients:
            for num in range(range1, range2):
                out, err = client.exec_command(
                    cmd="sudo mkdir %s%s_%d" % (mounting_dir, dir_name, num)
                )
                if pin_val != "":
                    client.exec_command(
                        cmd="sudo setfattr -n ceph.dir.pin -v %s %s%s_%d"
                        % (pin_val, mounting_dir, dir_name, num)
                    )
                else:
                    print("Pin val not given")
                print(out)
                print(time.time())
            break
    except Exception as e:
        log.error(e)


def allow_dir_fragmentation(mds_nodes):
    try:
        log.info("Allowing directorty fragmenation for splitting")
        for node in mds_nodes:
            node.exec_command(cmd="sudo ceph fs set cephfs allow_dirfrags 1")
            break
    except Exception as e:
        log.error(e)


def mds_fail_over(mds_nodes):
    try:
        rand = random.randint(0, 1)
        for node in mds_nodes:
            log.info("Failing MDS %d" % (rand))
            node.exec_command(cmd="sudo ceph mds fail %d" % (rand))
            break

    except Exception as e:
        log.error(e)


def pinned_dir_io(clients, mds_fail_over, num_of_files, range1, range2):
    try:
        log.info("Performing IOs and MDSfailovers on clients")
        for client in clients:
            client.exec_command(cmd="sudo pip install crefi")
            for num in range(range1, range2):
                if mds_fail_over != "":
                    mds_fail_over(mds_nodes)
                rc = client.exec_command(
                    cmd="sudo crefi -n %d %sdir_%d" % (num_of_files, mounting_dir, num),
                    long_running=True,
                )
                RC.append(rc)
                print(time.time())
                if rc == 0:
                    log.info("Client IO is going on,success")
                else:
                    log.error("Client IO got interrupted")
                    break
            break

    except Exception as e:
        log.error(e)


def rc_verify(tc, RC):
    return_codes_set = set(RC)

    if len(return_codes_set) == 1:
        out = "Test case %s Passed" % (tc)

        return out
    else:
        out = "Test case %s Failed" % (tc)

        return out


# colors for pass and fail status
# class Bcolors:
#     HEADER = '\033[95m'
#     OKGREEN = '\033[92m'
#     FAIL = '\033[91m'
#     ENDC = '\033[0m'
#     BOLD = '\033[1m'


def create_run_dir(run_id, log_dir=""):
    """
    Create the directory where test logs will be placed.

    Args:
        run_id: id of the test run. used to name the directory
        log_dir: log directory name.
    Returns:
        Full path of the created directory
    """
    msg = """\nNote :
    1. Custom log directory will be disabled if '/ceph/cephci-jenkins' exists.
    2. If custom log directory not specified, then '/tmp' directory is considered .
    """
    print(msg)
    dir_name = "cephci-run-{run_id}".format(run_id=run_id)
    base_dir = "/ceph/cephci-jenkins"

    if log_dir:
        base_dir = log_dir
        if not os.path.isabs(log_dir):
            base_dir = os.path.join(os.getcwd(), log_dir)
    elif not os.path.isdir(base_dir):
        base_dir = f"/tmp/{dir_name}"
    else:
        base_dir = os.path.join(base_dir, dir_name)

    print(f"log directory - {base_dir}")
    try:
        os.makedirs(base_dir, exist_ok=True)
    except OSError:
        if "jenkins" in getpass.getuser():
            raise

    return base_dir


def timestamp():
    """
    The current epoch timestamp in milliseconds as a string.

    Returns:
        The timestamp
    """
    return str(int(time.time() * 1000))


def error_handler(exc_info):
    """
    Error handler for the Report Portal session.

    Returns:
        None
    """
    print("Error occurred: {}".format(exc_info[1]))
    traceback.print_exception(*exc_info)


def create_unique_test_name(test_name, name_list):
    """
    Creates a unique test name using the actual test name and an increasing integer for
    each duplicate test name.

    Args:
        test_name: name of the test
        name_list: list of names to compare test name against

    Returns:
        unique name for the test case
    """
    # Replace whitespace and path-unsafe characters so logfile names cannot
    # introduce directories (e.g. "I/O" -> parent/child path under run_dir).
    base = "_".join(str(test_name).split())
    for ch in ("/", "\\", ":", "*", "?", '"', "<", ">", "|"):
        base = base.replace(ch, "_")
    num = 0
    while "{base}_{num}".format(base=base, num=num) in name_list:
        num += 1
    return "{base}_{num}".format(base=base, num=num)


def get_latest_container_image_tag(version):
    """
    Retrieves the container image tag of the latest compose for the given version

    Args:
        version: version to get the latest image tag for (2.x, 3.0, or 3.x)

    Returns:
        str: Image tag of the latest compose for the given version

    """
    image_tag = get_latest_container(version).get("docker_tag")
    log.info("Found image tag: {image_tag}".format(image_tag=image_tag))
    return str(image_tag)


def get_latest_container(version):
    """
    Retrieves latest nightly-build container details from magna002.ceph.redhat.com

    Args:
        version:    version to get the latest image tag, should match
                    latest-RHCEPH-{version} filename at magna002 storage

    Returns:
        Container details dictionary with given format:
        {
            'docker_registry': docker_registry,
            'docker_image': docker_image,
            'docker_tag': docker_tag
        }
    """
    url = f"{magna_rhcs_artifacts}latest-RHCEPH-{version}.json"
    data = requests.get(url, verify=False)
    docker_registry, docker_tag = data.json()["repository"].split("/rh-osbs/rhceph:")
    docker_image = "rh-osbs/rhceph"

    return {
        "docker_registry": docker_registry,
        "docker_image": docker_image,
        "docker_tag": docker_tag,
    }


def get_release_repo(version):
    """
    Retrieves the repo and image information for the RC build of the version specified
    from magna002.ceph.redhat.com

    Args:
        version:    version to get the latest image tag, should match version in
                    release.yaml at magna002 storage

    Returns:
        Repo and Container details dictionary with given format:
        {
            'composes': <RC release composes>,
            'image': <CEPH and monitoring images related to the RC build>
        }
    """
    recipe_url = get_cephci_config().get("build-url", magna_rhcs_artifacts)
    url = f"{recipe_url}release.yaml"
    data = requests.get(url, verify=False)
    repo_details = yaml.safe_load(data.text)[version]

    return repo_details


def yaml_to_dict(file_name):
    """Retrieve yaml data content from file."""
    file_path = os.path.abspath(file_name)
    with open(file_path, "r") as conf_:
        content = yaml.safe_load(conf_)

    return content


# -----------------------------------------------------------------------------
# Custom config helpers (--custom-config key=value)
# Used by run.py and any caller that needs to resolve options from CLI custom_config.
# -----------------------------------------------------------------------------


def parse_custom_config_list(custom_config):
    """
    Parse a list of 'key=value' strings (from --custom-config) into a dict.

    Args:
        custom_config: List of strings like ["use_ipv6=true", "k=v"].

    Returns:
        Dict of key -> value. Empty dict if custom_config is None or empty.
    """
    if not custom_config:
        return {}
    return dict(item.split("=", 1) for item in custom_config if "=" in item)


def resolve_use_ipv6(custom_config, cloud_type=None, osp_cred=None):
    """
    Resolve whether to use IPv6 from custom_config and optionally from infra credentials.

    Uses --custom-config use_ipv6=true (or 1/yes). Works for any infrastructure;
    custom_config overrides credentials when both are present.

    Args:
        custom_config: List of key=value strings from CLI (--custom-config).
        cloud_type: Optional; e.g. "openstack". If "openstack", cred use_ipv6 is used as base.
        osp_cred: Optional; global creds dict. For openstack, openstack-credentials.use_ipv6 is read.

    Returns:
        bool: True if IPv6 should be used, else False.
    """
    use_ipv6 = False
    if cloud_type == "openstack" and osp_cred:
        os_cred = osp_cred.get("globals", {}).get("openstack-credentials", {})
        use_ipv6 = os_cred.get("use_ipv6", False)
    overrides = parse_custom_config_list(custom_config)
    if overrides.get("use_ipv6", "").lower() in ("true", "1", "yes"):
        use_ipv6 = True
    return use_ipv6


def custom_ceph_config(suite_config, custom_config, custom_config_file):
    """
    Combines and returns custom configuration overrides for ceph.
    Hierarchy is as follows:
        custom_config > custom_config_file > suite_config

    Args:
        suite_config: ceph_conf_overrides that currently exist in the test suite
        custom_config: custom config args provided by the cli (these all go to the
                       global scope)
        custom_config_file: path to custom config yaml file provided by the cli

    Returns
        New value to be used for ceph_conf_overrides in test config
    """
    log.debug("Suite config: {}".format(suite_config))
    log.debug("Custom config: {}".format(custom_config))
    log.debug("Custom config file: {}".format(custom_config_file))

    full_custom_config = suite_config or {}
    cli_config_dict = {}
    custom_config_dict = {}

    # retrieve custom config from file
    if custom_config_file:
        with open(custom_config_file) as f:
            custom_config_dict = yaml.safe_load(f)
            log.info("File contents: {}".format(custom_config_dict))

    # format cli configs into dict
    if custom_config:
        cli_config_dict = dict(item.split("=") for item in custom_config)

    # combine file and cli configs
    if cli_config_dict:
        if not custom_config_dict.get("global"):
            custom_config_dict["global"] = {}
        for key, value in cli_config_dict.items():
            custom_config_dict["global"][key] = value

    # combine file and suite configs
    for key, value in custom_config_dict.items():
        subsection = {}
        if full_custom_config.get(key):
            subsection.update(full_custom_config[key])
        subsection.update(value)
        full_custom_config[key] = subsection

    log.info("Full custom config: {}".format(full_custom_config))
    return full_custom_config


def email_results(test_result):
    """
    Write HTML summary and result.props for the test run.

    Pipeline/Jenkins notifications are handled separately (e.g. emailext).
    Local SMTP delivery via smtplib was removed.

    Args:
        test_result (dict): contains all the various keyword arguments containing
                            execution details.
    Supported Keywords
        results_list (list): test case results info
        run_id (str): id of the test run
        trigger_user (str): user of the node where the run is triggered from
        run_dir (str): log directory path
        suite_run_time (dict): suite total duration info
        info (dict): General information about the test run.

    Returns: None
    """
    try:
        run_id = test_result["run_id"]
        results_list = test_result["result"]
    except KeyError as kerr:
        log.error(f"Key not found : {kerr}")
        exit(1)

    run_name = "cephci-run-{id}".format(id=run_id)
    run_status = get_run_status(results_list)

    test_result["run_name"] = run_name
    create_html_file(test_result=test_result)

    props_content = f"""
    run_status=\"{run_status}\"
    compose=\"{results_list[0]['ceph-version']}\"
    suite=\"{results_list[0]['suite-name']}\"
    """

    # result properties file and summary html log for injecting vars in jenkins jobs,
    # gitlab JJB to parse
    abs_path = os.path.join(os.getcwd(), "result.props")
    write_to_file(data=props_content.strip(), abs_path=abs_path)


def create_html_file(test_result) -> str:
    """Creates the HTML summary file for the test run.

    Args:
        test_result (dict): contains all the various keyword arguments containing
                            execution details.
    Supported Args
        results_list (list): test case results info
        run_name (str): name of the test run
        user (str): user of the node where the run is triggered from
        run_dir (str): log directory path
        run_time (dict): suite total duration info
        info (dict): General information about the test run

    Returns: HTML content (also written to run_dir/index.html)
    """
    try:
        run_name = test_result["run_name"]
        trigger_user = test_result["trigger_user"]
        run_dir = test_result["run_directory"]
        suite_run_time = test_result["total_time"]
        info = test_result["info"]
        test_results = test_result["result"]
        prefix = test_result["prefix"]
    except KeyError as kerr:
        log.error(f"Key not found : {kerr}")
        exit(1)

    # Check for cluster info
    cluster_info = test_result.get("cluster_info", None)

    # we are checking for /ceph/cephci-jenkins to see if the magna is already mounted
    # on system we are executing
    log_link = (
        f"{magna_url}{run_name}" if "/ceph/cephci-jenkins" in run_dir else run_dir
    )
    info["link"] = f"{log_link}/startup.log"
    project_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    template_dir = os.path.join(project_dir, "templates")

    jinja_env = Environment(
        extensions=[MarkdownExtension],
        loader=FileSystemLoader(template_dir),
        autoescape=select_autoescape(["html", "xml"]),
    )

    template = jinja_env.get_template("result-email-template.html")

    html = template.render(
        run_name=run_name,
        log_link=log_link,
        test_results=test_results,
        suite_run_time=suite_run_time,
        trigger_user=trigger_user,
        info=info,
        use_abs_log_link=True,
        prefix=prefix,
        cluster_info=cluster_info,
    )

    # Result.html file is stored in the folder containing the log files.
    # Moving to relative path facilitate the copying of the
    # files to a different location without breaking the hyperlinks in result.html.
    result_html = template.render(
        run_name=run_name,
        log_link=log_link,
        test_results=test_results,
        suite_run_time=suite_run_time,
        trigger_user=trigger_user,
        info=info,
        use_abs_log_link=False,
        cluster_info=cluster_info,
        prefix=prefix,
    )

    abs_path = os.path.join(run_dir, "index.html")
    write_to_file(data=result_html, abs_path=abs_path)

    return html


def write_to_file(data, abs_path):
    """
    Writes the given data into the file at the path provided

    Args:
        data: Contents of the file
        abs_path: Path where the file needs to be created

    Returns: None

    """
    try:
        with open(abs_path, "w+") as fp:
            fp.write(data)
    except IOError as err:
        log.error(f"IO error hit during opening the file. Error : {err}")


def get_cephci_config():
    """
    Receives the data from ~/.cephci.yaml.

    Returns:
        (dict) configuration from ~/.cephci.yaml

    """
    home_dir = os.path.expanduser("~")
    cfg_file = os.path.join(home_dir, ".cephci.yaml")
    try:
        with open(cfg_file, "r") as yml:
            cfg = yaml.safe_load(yml)
    except IOError:
        log.error(
            "Please create ~/.cephci.yaml from the cephci.yaml.template. "
            "See README for more information."
        )
        raise

    return cfg


def get_run_status(results_list):
    """
    Returns overall run status either Pass or Fail.
    """
    for tc in results_list:
        if tc["status"] == "Failed":
            return "FAILED"
        if tc["status"] == "Not Executed":
            return "SETUP-FAILURE"

    return "PASSED"


_CEPHUSER_PUBKEY = "/home/cephuser/.ssh/id_rsa.pub"
_CEPHUSER_AUTHORIZED_KEYS = "/home/cephuser/.ssh/authorized_keys"
# Node sets that already had cephuser public keys copied across clusters.
_cephuser_keys_shared = set()


def authorize_cephuser_keys_across_clusters(clusters) -> None:
    """Authorize each site's cephuser key on the other sites.

    ``Ceph.setup_ssh_keys()`` copies public keys only within one cluster.
    Multisite scripts open a second SSH session from a client on one site to a
    node on another site with ``/home/cephuser/.ssh/id_rsa``. That login fails
    until the peer site's ``authorized_keys`` contains this site's public key.

    Args:
        clusters: Ceph cluster objects participating in the test.

    """
    nodes = []
    seen = set()
    for cluster in clusters:
        if cluster is None:
            continue
        for node in cluster.get_nodes():
            ip = str(node.ip_address)
            if ip in seen:
                continue
            seen.add(ip)
            nodes.append(node)
    if len(nodes) < 2:
        return

    cache_key = tuple(sorted(seen))
    if cache_key in _cephuser_keys_shared:
        log.info("cephuser SSH keys already shared across %s", ", ".join(cache_key))
        return

    pubs = []
    for node in nodes:
        pub, _ = node.exec_command(cmd=f"cat {_CEPHUSER_PUBKEY}")
        pub = pub.strip()
        if not pub:
            raise Exception(
                f"cephuser public key missing at {_CEPHUSER_PUBKEY} "
                f"on {node.hostname} [{node.ip_address}]"
            )
        pubs.append(pub)

    for node in nodes:
        existing, _ = node.exec_command(
            cmd=f"cat {_CEPHUSER_AUTHORIZED_KEYS}", check_ec=False
        )
        existing_lines = {
            line.strip() for line in (existing or "").splitlines() if line.strip()
        }
        missing = [pub for pub in pubs if pub not in existing_lines]
        if not missing:
            continue
        payload = "\n".join(missing) + "\n"
        if existing and not existing.endswith("\n"):
            payload = "\n" + payload
        log.info(
            "Adding %d cephuser public key(s) on %s [%s]",
            len(missing),
            node.hostname,
            node.ip_address,
        )
        keys_file = node.remote_file(file_name=_CEPHUSER_AUTHORIZED_KEYS, file_mode="a")
        keys_file.write(payload)
        keys_file.flush()
        node.exec_command(cmd=f"chmod 600 {_CEPHUSER_AUTHORIZED_KEYS}")

    _cephuser_keys_shared.add(cache_key)


def setup_cluster_access(cluster, target) -> None:
    """
    Configures the target to communicate with the Ceph cluster.

    The admin keyring and minimal cluster configuration is copied to the target node
    to enable it to communicate with the provided cluster. This enables testers to use
    a target for all communications.

    Note: This is not a replacement to the client role

    Args:
        cluster:    The cluster participating in the test
        target:     The node that needs to interact with the cluster.

    Returns:
        None

    Raises:
        CommandException    when a remote command fails to execute.
    """
    node_commands = ["yum install -y ceph-common --nogpgcheck", "mkdir -p /etc/ceph"]
    for command in node_commands:
        target.exec_command(sudo=True, cmd=command)

    installer_node = cluster.get_nodes(role="installer")[0]
    commands = [
        ("cephadm shell -- ceph auth get client.admin", "/etc/ceph/ceph.keyring"),
        ("cephadm shell -- ceph config generate-minimal-conf", "/etc/ceph/ceph.conf"),
    ]

    for command, out_file in commands:
        file_, err = installer_node.exec_command(sudo=True, cmd=command)
        fh = target.remote_file(file_name=out_file, file_mode="w", sudo=True)
        fh.write(file_)
        fh.flush()


def generate_unique_id(length):
    """
    Return unique string of N(length) characters
    Args:
        length: positive integer

    Note:
        make sure length > 0 for a proper value
        length = 0, returns empty string ''
    """
    return "".join(random.choices(ascii_uppercase + digits, k=length))


def raise_open_file_limit():
    """
    Raise the process soft fd limit to the hard limit.

    Every CephNode keeps two persistent paramiko SSH connections (root and
    user) open for the entire run, so a fleet-scale cluster holds ~2 sockets
    per node — 591 nodes is ~1200 fds — on top of exec channels, SFTP
    sessions and log files. The default soft limit on most runners is 1024,
    which fails every SSH connect past ~500 nodes with
    "[Errno 24] Too many open files".

    Raising soft to hard is allowed without privileges; if the hard limit is
    itself small the run cannot be fixed from inside the process, so warn
    loudly (raise LimitNOFILE under systemd, or `ulimit -n` in the job).
    Returns the (soft, hard) limits after the attempt, or None when the
    resource module is unavailable (non-POSIX runner).
    """
    try:
        import resource
    except ImportError:
        log.warning("resource module unavailable: cannot raise fd limit")
        return None

    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if soft < hard:
        try:
            resource.setrlimit(resource.RLIMIT_NOFILE, (hard, hard))
            soft = hard
        except (ValueError, OSError) as exc:
            log.warning("could not raise fd limit to {0}: {1}".format(hard, exc))
    log.info("fd limit: soft={0} hard={1}".format(soft, hard))
    if hard != resource.RLIM_INFINITY and hard <= 4096:
        log.warning(
            "hard fd limit is only {0}; fleet-scale runs hold ~2 SSH fds per "
            "node for the whole run. Raise the runner's fd limit "
            "(LimitNOFILE under systemd, or `ulimit -n` in the job) before "
            "run.py starts.".format(hard)
        )
    return soft, hard


def generate_node_name(cluster_name, instance_name, run_id, node, role):
    """
    Return node name using provided parameters

    Args:
        cluster_name: cluster name from config
        instance_name: preferred instance name
        run_id: unique run Id
        node: node name
        role: all node roles

    Only Installer node will get prefixed with "Installer" name,
    which helps in identification of admin node.
    """
    _role = ""
    if "installer" in role:
        _role = "installer"
    elif "pool" in role:
        _role = "pool"

    node_name = [
        cluster_name,
        instance_name if instance_name else "",
        run_id,
        node,
        _role,
    ]
    node_name = "-".join([i for i in node_name if i])
    if len(node_name) > 48:
        log.warning(f"[{node_name}] WARNING!!!!, Node name too long(>48 chars)")

    return node_name


def get_cephqe_ca() -> Tuple[Optional[Any], Optional[Any]]:
    """Retrieve CephCI QE CA certificate and key from the cloned configs repo."""
    try:
        repo_dict = get_cephci_config()["repos"]["rgw_configs"]
    except KeyError:
        log.debug("Repo details are missing for rgw_configs in ~/.cephci.yaml")
        return None, None

    path_to_clone = os.path.expanduser(repo_dict["dest"])
    repo_url = repo_dict["git_url"]
    repo_dir_name = repo_url.rstrip("/").split("/")[-1]
    if repo_dir_name.endswith(".git"):
        repo_dir_name = repo_dir_name[:-4]
    final_repo_path = os.path.join(path_to_clone, repo_dir_name)

    try:
        os.makedirs(path_to_clone, exist_ok=True)
        if not os.path.exists(final_repo_path):
            clone_url = repo_url
            oauth_token = repo_dict.get("oauth_token")
            if oauth_token:
                clone_url = clone_url.replace(
                    "https://", f"https://oauth2:{oauth_token}@"
                )
            subprocess.run(
                ["git", "clone", "--depth", "1", clone_url, final_repo_path],
                check=True,
                capture_output=True,
                text=True,
            )
    except BaseException as be:
        log.debug(be)
        return None, None

    repo_ca_cert_path = os.path.join(final_repo_path, "rgw", "certs", ".ca.crt")
    repo_ca_key_path = os.path.join(final_repo_path, "rgw", "certs", ".ca.key")

    try:
        with open(repo_ca_cert_path, "rb") as fd:
            cert_pem = base64.b64decode(fd.read().strip())
            ca_cert = x509.load_pem_x509_certificate(cert_pem)

        with open(repo_ca_key_path, "rb") as fd:
            key_pem = base64.b64decode(fd.read().strip())
            ca_key = serialization.load_pem_private_key(key_pem, None)

        return ca_key, ca_cert
    except BaseException as be:
        log.debug(be)

    return None, None


def generate_self_signed_certificate(subject: Dict) -> Tuple:
    """
    Create and return a self-signed certificate using the provided subject information.

    Args:
        subject     Dictionary holding the certificate subject key/value pair

    Returns:
        device_key, device_cert, ca_cert   Tuple as strings
    """
    ca_key, ca_cert = get_cephqe_ca()

    # Generate the private key
    cert_key = rsa.generate_private_key(
        public_exponent=65537, key_size=2048, backend=default_backend()
    )

    cert_subject = x509.Name(
        [
            x509.NameAttribute(NameOID.COUNTRY_NAME, "IN"),
            x509.NameAttribute(NameOID.STATE_OR_PROVINCE_NAME, "Karnataka"),
            x509.NameAttribute(NameOID.LOCALITY_NAME, "Bengaluru"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "Red Hat Inc"),
            x509.NameAttribute(NameOID.ORGANIZATIONAL_UNIT_NAME, "Storage"),
            x509.NameAttribute(NameOID.COMMON_NAME, subject["common_name"]),
        ]
    )

    cert = (
        x509.CertificateBuilder()
        .subject_name(cert_subject)
        .issuer_name(ca_cert.issuer if ca_cert else cert_subject)
        .public_key(cert_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(datetime.datetime.utcnow())
        .not_valid_after(datetime.datetime.utcnow() + datetime.timedelta(days=30))
        .add_extension(
            x509.SubjectAlternativeName(
                [
                    x509.DNSName(f"*.{subject['common_name']}"),
                    x509.DNSName(subject["common_name"]),
                    *[
                        x509.DNSName(name)
                        for name in subject.get("extra_dns_names", [])
                        if name and name != subject["common_name"]
                    ],
                    x509.IPAddress(ip_address(subject["ip_address"])),
                ]
            ),
            critical=False,
        )
        .sign(ca_key if ca_key else cert_key, hashes.SHA256(), default_backend())
    )

    return (
        cert_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.TraditionalOpenSSL,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode("utf-8"),
        cert.public_bytes(serialization.Encoding.PEM).decode("utf-8"),
        (
            ca_cert.public_bytes(serialization.Encoding.PEM).decode("utf-8")
            if ca_cert
            else ""
        ),
    )


def get_build_details(product: str, release: str, build_type: str) -> dict[str, Any]:
    """Retrieves the build details based on the provided input.

    The build details are stored in qe-ceph-manifest repository. It
    contains test artifact information for various supported releases
    and ceph version.

    Args:
        product:    The type of Ceph version required. Supported types are
                    ceph, redhat, ibm
        release:    The product version that needs to queried. Ex. 9.0
        platform:   The test platform operating systems. Ex. rhel-9
        build_type: The section or build details that needs to be queried.

    Returns:
        A dict holding the build details.
    """
    try:
        _url = MANIFEST_URL
        if product == "upstream" or product == "community" or product == "ceph":
            _url += "ceph/"
        elif product == "redhat":
            _url += "redhat/"
        else:
            _url += "ibm/"

        _url += f"{release}"

        release_details = requests.get(_url, verify=False)
        build_details = yaml.safe_load(release_details.text)

        return build_details[build_type]

    except requests.RequestException as e:
        raise RuntimeError("Resource not found. %s threw \n%s", _url, e)
    except yaml.YAMLError as e:
        raise RuntimeError("Unexpected error encountered during reterival. \n%s", e)


def fetch_build_artifacts(
    build, ceph_version, platform, upstream_build=None, ibm_build=False
):
    """Retrieves build details from qe-ceph-manifest.

    if "{build}" is "upstream"  "{build}.yaml" would be file name
    else its redhat/{ceph_version}.yaml" from the repository.

    Args:
        ceph_version: RHCS version
        build: build section to be fetched
        platform: OS distribution name with major Version(ex., rhel-8)
        upstream_build: upstream build(ex., pacific/quincy)
        ibm_build: flag to decide if IBM artifact needs to be fetched

    Returns:
        base_url, container_registry, image-name, image-tag
    """
    log.warning(
        "[Deprecated] This method is deprecated in favor of CephTestManifest object."
    )

    datacenter = get_cephci_config().get("datacenter", "default")
    if datacenter == "redhat":
        datacenter = "default"

    product = "redhat"
    if ibm_build:
        product = "ibm"

    if build == "upstream":
        product = "ceph"
        build = "nightly"
        ceph_version = "main"

    if upstream_build:
        product = "ceph"

    build_details: dict[str, Any] = get_build_details(product, ceph_version, build)
    ceph_image: str = build_details["images"]["ceph-base"]
    _dtr: str = ceph_image.split("/", 1)[0]
    _tag: str = ceph_image.split(":")[-1]
    _image_path: str = ceph_image.split("/", 1)[-1].split(":")[0]

    return (
        build_details["repositories"][datacenter][platform],
        _dtr,
        _image_path,
        _tag,
    )


def fetch_image_manifest(
    build, ceph_version, platform, upstream_build=None, ibm_build=False
):
    """
    Retrieves full build info dictionary from magna002.ceph.redhat.com YAML files
    and extracts container image URLs from 'custom-configs'.

    Args:
        ceph_version: RHCS version (e.g., "8.1")
        build: build tag to be fetched (e.g., "latest", "regression", "rc")
        platform: OS distribution (e.g., "rhel-9")
        upstream_build: Optional upstream build tag (e.g., "pacific", "reef")
        ibm_build: Whether to use IBM build YAML instead of RH

    Returns:
        Tuple: (build_info_dict, custom_images_dict)
    """
    log.warning(
        "[Deprecated] This method is deprecated in favor of CephTestManifest object."
    )
    log.warning("[UnSupported]: platform is not used - %s", platform)

    datacenter = get_cephci_config().get("datacenter", "default")
    if datacenter == "redhat":
        datacenter = "default"

    product = "redhat"
    if ibm_build:
        product = "ibm"

    if upstream_build:
        product = "ceph"

    build_details: dict[str, Any] = get_build_details(product, ceph_version, build)
    _custom_images = deepcopy(build_details["images"])
    del _custom_images["ceph-base"]

    return build_details, _custom_images


def check_build_overrides(
    rpm: any,
    registry: any,
    image: any,
    tag: any,
):
    """Validate Ceph build Override arguments.

    Ceph build parameter values can be overridden by below args. they are,
     --rhs-ceph-repo
     --docker-registry
     --docker-image
     --docker-image-tag

    Conditions:
    - Over-ridden :  all arguments has value, then return True
    - Not-Over-ridden : all arguments has no value, then return False
    - Exception : Not all args are provided, then raise Exception.

    Returns:
        Boolean
    """
    values = [i for i in [rpm, registry, image, tag] if i].__len__()
    length = 4

    if values == length:
        return True
    elif values == 0:
        return False
    elif 0 < values < length:
        raise Exception(f"{check_build_overrides.__doc__}")


def install_start_kafka(rgw_node, cloud_type):
    """Install kafka package and start zookeeper and kafka services."""
    rgw_node.exec_command(
        sudo=True,
        cmd="java -version || yum install -y https://download.oracle.com/java/25/latest/jdk-25_linux-x64_bin.rpm",
        long_running=True,
    )
    install_kafka(rgw_node, cloud_type)
    start_kafka(rgw_node)


def install_kafka(rgw_node, cloud_type):
    """Install kafka package"""
    log.info("install kafka broker for bucket notification tests")
    wget_cmd = "cp /home/cephuser/configs/rgw/kafka/kafka_2.13-2.8.0.tgz /tmp/kafka.tgz"

    tar_cmd = "tar -zxvf /tmp/kafka.tgz -C /usr/local/"
    rename_cmd = "mv /usr/local/kafka_2.13-2.8.0 /usr/local/kafka"
    chown_cmd = "chown cephuser:cephuser /usr/local/kafka"
    rgw_node.exec_command(
        cmd=f"ls /usr/local/kafka/ || ({wget_cmd} && {tar_cmd} && {rename_cmd} && {chown_cmd})",
        sudo=True,
    )
    # replace localhost ip with rgw ip for kafka listener in server.properties
    rgw_node_ip = rgw_node.ip_address
    listener_string_old = "listeners=PLAINTEXT://localhost:9092"
    listener_string_new = f"listeners=PLAINTEXT://{rgw_node_ip}:9092"
    rgw_node.exec_command(
        sudo=True,
        cmd=f"grep -q '{listener_string_new}' {KAFKA_HOME}/config/server.properties"
        + f" || sed -i 's|#{listener_string_old}|{listener_string_new}|' {KAFKA_HOME}/config/server.properties",
    )
    # make kafka ports publicly available
    firewalld_add_public_ports_for_kafka(rgw_node)


def start_kafka(rgw_node):
    """start zookeeper and kafka services."""
    # start zookeeper service
    start_zookeeper_service(rgw_node)
    # wait for zookeeper service to start
    time.sleep(30)
    # start kafka service
    start_kafka_broker(rgw_node)
    # wait for kafka service to start
    time.sleep(30)


def start_zookeeper_service(rgw_node):
    """start zookeeper service"""
    # start zookeeper service
    rgw_node.exec_command(
        check_ec=False,
        sudo=True,
        cmd=f"{KAFKA_HOME}/bin/zookeeper-server-start.sh -daemon {KAFKA_HOME}/config/zookeeper.properties",
    )


def start_kafka_broker(rgw_node):
    """start kafka services"""
    rgw_node.exec_command(
        check_ec=False,
        sudo=True,
        cmd=f"{KAFKA_HOME}/bin/kafka-server-start.sh -daemon {KAFKA_HOME}/config/server.properties",
    )


def configure_kafka_security(ceph_cluster, cloud_type):
    """Configure kafka security and restart zookeeper and kafka services."""
    rgw_nodes = ceph_cluster.get_ceph_objects("rgw")
    rgw_node1_obj = rgw_nodes[0]
    rgw_node1 = rgw_node1_obj.node
    setup_server_properties_security_configs(rgw_node1, cloud_type)
    setup_keystore_certs(rgw_node1, cloud_type)
    stop_kafka(rgw_node1)
    start_kafka(rgw_node1)
    add_kafka_config_for_user(rgw_node1)

    # copy kafka ssl certificate to all rgw nodes to be used for authentication while pushing notification
    for rgw_node_obj in rgw_nodes:
        rgw_node = rgw_node_obj.node
        rgw_node.exec_command(
            sudo=True,
            cmd="mkdir -p /usr/local/kafka/",
        )
        copy_file_from_node_to_node(
            src_file="/usr/local/kafka/y-ca.crt",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file="/usr/local/kafka/y-ca.crt",
        )

    # redeploy rgw service so that kafka certs are mounted to rgw container to be used for authentication
    redeploy_rgw_service_for_kafka_security(rgw_node1)


def setup_server_properties_security_configs(rgw_node, cloud_type):
    """append security types configuration into server.properties"""
    curl_server_properties = "cp /home/cephuser/configs/rgw/kafka/kafka_server.properties /tmp/kafka_server.properties"
    rgw_node.exec_command(
        sudo=True,
        cmd=curl_server_properties,
    )
    rgw_node.exec_command(
        sudo=True,
        cmd=f"yes | cp /tmp/kafka_server.properties {KAFKA_HOME}/config/server.properties",
    )

    # replace localhost ip with rgw ip for kafka listener in server.properties
    rgw_node_ip = rgw_node.ip_address
    listener_string_old = (
        "listeners=PLAINTEXT://localhost:9092,SSL://localhost:9093,"
        + "SASL_SSL://localhost:9094,SASL_PLAINTEXT://localhost:9095"
    )
    listener_string_new = (
        f"listeners=PLAINTEXT://{rgw_node_ip}:9092,SSL://{rgw_node_ip}:9093,"
        + f"SASL_SSL://{rgw_node_ip}:9094,SASL_PLAINTEXT://{rgw_node_ip}:9095"
    )
    rgw_node.exec_command(
        sudo=True,
        cmd=f"grep -q '{listener_string_new}' {KAFKA_HOME}/config/server.properties"
        + f" || sed -i 's|{listener_string_old}|{listener_string_new}|' {KAFKA_HOME}/config/server.properties",
    )


def setup_keystore_certs(rgw_node, cloud_type):
    """download kafka_security.sh script, create certs and store them in keystore and truststore"""
    curl_security_sh = (
        "cp /home/cephuser/configs/rgw/kafka/kafka-security.sh /tmp/kafka-security.sh"
    )
    rgw_node.exec_command(
        sudo=True,
        cmd=curl_security_sh,
    )
    status = rgw_node.exec_command(
        sudo=True,
        cmd=f"chmod +x /tmp/kafka-security.sh ; cd {KAFKA_HOME} ; /tmp/kafka-security.sh",
        long_running=True,
    )
    if status != 0:
        raise Exception("kafka-security.sh script failed")


def stop_kafka(rgw_node):
    """stop zookeeper and kafka services."""
    rgw_node.exec_command(
        check_ec=False,
        sudo=True,
        cmd=f"{KAFKA_HOME}/bin/kafka-server-stop.sh",
    )
    # wait for kafka service to stop
    time.sleep(30)
    # stop zookeeper service
    rgw_node.exec_command(
        check_ec=False,
        sudo=True,
        cmd=f"{KAFKA_HOME}/bin/zookeeper-server-stop.sh",
    )
    # wait for zookeepeer service to stop
    time.sleep(30)


def add_kafka_config_for_user(rgw_node):
    """add config for user alice"""
    rgw_node.exec_command(
        sudo=True,
        cmd=f"{KAFKA_HOME}/bin/kafka-configs.sh --zookeeper localhost:2181 --alter --add-config"
        + " 'SCRAM-SHA-256=[iterations=8192,password=alice-secret],SCRAM-SHA-512=[password=alice-secret]'"
        + " --entity-type users --entity-name alice",
    )


def redeploy_rgw_service_for_kafka_security(rgw_node):
    """redeploy rgw service with extra container args to mount kafka cert path to rgw container. also set rgw config"""
    # set rgw_allow_notification_secrets_in_cleartext to true
    rgw_node.exec_command(
        sudo=True,
        cmd="ceph config set client.rgw rgw_allow_notification_secrets_in_cleartext true",
    )

    # redeploy rgw service to mount kafka certificate path to rgw container
    rgw_node.exec_command(
        sudo=True, cmd="ceph orch ls --service-type rgw --export > /root/rgw_spec.yaml"
    )
    out, _ = rgw_node.exec_command(sudo=True, cmd="cat /root/rgw_spec.yaml")
    log.info(out)
    rgw_node.exec_command(
        sudo=True,
        cmd="grep -q 'extra_container_args:\n -v /usr/local/kafka:/usr/local/kafka' /root/rgw_spec.yaml"
        + " || echo '\nextra_container_args:\n - \"-v /usr/local/kafka:/usr/local/kafka\"' >> /root/rgw_spec.yaml",
    )
    out, _ = rgw_node.exec_command(sudo=True, cmd="cat /root/rgw_spec.yaml")
    log.info(out)
    rgw_node.exec_command(sudo=True, cmd="ceph orch apply -i /root/rgw_spec.yaml")
    log.info("sleeping for 60 seconds")
    time.sleep(60)


def firewalld_add_public_ports_for_kafka(node):
    """firewalld add public ports for 2181,2888,3888,9092,9093,9094,9095 which are required for kafka"""
    log.info(
        "adding firewalld public ports for 2181,2888,3888,9092,9093,9094,9095 which are required for kafka"
    )
    ports = ["2181", "2888", "3888", "9092", "9093", "9094", "9095"]
    for port in ports:
        out = node.exec_command(
            sudo=True,
            cmd=f"sudo firewall-cmd --zone=public --add-port={port}/tcp --permanent",
        )
        log.info(f"add port response: {out}")
        if out is False:
            raise Exception(f"firewalld add port failed for port {port}")
    node.exec_command(
        sudo=True,
        cmd="sudo firewall-cmd --reload",
    )
    node.exec_command(
        sudo=True,
        cmd="sudo systemctl restart firewalld.service",
    )
    node.exec_command(
        sudo=True,
        cmd="sudo systemctl status firewalld.service",
    )
    node.exec_command(
        sudo=True,
        cmd="firewall-cmd --zone=public --list-ports",
    )


def configure_kafka_cluster_with_security(ceph_cluster, cloud_type):
    """setup kafka cluster with zookeeper and kafka running on all rgw nodes. configure kafka broker security as well"""
    log.info("deploying kafka cluster")
    rgw_nodes = ceph_cluster.get_ceph_objects("rgw")

    # install kafka on all rgw nodes.
    zookeeper_properties_str = (
        "tickTime=2000\ninitLimit=10\nsyncLimit=5\ndataDir=/usr/local/kafka/data/zookeeper"
        + "\nclientPort=2181\nmaxClientCnxns=0\nadmin.enableServer=false"
    )
    zookeeper_connect_str = "zookeeper.connect="
    zookeeper_id = 1  # zookeeper id starts from 1
    for rgw_node_obj in rgw_nodes:
        rgw_node = rgw_node_obj.node
        log.info(f"installing kafka on node {rgw_node.ip_address}")
        rgw_node.exec_command(
            sudo=True,
            cmd="yum install -y https://download.oracle.com/java/25/latest/jdk-25_linux-x64_bin.rpm",
        )
        install_kafka(rgw_node, cloud_type)
        rgw_node.exec_command(
            sudo=True, cmd="mkdir -p /usr/local/kafka/data/zookeeper/"
        )
        rgw_node.exec_command(
            sudo=True,
            cmd=f"echo '{zookeeper_id}' > /usr/local/kafka/data/zookeeper/myid",
        )
        zookeeper_properties_str = f"{zookeeper_properties_str}\nserver.{zookeeper_id}={rgw_node.ip_address}:2888:3888"
        zookeeper_connect_str = f"{zookeeper_connect_str}{rgw_node.ip_address}:2181,"
        zookeeper_id = zookeeper_id + 1
    # remove redundant last comma
    zookeeper_connect_str = zookeeper_connect_str[:-1]

    # configure kafka on rgw node1
    rgw_node1_obj = rgw_nodes.pop(0)
    rgw_node1 = rgw_node1_obj.node
    rgw_node1_ip = rgw_node1.ip_address
    setup_server_properties_security_configs(rgw_node1, cloud_type)
    setup_keystore_certs(rgw_node1, cloud_type)
    rgw_node1.exec_command(
        sudo=True,
        cmd=f"echo '{zookeeper_properties_str}' > /usr/local/kafka/config/zookeeper.properties",
    )
    rgw_node1.exec_command(
        sudo=True,
        cmd=f"sed -i 's|zookeeper.connect=localhost:2181|{zookeeper_connect_str}|'"
        + f" {KAFKA_HOME}/config/server.properties",
    )
    start_zookeeper_service(rgw_node1)

    # setup kafka on other rgw nodes similar to kafka setup on rgw node1
    listener_string_old = (
        f"listeners=PLAINTEXT://{rgw_node1_ip}:9092,SSL://{rgw_node1_ip}:9093,"
        + f"SASL_SSL://{rgw_node1_ip}:9094,SASL_PLAINTEXT://{rgw_node1_ip}:9095"
    )
    broker_id = (
        1  # broker_id is by default 0, so from node2 onwards broker_id starts from 1
    )
    for rgw_node_obj in rgw_nodes:
        rgw_node = rgw_node_obj.node
        rgw_node_ip = rgw_node.ip_address
        # copy configured server.properties and zookeeper.properties from rgw node1 to current rgw mode
        zookeeper_properties_filename = f"{KAFKA_HOME}/config/zookeeper.properties"
        copy_file_from_node_to_node(
            src_file=zookeeper_properties_filename,
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=zookeeper_properties_filename,
        )
        server_properties_filename = f"{KAFKA_HOME}/config/server.properties"
        copy_file_from_node_to_node(
            src_file=server_properties_filename,
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=server_properties_filename,
        )
        # copy keystore, truststore and certs used for kafka security to other rgw node
        copy_file_from_node_to_node(
            src_file="/root/server.truststore.jks",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file="/root/server.truststore.jks",
        )
        copy_file_from_node_to_node(
            src_file="/root/server.keystore.jks",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file="/root/server.keystore.jks",
        )
        copy_file_from_node_to_node(
            src_file=f"{KAFKA_HOME}/localhost.crt",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=f"{KAFKA_HOME}/localhost.crt",
        )
        copy_file_from_node_to_node(
            src_file=f"{KAFKA_HOME}/localhost.req",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=f"{KAFKA_HOME}/localhost.req",
        )
        copy_file_from_node_to_node(
            src_file=f"{KAFKA_HOME}/y-ca.crt",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=f"{KAFKA_HOME}/y-ca.crt",
        )
        copy_file_from_node_to_node(
            src_file=f"{KAFKA_HOME}/y-ca.key",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=f"{KAFKA_HOME}/y-ca.key",
        )
        copy_file_from_node_to_node(
            src_file=f"{KAFKA_HOME}/y-ca.srl",
            src_node=rgw_node1,
            dest_node=rgw_node,
            dest_file=f"{KAFKA_HOME}/y-ca.srl",
        )
        # overwrite broker_id from 0 to current broker_id
        rgw_node.exec_command(
            sudo=True,
            cmd=f"sed -i 's|broker.id=0|broker.id={broker_id}|' {KAFKA_HOME}/config/server.properties",
        )
        # overwrite listener with current rgw node ip
        listener_string_new = (
            f"listeners=PLAINTEXT://{rgw_node_ip}:9092,SSL://{rgw_node_ip}:9093,"
            + f"SASL_SSL://{rgw_node_ip}:9094,SASL_PLAINTEXT://{rgw_node_ip}:9095"
        )
        rgw_node.exec_command(
            sudo=True,
            cmd=f"sed -i 's|{listener_string_old}|{listener_string_new}|' {KAFKA_HOME}/config/server.properties",
        )
        # start zookeeper service
        start_zookeeper_service(rgw_node)
        broker_id = broker_id + 1

    # wait for zookeeper service to start
    time.sleep(30)

    rgw_nodes.insert(0, rgw_node1_obj)
    for rgw_node_obj in rgw_nodes:
        rgw_node = rgw_node_obj.node
        # start kafka service
        start_kafka_broker(rgw_node)
        # wait for kafka service to start
        time.sleep(30)

    # add kafka configs for user alice so that sasl security mechanism works
    add_kafka_config_for_user(rgw_node1)

    # redeploy rgw service so that kafka certs are mounted to rgw container to be used for authentication
    redeploy_rgw_service_for_kafka_security(rgw_node1)


def config_keystone(rgw_node, client_node, cloud_type):
    """Set the keystone config option on the cluster at startup and run deploy_keystone_on_client.sh"""
    cephci_config = get_cephci_config()
    keystone_cfg = cephci_config.get("keystone", {})
    ldap_cfg = cephci_config.get("ldap", {})
    # OneCloud may share keystone/ldap with openstack; fallback if onecloud not configured
    lookup = cloud_type if cloud_type in keystone_cfg else "openstack"

    ldap_url = ldap_cfg.get(lookup, ldap_cfg.get("openstack", {})).get("url")
    if not ldap_url:
        raise ConfigError(
            f"keystone/ldap config missing for cloud_type '{cloud_type}'. "
            "Add keystone.{cloud} and ldap.{cloud} to cephci config."
        )

    out = rgw_node.exec_command(sudo=True, cmd="ceph orch ls | grep rgw")
    rgw_name = out[0].split()[0]
    rgw_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.{rgw_name} rgw_ldap_uri {ldap_url}",
    )

    # Get deploy_keystone_on_client.sh from the rgw_configs repo and run it
    clone_configs_repo(client_node, "rgw_configs")
    final_repo_path = "/home/cephuser/configs/"
    keystone_path = "/home/cephuser/configs/rgw/keystone/"

    # Path to the deploy_keystone_on_client.sh script in the repo
    script_path = os.path.join(
        final_repo_path, "rgw", "keystone", "deploy_keystone_on_client.sh"
    )

    try:
        # Read the script from the local repo
        # Make the script executable and run it
        client_node.exec_command(sudo=True, cmd="pip install podman-compose")
        client_node.exec_command(
            sudo=True, cmd="pip install python-openstackclient python-swiftclient"
        )
        client_node.exec_command(sudo=True, cmd=f"chmod +x {script_path}")
        client_node.exec_command(sudo=True, cmd=f"{script_path} {keystone_path}")
        log.info(
            "Successfully deployed keystone on client using deploy_keystone_on_client.sh"
        )
    except BaseException as be:
        log.debug(f"Failed to run deploy_keystone_on_client.sh: {be}")

    client_ip = client_node.ip_address
    keystone_server = f"http://{client_ip}:15000"
    rgw_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.{rgw_name} rgw_keystone_url {keystone_server}",
    )
    # Restart rgw service and wait for it to come up
    restart_rgw_and_wait(rgw_node, rgw_name)


def config_ldap(rgw_node, client_node, cloud_type, config=None):
    """Deploy RHDS on the client node and configure RGW LDAP authentication.

    Mirrors config_keystone(): run deploy_rhds_on_client.sh on the client,
    point RGW at ldap://<client_ip>:389, then restart RGW.
    Optional ~/.cephci.yaml keys:
      ldap.image: container image (e.g. quay.io/389ds/dirsrv:latest)
    """
    config = config or {}
    cephci_config = get_cephci_config()
    ldap_cfg = cephci_config.get("ldap", {})
    lookup = cloud_type if cloud_type in ldap_cfg else "openstack"
    ldap_cloud_cfg = ldap_cfg.get(lookup, ldap_cfg.get("openstack", {}))
    ldap_image = ldap_cfg.get("image") or ldap_cloud_cfg.get("image")
    yaml_ldap_url = ldap_cloud_cfg.get("url")

    out = rgw_node.exec_command(sudo=True, cmd="ceph orch ls | grep rgw")
    rgw_name = out[0].split()[0]
    client_ip = client_node.ip_address
    ldap_url = yaml_ldap_url

    clone_configs_repo(client_node, "rgw_configs")
    ldap_path = "/home/cephuser/configs/rgw/ldap/"
    ldap_script = os.path.join(ldap_path, "deploy_rhds_on_client.sh")
    ldap_script_candidates = [
        ldap_script,
        "/root/rgw-tests/ceph-qe-scripts/utility/deploy_rhds_on_client.sh",
        "/home/cephuser/rgw-tests/ceph-qe-scripts/utility/deploy_rhds_on_client.sh",
        "/root/rhds-src/deploy_rhds_on_client.sh",
    ]
    ldap_src = None
    for candidate in ldap_script_candidates:
        found, _ = client_node.exec_command(
            sudo=True,
            cmd=f"test -f {candidate} && echo found || true",
            check_ec=False,
        )
        if found and "found" in str(found):
            ldap_src = os.path.dirname(candidate)
            ldap_script = candidate
            break

    if ldap_src is None:
        git_url = config.get(
            "git-url", "https://github.com/red-hat-storage/ceph-qe-scripts.git"
        )
        branch = config.get("branch", "master")
        dest = "/home/cephuser/rgw-tests"
        repo_path = f"{dest}/ceph-qe-scripts"
        log.info(f"Cloning {git_url} ({branch}) onto client for RHDS scripts")
        client_node.exec_command(sudo=True, cmd=f"mkdir -p {dest}")
        client_node.exec_command(
            sudo=True,
            cmd=f"test -e {repo_path} || git clone {git_url} -b {branch} {repo_path}",
        )
        ldap_src = f"{repo_path}/utility"
        ldap_script = f"{ldap_src}/deploy_rhds_on_client.sh"

    try:
        client_node.exec_command(sudo=True, cmd="pip install podman-compose")
        client_node.exec_command(
            sudo=True, cmd=f"chmod +x {ldap_script} {ldap_src}/init-rhds.sh"
        )
        env_prefix = f"LDAP_IMAGE={ldap_image} " if ldap_image else ""
        client_node.exec_command(
            sudo=True,
            cmd=f"{env_prefix}{ldap_script} {ldap_src} {client_ip} --configure-rgw",
            long_running=True,
        )
        log.info("Successfully deployed RHDS on client using deploy_rhds_on_client.sh")
        ldap_url = f"ldap://{client_ip}:389"
    except BaseException as be:
        log.debug(f"Failed to run deploy_rhds_on_client.sh: {be}")

    if not ldap_url:
        raise ConfigError(
            f"ldap config missing for cloud_type '{cloud_type}'. "
            "Add ldap.{cloud}.url to cephci config, or ensure "
            "deploy_rhds_on_client.sh is available on the client."
        )

    rgw_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.{rgw_name} rgw_ldap_uri {ldap_url}",
    )
    restart_rgw_and_wait(rgw_node, rgw_name)


def method_should_succeed(function, *args, **kwargs):
    """
    Wrapper function to verify the return value of executed method.

    This function will raise Assertion if return value is false, empty, or 0.

    Args:
        function: name of the function
        args: arg list
        kwargs: arg dict

    Usage:
        Basic usage is pass a function and it's list and/or dict arguments
        ex:     method_should_succeed(set_osd_out, ceph_cluster, osd_id)
                method_should_succeed(bench_write, **pool)
    """
    rc = function(*args, **kwargs)

    log.debug(f"The {function} return status is {rc}")
    if not rc:
        raise AssertionError(f"Execution failed at function {function}")


def should_not_be_empty(variable, msg="Variable is empty"):
    """
    Function to raise assertion if variable is empty.
    Works with strings, lists, dicts etc.
    Args:
        variable: variable that should be verified
        msg: [optional] custom message
    """
    if not variable:
        raise AssertionError(msg)


def generate_self_signed_cert_on_rgw(rgw_node):
    """Generate self-signed certificate on given rgw node."""
    ssl_cert_path = "/etc/ceph/"
    pem_file_name = "server.pem"

    subject = {
        "common_name": rgw_node.hostname,
        "ip_address": rgw_node.ip_address,
    }
    key, cert, ca = generate_self_signed_certificate(subject=subject)
    pem = key + cert + ca
    rgw_node.exec_command(
        sudo=True,
        cmd="mkdir /etc/ceph; chown 755 /etc/ceph; touch /etc/ceph/server.pem",
    )
    pem_file_path = os.path.join(ssl_cert_path, pem_file_name)
    server_pem_file = rgw_node.remote_file(
        sudo=True, file_name=pem_file_path, file_mode="w+"
    )
    server_pem_file.write(pem)
    server_pem_file.flush()
    log.debug(pem)


def clone_the_repo(config, node, path_to_clone):
    """clone the repo on to test node.

    Args:
        config: test config
        node: ceph node
        path_to_clone: the path to clone the repo

    TODO: if path_to_clone is not given, make temporary dir on test
          node and clone the repo in it.
    """
    log.info("cloning the repo")
    branch = config.get("branch", "master")
    log.info(f"branch: {branch}")
    repo_url = config.get("git-url")
    log.info(f"repo_url: {repo_url}")
    git_clone_cmd = f"sudo git clone {repo_url} -b {branch}"
    node.exec_command(cmd=f"cd {path_to_clone} ; {git_clone_cmd}")


def clone_configs_repo(node, repo_name=None):
    """clone the repo on to test node.

    Args:
        node: ceph node
        repo_name: fetches the git repo details based on this repo_name from .cephci.yaml

    """
    try:
        repo_dict = get_cephci_config()["repos"][repo_name]
    except KeyError:
        raise Exception(
            f"Repo details are missing for the key {repo_name} in ~/.cephci.yaml to clone it on the node."
        )
    repo_url = repo_dict["git_url"]
    log.info(f"cloning the repo {repo_url}")
    path_to_clone = repo_dict["dest"]
    repo_name = repo_url.split("/")[-1][:-4]
    final_repo_path = f"{path_to_clone}/{repo_name}"
    oauth_token = repo_dict.get("oauth_token")
    if oauth_token:
        repo_url = repo_url.replace("https://", f"https://oauth2:{oauth_token}@")
    git_clone_cmd = f"git clone --depth 1 {repo_url}"
    node.exec_command(
        cmd=f"test -e {final_repo_path} || (cd {path_to_clone} ; {git_clone_cmd})"
    )


def calculate_available_storage(node):
    """
    Calculate maximum storage that is available to be used.
    It is the amount of data that can be used before the first OSD becomes full.
    This is implicitly divided by replication factor or erasure code

    Ceph uses below given formula to calculate MAX AVAIL value :
    [min(osd.avail for osd in OSD_up) - ( min(osd.avail for osd in OSD_up).total_size * (1 - mon_osd_full_ratio)) ]
      * len(osd.avail for osd in OSD_up) /pool.size()
    min(osd.avail for osd in OSD_up) : Minimum space left in an OSD in up set in pool crush ruleset.
      your usage is bounded by osd.X.
    len(osd.avail for osd in OSD_up) : Number of OSDs in UP set in pool crush ruleset
    pool.size() : pool replication size
    refer https://access.redhat.com/solutions/2273951

    Args:
        node: node on which ceph commands are executed

    Returns:
        Max available space in bytes
    """
    import json

    log.info("Fetching maximum available storage")
    out, err = node.exec_command(cmd="sudo radosgw-admin zone get --format json")
    out = json.loads(out)
    zone_name = out["name"]
    rgw_bucket_data_pool = f"{zone_name}.rgw.buckets.data"
    out, err = node.exec_command(cmd="sudo ceph df --format json")
    if rgw_bucket_data_pool not in out:
        log.info(
            f"{rgw_bucket_data_pool} doesn't exist, so creating it and enabling rgw application"
        )
        node.exec_command(cmd=f"sudo ceph osd pool create {rgw_bucket_data_pool}")
        time.sleep(10)
        node.exec_command(
            cmd=f"sudo ceph osd pool application enable {rgw_bucket_data_pool} rgw"
        )
        time.sleep(10)
        out, err = node.exec_command(cmd="sudo ceph df --format json")
    ceph_df_json = json.loads(out)
    for pool in ceph_df_json["pools"]:
        if pool["name"] == rgw_bucket_data_pool:
            return pool["stats"]["max_avail"]
    raise Exception(f"{rgw_bucket_data_pool} not found")


def get_utilized_space(node, pool_name=None):
    """
    Returns actual number of bytes used up in the pool. This is without replicated space

    Args:
        node: node on which ceph commands are executed
        pool_name: number of

    Returns:
        actual number of bytes used up in the pool
    """
    import json

    log.info("Fetching number of bytes used up in the pool")
    if pool_name is None:
        out, err = node.exec_command(cmd="sudo radosgw-admin zone get --format json")
        out = json.loads(out)
        zone_name = out["name"]
        pool_name = f"{zone_name}.rgw.buckets.data"
    out, err = node.exec_command(cmd="sudo ceph df --format json")
    ceph_df_json = json.loads(out)
    for pool in ceph_df_json["pools"]:
        if pool["name"] == pool_name:
            return pool["stats"]["stored"]
    raise Exception(f"{pool_name} not found")


def perform_env_setup(config, node, ceph_cluster):
    config["git-url"] = config.get(
        "git-url", "https://github.com/red-hat-storage/ceph-qe-scripts.git"
    )
    config["test_folder"] = config.get("test_folder", "rgw-tests")
    test_folder_path = f"~/{config['test_folder']}"
    pip_cmd = "venv/bin/pip"
    node.exec_command(cmd=f'sudo rm -rf {config["test_folder"]}')
    node.exec_command(cmd=f"sudo mkdir {config['test_folder']}")
    clone_the_repo(config, node, test_folder_path)

    setup_cluster_access(ceph_cluster, node)
    node.exec_command(
        sudo=True, cmd="yum install -y ceph-common --nogpgcheck", check_ec=False
    )

    out, err = node.exec_command(cmd="ls -l venv", check_ec=False)

    if not out:
        node.exec_command(
            cmd="yum install python3 -y --nogpgcheck", check_ec=False, sudo=True
        )
        node.exec_command(cmd="python3 -m venv venv")
        node.exec_command(cmd=f"{pip_cmd} install --upgrade pip")

        node.exec_command(
            cmd=f"{pip_cmd} install "
            + f"-r {config['test_folder']}/ceph-qe-scripts/rgw/requirements.txt"
        )


def run_mkfs(**kw):
    """Create fs on a raw device using mkfs.

    Args:
        type: ext4/xfs
        device_name: name of the device on which fs needs to be created.
    """

    long_running = kw.get("long_running", True)
    cmd = f"mkfs -t {kw.get('type', 'xfs')} {kw.get('device_name')}"

    return kw["client_node"].exec_command(cmd=cmd, long_running=long_running, sudo=True)


def run_fio(**fio_args):
    """Run IO using fio tool on given target.

    Args:
        device_name: Target device
        filename: <path>/<file_name> or <path>
                  if only directory is given, then a file with name "file"
                  will be created and data written into it.
        rbdname: rbd image name
        pool: name of rbd image pool
        runtime: fio runtime
        long_running(bool): True for long running required
        client_node: node where fio needs to be run
        size: 'size' for file size/io size
        cmd_timeout: command timeout in seconds eg., 'notimeout' | 1200
        no_run_time: None | no_runtime
        extra_args: optional string appended verbatim to the fio command
    Prerequisite: fio package must have been installed on the client node.
    One of device_name, filename, (rbdname,pool) is required.
    """
    log.debug(f"Config Received for fio: {fio_args}")
    cmd_args = {}
    if fio_args.get("filename"):
        file_name = fio_args["filename"]
        if os.path.isdir(file_name):
            file_name = f"{file_name}/file"
        cmd_args.update({"filename": file_name})

    elif fio_args.get("device_name"):
        cmd_args.update({"ioengine": "libaio", "filename": fio_args["device_name"]})

    else:
        cmd_args.update(
            {
                "ioengine": "rbd",
                "rbdname": fio_args["image_name"],
                "pool": fio_args["pool_name"],
            }
        )

    if fio_args.get("size"):
        cmd_args.update({"size": fio_args.get("size", "100M")})

    run_time = fio_args.get("run_time")

    # Take default runtime only when size is not specified
    # if size is mentioned then IOs should run till required size is filled
    if not run_time and not fio_args.get("size"):
        run_time = 120

    if run_time == "no_runtime":
        log.info("No runtime provided.")
    elif run_time:
        cmd_args.update({"runtime": run_time, "time_based": True})
        # fio requires --size with --time_based so it knows the working set;
        # without it fio writes indefinitely and never honours --runtime.
        if not cmd_args.get("size"):
            cmd_args["size"] = "100%"

    if fio_args.get("rwmixread"):
        cmd_args.update({"rwmixread": fio_args["rwmixread"]})
    if fio_args.get("direct"):
        cmd_args.update({"direct": fio_args["direct"]})
    if fio_args.get("invalidate"):
        cmd_args.update({"invalidate": fio_args["invalidate"]})

    # add verify and verify_fatal for data corruption test
    # e.g verify="crc32", verify_fatal=1
    if fio_args.get("verify"):
        cmd_args.update({"verify": fio_args["verify"]})

    if fio_args.get("verify_fatal"):
        cmd_args.update({"verify_fatal": fio_args["verify_fatal"]})

    cmd_args.update(
        {
            "name": fio_args.get("test_name", "test-1"),
            "numjobs": fio_args.get("num_jobs", "1"),
            "rw": fio_args.get("io_type", "write"),
            "iodepth": fio_args.get("iodepth", "8"),
            "group_reporting": True,
            "bs": fio_args.get("bs", "4k"),
        }
    )
    if fio_args.get("fsync"):
        cmd_args["fsync"] = fio_args["fsync"]

    output_fmt = fio_args.get("output_format")
    if output_fmt:
        fio_file = f"{cmd_args['name']}_{output_fmt}"
        if fio_args.get("output_dir"):
            fio_file = f"{fio_args['output_dir']}/{fio_file}"
        cmd_args.update({"output-format": output_fmt, "output": fio_file})

    if fio_args.get("output"):
        cmd_args.update({"output": True})
    # Execute FIO
    exec_args = {
        "cmd": f"fio {config_dict_to_string(cmd_args)}",
        "long_running": fio_args.get("long_running", False),
        "sudo": True,
        "verbose": fio_args.get("verbose", False),
    }
    # config_dict_to_string emits "--key value", so pass extra_args when the
    # command must contain an exact token such as --direct=1.
    if fio_args.get("extra_args"):
        exec_args["cmd"] = f"{exec_args['cmd']} {fio_args['extra_args']}"

    if fio_args.get("get_time_taken"):
        exec_args["cmd"] = f"time {exec_args['cmd']}"
    if fio_args.get("cmd_timeout"):
        exec_args.update({"timeout": fio_args["cmd_timeout"]})

    out = fio_args["client_node"].exec_command(**exec_args)
    if output_fmt:
        return cmd_args["output"]
    return out


def fetch_image_tag(rhbuild):
    """Retrieves image tag from magna002.ceph.redhat.com.

    Args:
        rhbuild: build section to be fetched)
    Returns:
        image-tag
    """
    try:
        recipe_url = get_cephci_config().get("build-url", magna_rhcs_artifacts)
        filename = f"RHCEPH-{rhbuild}.yaml"
        url = f"{recipe_url}{filename}"
        data = requests.get(url, verify=False)
        yml_data = yaml.safe_load(data.text)
        if "rc" in yml_data.keys():
            container_image = yml_data["latest"]["repository"]
            image_tag = container_image.split(":")[-1]
            return image_tag
        raise TestSetupFailure("Not a live testing")
    except Exception as e:
        raise TestSetupFailure(f"Could not fetch image tag : {e}")


def fetch_build_version(rhbuild, version, upstream_build=None, ibm_build=None):
    """Retrieves ceph-version from the manifest artifacts
    for a particular build

        Args:
            rhbuild: downstream ceph version | 8.1, 7.1-rhel-9, 6.1
            version: build section to be fetched | 'latest', z1, z2, z3
            ibm_build: flag to fetch IBM build detail
        Returns:
            ceph-version from recipe file
            e.g. - 19.2.1-230 | 18.2.1-340
    """
    log.warning(
        "[Deprecated] This method is deprecated in favor of CephTestManifest object."
    )

    datacenter: str = get_cephci_config().get("datacenter", "default")
    if datacenter == "redhat":
        datacenter = "default"

    product: str = "redhat"
    if ibm_build:
        product = "ibm"

    if upstream_build:
        product = "ceph"

    ceph_version: str = rhbuild.split("-", 1)[0]

    build_details: dict[str, Any] = get_build_details(product, ceph_version, version)

    return build_details["version"]


def validate_conf(conf):
    """
    Validates the global conf by checking unique ID for nodes.

    Rules:
    1. If id is provided, then it will take the highest precedence.
    2. If id not provided, then framework will add the node IDs based on its appearance index.

    Note : ID should not follow node{i} which will conflict with the dynamic ID generator. like node1,node2..etc
    """
    log.info("Validate global configuration file")
    for cluster in conf.get("globals"):
        nodes = cluster.get("ceph-cluster").get("nodes", [])
        if not nodes:
            nodes_id = []
            ceph_cluster = cluster.get("ceph-cluster")
            for node in sorted(ceph_cluster.keys()):
                if not node.startswith("node"):
                    continue
                nodes_id.append(ceph_cluster[node].get("id") or f"{node}")
        else:
            nodes_id = [
                node.get("id") or f"node{idx+1}" for idx, node in enumerate(nodes)
            ]
        log.info(f"List of Node IDs : {nodes_id}")
        if not (len(nodes_id) == len(set(nodes_id))):
            raise TestSetupFailure(
                f"Nodes does not have Unique Identifiers, "
                f"Please set the unique node Ids in global conf {validate_conf.__doc__}"
            )


def get_storage_stats(client, pool_name=None):
    """
    Gets the storage stats for ceph cluster and pools
    if pool_name is specified then it will return stats of the pool alone
    Cluster sample Stats:
    "stats": {
                "total_bytes": 227010009890816,
                "total_avail_bytes": 202728810860544,
                "total_used_bytes": 24281199030272,
                "total_used_raw_bytes": 24281199030272,
                "total_used_raw_ratio": 0.10696091502904892,
                "num_osds": 106,
                "num_per_pool_osds": 99,
                "num_per_pool_omap_osds": 99
        }
        Pool Sample Stats:
        "stats": {
                        "stored": 17594970,
                        "objects": 87,
                        "kb_used": 17183,
                        "bytes_used": 17594970,
                        "percent_used": 1.3443361979170732e-07,
                        "max_avail": 43627401183232
                }
    """
    out, rc = client.exec_command(sudo=True, cmd="ceph df -f json")
    df = json.loads(out)
    if pool_name:
        for pool in df.get("pools"):
            if pool_name == pool.get("name"):
                return pool.get("stats")
    return df.get("stats")


def convert_bytes(total, unit):
    """
    Converts the bytes to specified units
    agrs:
     total : bytes
     unit : mb,gb,tb
    """
    unit_dict = {"mb": 2, "gb": 3, "tb": 4}
    return round(total / pow(1024, unit_dict.get(unit)))


def get_smallfile_config(client, percentage, pool_name):
    cluster_stats = get_storage_stats(client)
    total_size_in_gb = convert_bytes(cluster_stats.get("total_bytes"), "gb")
    out, rc = client.exec_command(
        sudo=True, cmd=f"ceph osd pool get {pool_name} size -f json"
    )
    pool = json.loads(out)
    pool_size = pool.get("size")
    total_space_to_fill = total_size_in_gb * 0.01 * (percentage / pool_size)
    if total_space_to_fill > 10:
        return {
            "file_size": 1024,
            "threads": 10,
            "files": 1024,
            "iterations": round(total_space_to_fill / 10),
        }
    return {"file_size": 1024, "threads": total_space_to_fill, "files": 1024}


def validate_image(conf, cloud_type):
    """Validate the global conf for image_name.

    This module validates the global conf, by checking if the user has provided image-name.
    If image-name key is provided, then it should have the specific image specified along with it.

    Note:
        for psi based, "openstack" is the key, followed by required image name, similarly, "ibmc" for ibmc env.
        This check is required with the introduction of multi-version ceph clients.

    Args:
        conf (dict): cluster global configuration provided
        cloud_type (str): underlying deployment infrastructure used

    example::
      node7:
        image-name:
          openstack: RHEL-8.6.0-x86_64-ga-latest
          ibmc: rhel-86-server-released
    """
    log.info("Validate global configuration file")
    if cloud_type == "baremetal":
        return
    for cluster in conf.get("globals"):
        nodes = cluster.get("ceph-cluster")
        for node in nodes.keys():
            if "node" in node:
                attrs = nodes[node].get("image-name")
                if attrs:
                    log.info(f"Image attributes provided for node {node} : {attrs} ")
                    if cloud_type not in attrs.keys():
                        raise TestSetupFailure(
                            f"Node {node} has image-name provided , but no corresponding image given for {cloud_type} "
                            f"Please set the {cloud_type}:image in global conf {validate_image.__doc__}"
                        )


def save_client_config_keyring(**kw):
    """
    retrieve a user, key, and capabilities and then save the user to a client keyring file

    Args:
        client_node: node where command needs to be run
        client_id: id of client which configuration need to save
        **kw: Any other optional arguement

    Returns:
        exec_cmd response
    """
    return kw["client_node"].exec_command(
        cmd=f"sudo ceph auth get {kw['client_id']} -o /etc/ceph/ceph.{kw['client_id']}.keyring"
    )


def get_sync_status(node):
    log.info("getting sync status")
    out, err = node.exec_command(cmd="sudo radosgw-admin sync status")
    log.info(out)
    return out


def get_bucket_sync_status(node, bucket_name):
    log.info("getting bucket sync status")
    out, err = node.exec_command(
        cmd=f"sudo radosgw-admin bucket sync status --bucket={bucket_name}"
    )
    log.info(out)
    return out


def get_ceph_version_from_cluster(client):
    """
    Retrieve the Ceph version installed on a cluster using the provided client.

    Args:
        client : An instance of the client used for executing commands.

    Returns:
        str or None: The Ceph version if installed, or None if Ceph is not installed.

    Raises:
        ValueError: If the JSON output does not contain the expected version information.
    """
    out, rc = client.exec_command(
        sudo=True,
        cmd="ceph version -f json",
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


def get_ceph_version_from_repo(client, config):
    """
    Install Ceph and retrieve the version from the specified repository.

    Args:
        client (YourClientType): An instance of the client used for executing commands.
        config (dict): Configuration parameters including 'rhbuild', 'base_url', and 'env_type'.

    Returns:
        str: The Ceph version retrieved from the repository.

    Raises:
        RuntimeError: If mandatory parameters are missing or the platform is unsupported.
    """
    podman_run = "podman run -it --rm"
    rhel8_ubi_image = "registry.access.redhat.com/ubi8/ubi"
    rhel9_ubi_image = "registry.access.redhat.com/ubi9/ubi"
    exec_cmd = "sh -c"
    yum_add_repo = "dnf config-manager --add-repo"
    curl_add_repo = "curl -L -o /etc/yum.repos.d/upstream.repo"
    ibm_license = (
        "yum install --nogpgcheck -y ibm-storage-ceph-license && "
        "touch /usr/share/ibm-storage-ceph-license/accept"
    )
    install_ceph_common = "yum install ceph-common -q --nogpgcheck -y"

    # Define command arguments
    cmd_args = [podman_run]

    # Get rhel version
    platform = config.get("rhbuild")
    if not platform:
        raise RuntimeError("Mandatory parameter 'platform' does not exist")
    elif "rhel-9" in platform:
        cmd_args.append(rhel9_ubi_image)
    elif "rhel-8" in platform:
        cmd_args.append(rhel8_ubi_image)
    else:
        raise RuntimeError(f"Unsupported platform '{platform}'")

    # Get ceph repo
    rhs_ceph_repo = config.get("base_url")
    if not rhs_ceph_repo:
        raise RuntimeError("rhs_ceph_repo does not exist")

    # Check for rhs ceph repo
    env_type = config.get("env_type", "RH")

    # Check for Redhat build
    if env_type == "RH" and not rhs_ceph_repo.endswith(".repo"):
        rhs_ceph_repo += "/compose/Tools/x86_64/os"

    if env_type.lower() == "upstream":
        yum_cmd_args = [f"{curl_add_repo} {rhs_ceph_repo}"]
    else:
        yum_cmd_args = [f"{yum_add_repo} {rhs_ceph_repo}"]

    # Check for IBM build
    if env_type == "IBM":
        yum_cmd_args.append(ibm_license)

    # Add install package command
    yum_cmd_args.append(install_ceph_common)

    # Get package install command
    yum_cmd_args = " && ".join(yum_cmd_args)

    # Get final command
    cmd_args.extend([exec_cmd, f'"{yum_cmd_args}"'])
    cmd_args = " ".join(cmd_args)
    out, rc = client.exec_command(
        sudo=True,
        cmd=f"{cmd_args}",
        check_ec=False,
    )
    log.info(out)
    build_match = re.search(r"ceph-common-\d+:(\d+\.\d+\.\d+-\d+.el\dcp).*", out)
    if not build_match:
        raise RuntimeError(f"Failed to get ceph version from url {rhs_ceph_repo}")
    ceph_version = build_match.group(1)
    return ceph_version


def find_free_port(host):
    find_port = """
import socket
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind((\'localhost\', {PORT_NUMBER}))
try:
    _, port = s.getsockname()
except:
    port = None
finally:
    s.close()
print(port)
"""
    for port in range(6000, 10000):
        out, _ = host.exec_command(
            cmd=f'python3 -c "{find_port.format(PORT_NUMBER=port)}"',
            sudo=True,
        )
        if not out or out == "None":
            continue
        return out.strip()


def log_json_dump(data):
    return json.dumps(data, indent=4)


def get_registry_info(registry):
    """Get registry entry from the host-keyed ``registries`` section.

    Args:
        registry: Registry hostname (e.g. ``cp.icr.io``, ``preprod.icr.io``).

    Returns:
        dict with at least username/password (``user`` is accepted as an alias
        for ``username``). Optional keys: ``product``, ``production``.

    Raises:
        KeyError: when ``registries`` is missing or ``registry`` is not listed.
    """
    if not registry:
        raise KeyError("Registry host is required")
    try:
        regs = get_cephci_config()["registries"]
        info = regs[registry]
    except KeyError:
        raise KeyError(
            f"CephCI configuration has no registries entry for {registry!r}. "
            "Add it under the top-level 'registries:' section in ~/.cephci.yaml."
        )
    if not isinstance(info, dict):
        raise KeyError(f"Invalid registries entry for {registry!r}")
    # Normalize user/username from template variants
    username = info.get("username") or info.get("user")
    password = info.get("password")
    if not username or not password:
        raise KeyError(
            f"registries[{registry!r}] must include username/user and password"
        )
    normalized = dict(info)
    normalized["username"] = username
    normalized["password"] = password
    return normalized


# sha256 content digest (with or without algorithm prefix)
_IMAGE_DIGEST_RE = re.compile(r"^(?:sha256:)?([0-9a-f]{64})$")
# Mistyped digest used as a tag: repo:64hex or repo:sha256:64hex
_TAGGED_DIGEST_RE = re.compile(r"^(?P<name>.+?)(?::sha256:|:)(?P<digest>[0-9a-f]{64})$")


def is_image_digest(value):
    """Return True if value is a bare or sha256-prefixed content digest."""
    if not value or not isinstance(value, str):
        return False
    return bool(_IMAGE_DIGEST_RE.fullmatch(value.strip()))


def compose_container_image(registry, image, tag):
    """Build a pullable image ref from registry/image/tag parts.

    Digest tags (64-char hex or ``sha256:<hex>``) use ``@sha256:`` so Quay
    digest-only publishes work. Normal tags (``latest``, ``8-178``, etc.)
    keep the ``:`` separator.
    """
    registry = (registry or "").rstrip("/")
    image = (image or "").lstrip("/")
    tag = (tag or "").strip()
    if is_image_digest(tag):
        digest = tag if tag.startswith("sha256:") else f"sha256:{tag}"
        return f"{registry}/{image}@{digest}"
    return f"{registry}/{image}:{tag}"


def normalize_container_image(ref):
    """Rewrite ``repo:<64-hex>`` to ``repo@sha256:<64-hex>``.

    Leaves real tags and already-correct ``@sha256:`` refs unchanged so IBM
    tag-based images (e.g. ``:8-178``) and RH CDN tags keep working.
    """
    if not ref or not isinstance(ref, str):
        return ref
    ref = ref.strip()
    if "@sha256:" in ref:
        return ref
    match = _TAGGED_DIGEST_RE.fullmatch(ref)
    if not match:
        return ref
    return f"{match.group('name')}@sha256:{match.group('digest')}"


def split_container_image(ref):
    """Split an image ref into ``(registry, path, tag_or_digest)``.

    Digests are returned as ``sha256:<hex>``. Tag-style digests are normalized
    first. Returns ``(None, None, None)`` for empty input.
    """
    ref = normalize_container_image(ref)
    if not ref:
        return None, None, None

    registry, _, rest = ref.partition("/")
    if not rest:
        return registry, None, None

    if "@sha256:" in rest:
        path, _, digest = rest.partition("@")
        return registry, path, digest

    if ":" in rest:
        path, _, tag = rest.rpartition(":")
        return registry, path, tag

    return registry, rest, None


def registry_host_from_image(image):
    """Return registry host from a container image reference."""
    if not image or not isinstance(image, str):
        return None
    host = image.split("/")[0]
    return host or None


def resolve_registry_host(
    overrides=None, image=None, explicit=None, key="bootstrap-registry"
):
    """
    Resolve which registry host to authenticate against.

    Preference: ``explicit`` > ``overrides[key]`` > image hostname.
    """
    if explicit:
        return explicit
    overrides = overrides or {}
    if isinstance(overrides, dict) and overrides.get(key):
        return overrides[key]
    return registry_host_from_image(image)


def resolve_registry_login(registry_host):
    """
    Resolve cephadm/podman login args for a registry host.

    Returns:
        dict: registry-url, registry-username, registry-password
    """
    info = get_registry_info(registry_host)
    return {
        "registry-url": registry_host,
        "registry-username": info["username"],
        "registry-password": info["password"],
    }


def is_unsecured_registry(test_data):
    """
    Returns a boolean based on custom config values set for 'insecure-registry' and 'ibm-build'

    Args:
        test_data (dict): The test data containing configuration.

    Returns:
        bool: if build is RH and 'insecure-registry' is set to True  function returns True else returns False.
    """

    if "custom-config" in test_data and isinstance(test_data["custom-config"], list):
        ibm_build_value = None
        insecure_registry_value = False  # Default to False if not found

        for config in test_data["custom-config"]:
            key, value = config.split("=")

            # Check for the 'ibm-build' key
            if key == "ibm-build":
                ibm_build_value = value.strip().lower() in ("true", "yes")

            # Check for the 'insecure-registry' key
            if key == "insecure-registry":
                insecure_registry_value = value.strip().lower() in ("true", "yes")

        # If 'ibm-build' is not set or False and 'insecure-registry' is True, return True
        if ibm_build_value is None or not ibm_build_value:
            return insecure_registry_value  # Return boolean value for insecure-registry

    return False  # Default return value if conditions are not met


def restart_rgw_and_wait(rgw_node, rgw_service_name):
    """
    Restart the given RGW service and wait until all daemons are running.
    """
    log.info(f"Restarting RGW service: {rgw_service_name}")
    rgw_node.exec_command(sudo=True, cmd=f"ceph orch restart {rgw_service_name}")
    time.sleep(0.5)

    out, _ = rgw_node.exec_command(
        sudo=True, cmd="ceph orch ls --service_type=rgw --format json-pretty"
    )
    rgw_serv = json.loads(out)

    if int(rgw_serv[0]["status"]["running"]) != int(rgw_serv[0]["status"]["size"]):
        for retry_count in range(12):
            time.sleep(5)
            out, _ = rgw_node.exec_command(
                sudo=True, cmd="ceph orch ls --service_type=rgw --format json-pretty"
            )
            re_rgw_serv = json.loads(out)
            if int(re_rgw_serv[0]["status"]["running"]) != int(
                re_rgw_serv[0]["status"]["size"]
            ):
                log.debug("wait for 5 sec until all daemon are up and running")
            else:
                log.debug("RGW daemons are up and running")
                break
    else:
        log.info("RGW daemons are up and running")


def setup_gklm_prereq(ceph_cluster, cloud_type):
    """Setup GKLM auth certs on RGW nodes, remount, and set sse-kms-kmip ceph config.

    Legacy path for a *pre-existing* lab GKLM (certs + endpoint files from rgw_configs).

    Preferred for new runs: install GKLM as a podman container from
    ceph-qe-scripts (``reusables/gklm.py`` / ``test_sse_s3_kms_with_vault.py``),
    which also remounts ``/usr/local/gklm`` into RGW. Suites should set
    ``git_clone_configs_repo: true`` so ``IGKLM_5.1_F_CNTR_LNX.tar`` is present,
    and should *not* need this helper when using on-the-fly container install.
    """
    log.info(
        "setting up GKLM prerequisites (legacy external GKLM); "
        "prefer ceph-qe-scripts GKLM container install when available"
    )
    rgw_nodes = ceph_cluster.get_ceph_objects("rgw")
    gklm_auth_cert_path_remote = f"{GKLM_HOME}/rgwselfsigned.cert"
    gklm_auth_key_path_remote = f"{GKLM_HOME}/rgwselfsigned.key"
    cp_cert_cmd = (
        f"cp {GKLM_CONFIGS_DIR}/rgwselfsigned.cert {gklm_auth_cert_path_remote}"
    )
    cp_key_cmd = f"cp {GKLM_CONFIGS_DIR}/rgwselfsigned.key {gklm_auth_key_path_remote}"
    endpoint_files = {
        "openstack": f"{GKLM_CONFIGS_DIR}/gklm_endpoint_openstack",
        "ibmc": f"{GKLM_CONFIGS_DIR}/gklm_endpoint_ibmc",
    }
    if cloud_type not in endpoint_files:
        raise GKLMSetupError(
            f"unsupported cloud_type {cloud_type!r} for GKLM tests; "
            "expected openstack or ibmc"
        )
    endpoint_file = endpoint_files[cloud_type]

    for rgw_node_obj in rgw_nodes:
        rgw_node = rgw_node_obj.node
        log.info(f"setting up auth certs on node {rgw_node.ip_address}")
        rgw_node.exec_command(sudo=True, cmd=f"mkdir -p {GKLM_HOME}")
        log.info(
            f"copying GKLM cert/key from configs repo to {GKLM_HOME} on node "
            f"{rgw_node.ip_address}"
        )
        rgw_node.exec_command(sudo=True, cmd=f"{cp_cert_cmd} && {cp_key_cmd}")

    gklm_endpoint, _ = rgw_nodes[0].node.exec_command(cmd=f"cat {endpoint_file}")
    gklm_endpoint = gklm_endpoint.strip()
    if not gklm_endpoint:
        raise GKLMSetupError(
            f"GKLM endpoint not found in {endpoint_file} on node "
            f"{rgw_nodes[0].node.ip_address}"
        )

    # set ceph configs for kmip
    client_node = ceph_cluster.get_ceph_object("client").node
    client_node.exec_command(
        sudo=True, cmd="ceph config set client.rgw rgw_crypt_require_ssl false"
    )
    client_node.exec_command(
        sudo=True, cmd="ceph config set client.rgw rgw_crypt_s3_kms_backend kmip"
    )
    client_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.rgw rgw_crypt_kmip_client_cert {gklm_auth_cert_path_remote}",
    )
    client_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.rgw rgw_crypt_kmip_client_key {gklm_auth_key_path_remote}",
    )
    client_node.exec_command(
        sudo=True,
        cmd=f"ceph config set client.rgw rgw_crypt_kmip_addr {gklm_endpoint}:5696",
    )

    # redeploy rgw to mount gklm certs path to rgw container
    client_node.exec_command(
        sudo=True, cmd="ceph orch ls --service-type rgw --export > /root/rgw_spec.yaml"
    )
    out, _ = client_node.exec_command(sudo=True, cmd="cat /root/rgw_spec.yaml")
    log.info(out)
    client_node.exec_command(
        sudo=True,
        cmd="grep -q 'extra_container_args:\n - \"-v /usr/local/gklm:/usr/local/gklm\"' /root/rgw_spec.yaml"
        + " || echo '\nextra_container_args:\n - \"-v /usr/local/gklm:/usr/local/gklm\"' >> /root/rgw_spec.yaml",
    )
    out, _ = client_node.exec_command(sudo=True, cmd="cat /root/rgw_spec.yaml")
    log.info(out)
    client_node.exec_command(sudo=True, cmd="ceph orch apply -i /root/rgw_spec.yaml")
    log.info("sleeping for 20 seconds")
    time.sleep(20)


def extract_version(text: str) -> str:
    """
    Extract the first valid version token from a text string.

    Args:
        text: Command output string containing a version value.

    Returns:
        First token that parses as a packaging.version ``Version``; empty string if none.
        e.g. 9.9.1.0 or 9.9.2.0
    """
    log.debug("Extracting version token from text: %s", text)

    for token in text.split():
        try:
            Version(token)
            _msg = f"Extracted version token: {token}"
            log.debug(_msg)
            return token
        except InvalidVersion:
            continue
    log.warning("No valid version token found in text: %s", text)
    return ""


def extract_ceph_version(text: str) -> str:
    """
    Extract 'ceph' version from a text string.
    Args:
        text: Command output string containing a version value.

    Returns:
        19.2.1 or 20.2.1
    """
    match = re.search(r"\d+\.\d+\.\d+", text)

    return match.group() if match else ""


def copy_file_from_node_to_node(src_file, src_node, dest_node, dest_file):
    """
    Copies file from one node to another node

    :param src_file: filename to be copied
    :param src_node: node to be copied from
    :param dest_node: node to copied to
    :param dest_file: destination filename

    """
    log.info(f"copying {src_file} from {src_node.ip_address} to {dest_node.ip_address}")
    src_file_obj = read_file_from_node(src_file, src_node)
    write_file_to_node(src_file_obj, dest_file, dest_node)


def read_file_from_node(file_name, node):
    """
    read file_name from node and returns
    remote_file object

    :param file_name: file_name to read
    :param node: ceph node
    :return: remote file object
    """

    log.info(f"reading {file_name} from {node.ip_address}")
    try:
        file_obj = node.remote_file(
            sudo=True, file_name=file_name, file_mode="r"
        ).read()

        return file_obj

    except FileNotFoundError:
        raise FileNotFoundError(f"file to read is missing here: {file_name}")


def write_file_to_node(file_obj, file_name, node):
    """
    write to file from ceph node using remote_file obj
    :param file_obj: remote_file object
    :param file_name: destination file name
    :param node: ceph node to write

    """

    log.info(f"write to {file_name} in node: {node.ip_address}")
    dest_file_obj = node.remote_file(sudo=True, file_name=file_name, file_mode="w")
    dest_file_obj.write(file_obj)
    dest_file_obj.flush()


# --- --source-image support ------------------------------------------------

_DNS1123_LABEL = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")

SOURCE_IMAGE_CONFLICT_FLAGS = (
    "--rhs-ceph-repo",
    "--docker-registry",
    "--docker-image",
    "--docker-tag",
    "--upstream-build",
    "--product",
)


def validate_source_image(image: str) -> None:
    """Reject values that are not an https .qcow2/.iso URL or datasource://ns/name."""
    if not image or not isinstance(image, str):
        raise RuntimeError("--source-image value must be a non-empty string")

    if image.startswith("https://"):
        parsed = urlparse(image)
        if parsed.username or parsed.password:
            raise RuntimeError(
                "--source-image https URL must not include a username or password"
            )
        if not parsed.netloc:
            raise RuntimeError(f"--source-image https URL missing host: {image}")
        path = (parsed.path or "").lower()
        if not path.endswith((".qcow2", ".iso")):
            raise RuntimeError(
                f"--source-image https URL must end with .qcow2 or .iso: {image}"
            )
        return

    if image.startswith("http://"):
        raise RuntimeError(
            f"--source-image requires https:// (plain http:// is not allowed): {image}"
        )

    if image.startswith("datasource://"):
        rest = image[len("datasource://") :]
        parts = rest.split("/")
        if len(parts) != 2 or not parts[0] or not parts[1]:
            raise RuntimeError(
                f"--source-image datasource must be datasource://<namespace>/<name>: {image}"
            )
        for label, part in (("namespace", parts[0]), ("name", parts[1])):
            if len(part) > 63 or not _DNS1123_LABEL.match(part):
                raise RuntimeError(
                    f"--source-image datasource {label} is not a valid DNS-1123 label: {part!r}"
                )
        return

    raise RuntimeError(
        f"--source-image must be an https:// .qcow2/.iso URL or datasource://<namespace>/<name>: {image}"
    )


def check_source_image_options(
    source_image: str, cloud_type: str, args: dict, argv: list
) -> None:
    """Reject --source-image combined with the build-selection options.

    Args:
        source_image: the --source-image value.
        cloud_type: the resolved --cloud value.
        args: the parsed docopt arguments.
        argv: the raw CLI arguments, excluding the program name.

    Raises:
        RuntimeError: if the cloud is unsupported, a conflicting option is
            given, or the image value is malformed.
    """
    if cloud_type != "ocpvirt":
        raise RuntimeError("--source-image requires --cloud ocpvirt")

    conflicts = [flag for flag in SOURCE_IMAGE_CONFLICT_FLAGS if args.get(flag)]

    # --build carries a docopt default, so only an explicit CLI value conflicts.
    if any(arg == "--build" or arg.startswith("--build=") for arg in argv):
        conflicts.append("--build")

    if conflicts:
        raise RuntimeError(
            f"--source-image is mutually exclusive with {', '.join(conflicts)}"
        )

    validate_source_image(source_image)


def apply_image_name(inventory: dict, image: str) -> None:
    """Set instance.create.image-name and override any node-level image-name."""
    # An empty inventory still has to receive the image; only a missing one
    # is skipped.
    if inventory is None:
        return
    create = inventory.setdefault("instance", {}).setdefault("create", {})
    create["image-name"] = image
    _override_node_images(inventory, image)


def override_cluster_image(ceph_cluster: dict, image: str) -> None:
    """Override the ceph-cluster level image-name along with the nodeN ones.

    create_ocpvirt_ceph_nodes resolves the image as
    ``ceph_cluster["image-name"] or inv_create["image-name"]``, so a cluster
    level key takes precedence over the rewritten inventory and would silently
    win over --source-image. It is only replaced when already present; when
    absent the inventory value applies, and that is set by apply_image_name.
    """
    if not ceph_cluster:
        return

    if "image-name" in ceph_cluster:
        current = ceph_cluster["image-name"]
        if isinstance(current, dict):
            current["ocpvirt"] = image
        else:
            ceph_cluster["image-name"] = image
        log.info("Applied --source-image to ceph-cluster image-name")

    _override_node_images(ceph_cluster, image)


def _override_node_images(mapping: dict, image: str) -> None:
    """Replace nodeN image-name so it cannot override --source-image."""
    if not mapping:
        return
    for key, node in mapping.items():
        if not (
            isinstance(key, str)
            and key.startswith("node")
            and key[4:].isdigit()
            and isinstance(node, dict)
            and "image-name" in node
        ):
            continue
        current = node["image-name"]
        if isinstance(current, dict):
            current["ocpvirt"] = image
        else:
            node["image-name"] = image
        log.info("Applied --source-image to %s image-name", key)


def persist_cluster_inventories(
    conf: dict,
    run_dir: str,
    mutators: list = None,
    source_image: str = None,
) -> None:
    """Persist inventory mutations and repoint the conf at the rewritten copies.

    Node creation reloads the cluster inventory from disk, so --source-image
    and --ssh-pub-key cannot mutate it in memory. Every mutation is applied in
    a single pass; rewriting in two passes would read back the first copy and
    nest it.

    Args:
        conf: the parsed global conf.
        run_dir: directory the rewritten inventories are written to.
        mutators: callables taking the loaded inventory dict, applied in order.
        source_image: the --source-image value, when given.
    """
    mutators = list(mutators or [])
    if source_image:
        mutators.insert(0, lambda inv: apply_image_name(inv, source_image))

    if not mutators:
        return

    for idx, cluster in enumerate(conf.get("globals") or []):
        ceph_cluster = cluster.get("ceph-cluster") or {}

        if source_image:
            override_cluster_image(ceph_cluster, source_image)

        cluster_inventory_path = ceph_cluster.get("inventory")
        if not cluster_inventory_path:
            continue

        cluster_inventory_path = os.path.abspath(cluster_inventory_path)
        with open(cluster_inventory_path, "r") as inv_fh:
            cluster_inventory = yaml.safe_load(inv_fh) or {}

        for mutate in mutators:
            mutate(cluster_inventory)

        # Keyed on the cluster index: two clusters whose inventory paths share
        # a basename would otherwise clobber each other's copy.
        updated_path = os.path.join(
            run_dir, f"inventory-{idx}-{os.path.basename(cluster_inventory_path)}"
        )
        with open(updated_path, "w") as updated_fh:
            yaml.safe_dump(cluster_inventory, updated_fh, sort_keys=False)

        cluster["ceph-cluster"]["inventory"] = updated_path
        log.info("Updated cluster inventory: %s", updated_path)
