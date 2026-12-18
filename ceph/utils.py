import datetime
import json
import os
import random
import re
import time
import traceback
from json import loads
from pathlib import Path
from time import mktime, sleep
from typing import Tuple
from urllib.parse import parse_qs, urlparse

import requests
import yaml
from htmllistparse import fetch_listing
from libcloud.common.exceptions import BaseHTTPError
from libcloud.compute.providers import get_driver
from libcloud.compute.types import Provider
from packaging.version import Version

from cli.utilities.configure import add_centos_epel_repo
from compute.baremetal import CephBaremetalNode
from compute.ibm_vpc import CephVMNodeIBM, get_ibm_service, retry_on_rate_limit
from compute.onecloud import (
    CephVMNodeOneCloud,
    extra_disks_for_onecloud_vm,
    generate_onecloud_node_name,
    get_onecloud_client,
    get_vlan_for_site,
    get_vm_ip,
    get_vm_name,
    parse_vm_list_from_response,
    process_onecloud_custom_config,
    resolve_image_for_site,
    resolve_project_for_site,
    verify_onecloud_extra_disks,
)
from compute.openshift import (
    DEFAULT_OCPVIRT_ROOT_DISK_SIZE,
    CephVMNodeOCP,
    apply_ocpvirt_vm_profile,
    cleanup_precreated_datavolumes,
    create_blank_datavolume,
    ensure_namespace_quota,
    estimate_compute_requirement,
    estimate_pvc_requirement,
    estimate_storage_requirement_bytes,
    non_root_datavolume_names,
    process_ocpvirt_custom_config,
    resolve_ocpvirt_credentials,
    resolve_ocpvirt_image_name,
    validate_ocpvirt_inventory,
    validate_ocpvirt_node_params,
)
from compute.openstack import CephVMNodeV2, NetworkOpFailure, NodeError, VolumeOpFailure
from utility.log import Log
from utility.retry import retry
from utility.utils import (
    extract_ceph_version,
    extract_version,
    generate_node_name,
    parse_custom_config_list,
)

from .ceph import Ceph, CommandFailed, RolesContainer
from .parallel import parallel

log = Log(__name__)
RETRY_EXCEPTIONS = (NodeError, VolumeOpFailure, NetworkOpFailure)
DEFAULT_OSBS_SERVER = "http://file.corp.redhat.com/~kdreyer/osbs/"


def _run_in_batches(items, batch_size, worker_fn):
    """Run worker_fn(item) with up to batch_size concurrent tasks per batch."""
    if not items:
        return
    batch_size = max(1, int(batch_size))
    for start in range(0, len(items), batch_size):
        batch = items[start : start + batch_size]
        batch_no = (start // batch_size) + 1
        log.info(
            f"Processing batch {batch_no} with {len(batch)} item(s) "
            f"(batch size {batch_size})"
        )
        with parallel() as p:
            for item in batch:
                p.spawn(worker_fn, item)


def _create_ocpvirt_non_root_datavolume(pvc_job):
    """Create one pre-provisioned blank DataVolume for an OCP Virt node."""
    create_blank_datavolume(
        ocp_cred=pvc_job["ocp-cred"],
        vol_name=pvc_job["vol_name"],
        size_of_disks=pvc_job["size-of-disks"],
        storage_class=pvc_job.get("storage_class"),
    )


def cleanup_ibmc_reserved_ips(ibmc_client, vpc_name, pattern):
    """
    Delete the unattached reserved IPs created for a run, in the subnets of the VPC.

    A reserved IP is matched the same way as the instances of the run: its name
    must contain the pattern. VM names are derived by the pipeline as
    "<cluster-name>-<instances-name>-<run-id>-<node>" (for example
    "ceph-pri-rgw-up17-ab12c-node1"), so reserved IPs created by CephCI (for
    example ingress VIPs) should embed the same name, like
    "ceph-pri-rgw-up17-ab12c-ingress-vip".

    Args:
         ibmc_client  authenticated VpcV1 service
         vpc_name     name of the VPC holding the subnets
         pattern      instances-name of the run

    Returns:
         True when all the matching reserved IPs are deleted, else False
    """
    if not pattern:
        log.warning("Empty pattern, skipping the reserved IP cleanup")
        return False

    def _get_all(call, key, **kwargs):
        records, start = [], None
        while True:
            if start:
                kwargs["start"] = start
            result = call(**kwargs).get_result()
            records += result[key]
            if "next" not in result:
                return records
            query = parse_qs(urlparse(result["next"]["href"]).query)
            start = query["start"][0]

    matched = deleted = 0
    for subnet in _get_all(ibmc_client.list_subnets, "subnets"):
        if subnet["vpc"]["name"] != vpc_name:
            continue

        for rip in _get_all(
            ibmc_client.list_subnet_reserved_ips, "reserved_ips", subnet_id=subnet["id"]
        ):
            name = rip["name"]
            if pattern not in name or rip.get("target"):
                continue

            matched += 1
            log.info(f"Deleting reserved IP {rip['address']} ({name})")
            resp = ibmc_client.delete_subnet_reserved_ip(
                subnet_id=subnet["id"], id=rip["id"]
            )
            if resp.get_status_code() != 204:
                log.warning(f"Failed to delete reserved IP {rip['address']}")
                continue
            deleted += 1

    log.info(f"Reserved IPs for '{pattern}': {matched} matched, {deleted} deleted")
    return matched == deleted


def cleanup_ibmc_ceph_nodes(ibm_cred, pattern, custom_config=None):
    """
    Clean up the DNS records, instance, volumes and reserved IPs that match the
    given pattern.

    Args:
         ibm_cred     global configuration file(ibm)
         pattern      pattern to match instance name
    """
    log.info("Destroying existing IBM instances..")
    glbs = ibm_cred.get("globals")
    ibmc = glbs.get("ibm-credentials")
    platform = process_ibmc_custom_config(custom_config)

    # Initialize required variables
    service_url = platform["service_url"] or ibmc["service-url"]
    vpc_name = platform["vpc_name"] or ibmc["vpc_name"]
    dns_zone_name = platform["dns_zone_name"] or ibmc["dns_zone"]

    ibmc_client = get_ibm_service(
        access_key=ibmc["access-key"], service_url=service_url
    )
    resp = retry_on_rate_limit(ibmc_client.list_instances, vpc_name=vpc_name)
    if resp.get_status_code() != 200:
        log.warning("Failed to retrieve instances")
        return 1

    instances = [i for i in resp.get_result()["instances"] if pattern in i["name"]]
    log.info(f"Cleaning up instances : {instances}")

    while "next" in resp.get_result().keys():
        start = resp.get_result()["next"]["href"].split("start=")[-1]
        resp = retry_on_rate_limit(
            ibmc_client.list_instances, start=start, vpc_name=vpc_name
        )
        if resp.get_status_code() != 200:
            log.warning("Failed to fetch instance details, breaking out.")
            break
        instance_list = [
            i for i in resp.get_result()["instances"] if pattern in i["name"]
        ]
        instances += instance_list

    # Pace the removals at a constant interval with a bounded worker pool,
    # using the same throttle knobs as provisioning. DNS record removal is
    # the Cloudflare-sensitive part of a removal: Cloudflare throttles at
    # the edge (connection blacklisting, not necessarily an IBM-API 429 with
    # a Retry-After header), so the default interval keeps the historical
    # one-removal-per-3s pacing rather than provisioning's 1s.
    spawn_interval = platform.get("spawn_interval", 3.0)
    max_workers = platform.get("max_workers", 50)

    counter = 0
    with parallel(max_workers=max_workers) as p:
        for instance in instances:
            if counter:
                sleep(spawn_interval)
            vsi = CephVMNodeIBM(
                os_cred_ibm={
                    "accesskey": ibmc["access-key"],
                    "service_url": service_url,
                },
                node=instance,
            )
            p.spawn(vsi.delete, dns_zone_name, ibmc["dns_svc_id"])
            counter += 1

    # Instances are gone by now, so only the VPC level reserved IPs are left
    try:
        cleanup_ibmc_reserved_ips(ibmc_client, vpc_name, pattern)
    except Exception as err:
        log.warning(f"Failed to cleanup reserved IPs with pattern {pattern}: {err}")

    log.info(f"Done cleaning up nodes with pattern {pattern}")


def create_baremetal_ceph_nodes(cluster_conf):
    """
    Creates the nodes with cluster details provided

    Args:
        cluster_conf (dict):    Information regarding the participating cluster

    Returns:
        List of CephNode
    """
    log.info("Creating the baremetal ceph nodes")
    nodes = cluster_conf["ceph-cluster"]["nodes"]
    ceph_nodes = dict()

    with parallel() as p:
        for n, node in enumerate(nodes):
            node_id = node.get("id") or f"node{n + 1}"
            params = dict(
                {
                    "ip": node.get("ip"),
                    "hostname": node.get("hostname"),
                    "root_private_key": node.get("root_private_key"),
                    "role": RolesContainer(node.get("role")),
                    "no-of-volumes": len(node.get("volumes", [])),
                    "volumes": node.get("volumes"),
                    "subnet": cluster_conf["ceph-cluster"]["networks"]["public"][0],
                    "location": node.get("location"),
                    "id": node_id,
                }
            )

            p.spawn(setup_vm_node_baremetal, node_id, ceph_nodes, **params)

    log.info("Done creating nodes")
    return ceph_nodes


def setup_vm_node_baremetal(node, ceph_nodes, **params):
    """
    Create the VM node using details provided.
    """
    vm = CephBaremetalNode(**params)
    vm.role = params["role"]
    ceph_nodes[node] = vm


def process_ibmc_custom_config(custom_config):
    """Process the custom config for IBM target VPC.

    Users can provide a specific VPC for deployment. This information is
    then used to retrieve the required platform details.

    This method looks for `ibmc_vpc` & `ibmc_profile` where
        ibmc_vpc     Name of the known Virtual Private Cloud
        ibmc_profile The flavor to be used for deployment

     The defaults are `ci-vpc-01` and `bx2-2x8`.

     Arguments:
         custom_config(list)    is a list of <key>=<value>

     Returns
         A dictionary containing the platform information
    """
    repo_dir = Path(__file__).parent.parent.resolve()
    vpc_name = "ci-vpc-01"
    profile = ""

    if custom_config:
        overrides = dict(
            item.split("=") for item in custom_config if item.startswith("ibmc")
        )
        # check for ibmc_vpc and ibmc_profile
        if "ibmc_vpc" in overrides:
            vpc_name = overrides["ibmc_vpc"]

        if "ibmc_profile" in overrides:
            profile = overrides["ibmc_profile"]

    platform_conf = repo_dir.joinpath(f"conf/ibmc/{vpc_name}.yaml")
    with platform_conf.open() as fh:
        platform_dict = yaml.safe_load(fh)

    # Override vm-profile when a value is passed from command line. The flag
    # keeps the CLI override the highest-precedence flavor source, ahead of
    # per-node `flavor` keys in the cluster conf (see create_ibmc_ceph_nodes).
    if profile:
        platform_dict["profile"] = profile
        platform_dict["profile_from_cli"] = True

    # Provisioning throttle overrides (consumed by create_ibmc_ceph_nodes):
    # the constant inter-spawn interval and the worker pool width.
    if custom_config:
        overrides = dict(
            item.split("=") for item in custom_config if item.startswith("ibmc")
        )
        if "ibmc_spawn_interval" in overrides:
            platform_dict["spawn_interval"] = float(overrides["ibmc_spawn_interval"])

        if "ibmc_max_workers" in overrides:
            platform_dict["max_workers"] = int(overrides["ibmc_max_workers"])

    # Pick one datacenter
    datacenter = random.choice(platform_dict["datacenters"])
    network = platform_dict["networks"][datacenter]

    # Preserve the full zone topology for datacenter-affinity placement
    # (per-node `location` in the cluster conf). The collapsed keys below
    # keep their historical single-zone contract for existing callers.
    platform_dict["available_datacenters"] = list(platform_dict["datacenters"])
    platform_dict["networks_by_datacenter"] = dict(platform_dict["networks"])

    # Replace the values
    platform_dict["datacenters"] = datacenter
    platform_dict["networks"] = network

    return platform_dict


def get_ibmc_datacenter_subnets(platform, datacenter):
    """Return the candidate subnet names for a node placed in the datacenter.

    The subnets are picked from the VPC conf's `subnet_catalog` when it has
    an entry for the datacenter (the racks of the zone's "ceph" network),
    falling back to the zone's entry in the `networks` mapping for VPC confs
    without a catalog. Callers are expected to spread nodes across the
    returned list.

    Args:
         platform (dict)     platform details of the target VPC
         datacenter (str)    the zone the node must be placed in

    Returns:
         List of subnet names. Empty when the datacenter has no known subnet.
    """
    catalog = platform.get("subnet_catalog") or {}
    subnets = (catalog.get(datacenter) or {}).get("ceph") or []
    if subnets:
        return list(subnets)

    network = (platform.get("networks_by_datacenter") or {}).get(datacenter)
    return [network] if network else []


def create_ibmc_ceph_nodes(
    cluster_conf,
    inventory,
    ibm_creds,
    run_id,
    instances_name=None,
    custom_config=None,
):
    """
    creates instances in IBM cloud

    Args:
         cluster_conf     configuration of cluster
         inventory        Instance configuration file
         ibm_creds        global configuration file(ibm)
         run_id           unique id for the run
         instances_name   Name of the instance
         custom_config    CLI options passed to execution.
    """
    log.info("Creating IBM instances")
    ibm_glbs = ibm_creds.get("globals")
    ibm_cred = ibm_glbs.get("ibm-credentials")
    ceph_cluster = cluster_conf.get("ceph-cluster")
    platform = process_ibmc_custom_config(custom_config)

    # Finalized variables
    params = dict()
    ceph_nodes = dict()

    if ceph_cluster.get("inventory"):
        inventory_path = os.path.abspath(ceph_cluster.get("inventory"))
        with open(inventory_path, "r") as inventory_stream:
            inventory = yaml.safe_load(inventory_stream)

    node_count = 0

    params["cloud-data"] = inventory.get("instance").get("setup")
    params["accesskey"] = ibm_cred["access-key"]
    params["service_url"] = platform["service_url"] or ibm_cred["service-url"]
    params["zone_name"] = platform["dns_zone_name"] or ibm_cred["zone_name"]
    params["vpc_name"] = platform["vpc_name"] or ibm_cred["vpc_name"]
    params["zone_id_model_name"] = (
        platform["datacenters"] or ibm_cred["zone_id_model_name"]
    )
    params["resource_group_id"] = ibm_cred["resource_group_id"]
    params["dns_svc_id"] = ibm_cred["dns_svc_id"]

    if inventory.get("instance").get("create"):
        if ceph_cluster.get("image-name"):
            params["image-name"] = ceph_cluster.get("image-name")
        else:
            params["image-name"] = (
                inventory.get("instance").get("create").get("image-name")
            )

        params["cluster-name"] = ceph_cluster.get("name")
        params["network_name"] = platform["networks"] or inventory.get("instance").get(
            "create"
        ).get("network_name")
        params["private_key"] = platform["private_key"] or inventory.get(
            "instance"
        ).get("create").get("private_key")
        params["group_access"] = platform["security_group"] or inventory.get(
            "instance"
        ).get("create").get("group_access")
        params["profile"] = platform["profile"] or inventory.get("instance").get(
            "create"
        ).get("profile")

        # Iterate all nodeN keys in conf (not capped at node99). Needed for
        # large suites e.g. agent scale regression (151+ hosts).
        node_keys = sorted(
            (
                k
                for k in ceph_cluster
                if isinstance(k, str) and k.startswith("node") and k[4:].isdigit()
            ),
            key=lambda k: int(k[4:]),
        )

        # Provisioning throttle: a constant inter-spawn interval and a
        # bounded worker pool keep the IBM API within its rate limits while
        # avoiding a serial spawn delay that grows with the fleet size.
        # Calls that do get rate limited (HTTP 429) are retried with backoff
        # by compute/ibm_vpc.py. Override via --custom-config
        # ibmc_spawn_interval=<secs> / ibmc_max_workers=<n>.
        spawn_interval = platform.get("spawn_interval", 1.0)
        max_workers = platform.get("max_workers", 50)

        with parallel(max_workers=max_workers) as p:
            for node in node_keys:
                node_dict = ceph_cluster.get(node)
                node_params = params.copy()
                node_params["role"] = RolesContainer(node_dict.get("role"))
                node_params["id"] = node_dict.get("id") or node
                node_location = node_dict.get("location")
                if isinstance(node_location, dict):
                    # environment-agnostic conf: per-cloud location mapping,
                    # e.g. `location: {ibmc: zone-1, openstack: dc-a}`
                    node_location = node_location.get("ibmc")
                node_params["location"] = node_location

                # Datacenter affinity: a node with a `location` is placed in
                # the datacenter it resolves to -- either a datacenter name
                # directly, or a canonical zone label (``zone-N``) mapped by
                # the VPC conf's `zone_aliases` so cluster confs stay
                # environment-agnostic. The node lands on one of the zone's
                # subnets (round-robin across the subnet_catalog racks to
                # spread the fleet). Nodes without a `location` keep the
                # historical single-zone placement of the run.
                if node_location:
                    available = platform.get("available_datacenters") or []
                    aliases = platform.get("zone_aliases") or {}
                    datacenter = aliases.get(node_location, node_location)
                    if datacenter not in available:
                        raise NodeError(
                            f"{node} has location '{node_location}' which does"
                            f" not resolve to a datacenter of the target VPC"
                            f" ({', '.join(available)})."
                        )
                    subnets = get_ibmc_datacenter_subnets(platform, datacenter)
                    if not subnets:
                        raise NodeError(
                            f"No subnet found for datacenter '{datacenter}'"
                            f" while placing {node}."
                        )
                    node_params["zone_id_model_name"] = datacenter
                    node_params["network_name"] = subnets[node_count % len(subnets)]
                    log.info(
                        f"{node}: datacenter affinity to {datacenter}"
                        f" on subnet {node_params['network_name']}"
                    )

                # Node-specific flavor (instance profile): either a plain
                # profile name or an environment-agnostic mapping, e.g.
                # `flavor: {ibmc: bx2-8x32}` -- mirroring `location`'s
                # per-cloud form. Overrides the run-wide profile.
                node_flavor = node_dict.get("flavor")
                if isinstance(node_flavor, dict):
                    node_flavor = node_flavor.get("ibmc")
                if node_flavor and not platform.get("profile_from_cli"):
                    node_params["profile"] = node_flavor
                    log.info(f"{node}: using flavor {node_flavor}")

                node_params["node-name"] = generate_node_name(
                    node_params.get("cluster-name", "ceph"),
                    instances_name,
                    run_id,
                    node,
                    node_params["role"],
                )

                if node_dict.get("no-of-volumes"):
                    node_params["no-of-volumes"] = node_dict.get("no-of-volumes")
                    node_params["size-of-disks"] = node_dict.get("disk-size")
                    # osd-scenario option is not mandatory and,
                    # can be used only for specific OSD_SCENARIO
                    node_params["osd-scenario"] = node_dict.get("osd-scenario")

                if node_dict.get("image-name"):
                    node_params["image-name"] = node_dict["image-name"]["ibmc"]

                if node_dict.get("cloud-data"):
                    node_params["cloud-data"] = node_dict.get("cloud-data")

                # Pace the spawns at a constant interval instead of a delay
                # that grows with the node count; the worker pool above
                # bounds how many VMs are created concurrently.
                if node_count:
                    sleep(spawn_interval)
                node_count += 1

                p.spawn(setup_vm_node_ibm, node, ceph_nodes, **node_params)

    if len(ceph_nodes) != node_count:
        log.error(
            f"Mismatch error in number of VMs creation. "
            f"Initiated: {node_count}  \tSpawned: {len(ceph_nodes)}"
        )
        raise NodeError("Required number of nodes not created")

    log.info("Done creating nodes")
    return ceph_nodes


@retry(RETRY_EXCEPTIONS, tries=3, delay=10)
def setup_vm_node_ibm(node, ceph_nodes, **params):
    """
    Create the VM node using IBM API calls.

    The retry decorator will trigger a rerun when a soft error is encountered. The VM
    node is removed in exception scope before throwing raising the exception again.
    """
    vm = None
    try:
        vm = CephVMNodeIBM(
            os_cred_ibm={
                "accesskey": params["accesskey"],
                "service_url": params["service_url"],
            }
        )

        vm.create(
            node_name=params["node-name"],
            image_name=params["image-name"],
            network_name=params["network_name"],
            private_key=params["private_key"],
            vpc_name=params["vpc_name"],
            profile=params["profile"],
            group_access=params["group_access"],
            zone_name=params["zone_name"],
            zone_id_model_name=params["zone_id_model_name"],
            resource_group_id=params["resource_group_id"],
            dns_svc_id=params["dns_svc_id"],
            size_of_disks=params.get("size-of-disks", 0),
            no_of_volumes=params.get("no-of-volumes", 0),
            userdata=params.get("cloud-data", ""),
        )

        vm.role = params["role"]
        vm.osd_scenario = params.get("osd-scenario")
        vm.location = params.get("location")
        vm.id = params.get("id")
        ceph_nodes[node] = vm
    except RETRY_EXCEPTIONS as retry_except:
        log.warning(retry_except, exc_info=True)
        if vm is not None:
            vm.delete(params["zone_name"])

        raise
    except BaseException as be:  # noqa
        log.error(be, exc_info=True)
        raise


def create_onecloud_ceph_nodes(
    cluster_conf,
    inventory,
    onecloud_creds,
    run_id,
    instances_name=None,
    custom_config=None,
    platform=None,
):
    """
    Create OneCloud cluster (group of VMs) via POST /clusters.

    Args:
        cluster_conf: Configuration of cluster.
        inventory: Instance configuration file.
        onecloud_creds: Global config with globals["onecloud-credentials"].
        run_id: Unique id for the run.
        instances_name: Optional name prefix.
        custom_config: CLI options (e.g. onecloud_site=POK).
        platform: RHEL platform (e.g. rhel-9, rhel-10) for image selection; filters
            images by OS version when set.
    """
    from compute.onecloud import VM_POLL_INTERVAL, VM_POLL_TIMEOUT, VM_READY_STATES

    log.info("Creating OneCloud instances")
    glbs = onecloud_creds.get("globals") or {}
    cred = glbs.get("onecloud-credentials")
    if not cred:
        raise NodeError("Missing 'onecloud-credentials' in globals")

    api_key = cred.get("api_key")
    base_url = cred.get("base_url")
    verify_ssl = cred.get("verify_ssl", False)
    if not api_key:
        raise NodeError("Missing 'api_key' in onecloud-credentials")
    if not base_url:
        raise NodeError(
            "Missing 'base_url' in onecloud-credentials. "
            "Set it in osp-cred or cephci.yaml."
        )

    platform_conf = process_onecloud_custom_config(custom_config)
    ceph_cluster = cluster_conf.get("ceph-cluster")
    if not ceph_cluster:
        raise NodeError("OneCloud: invalid cluster config - missing ceph-cluster")

    inventory = inventory or {}
    if ceph_cluster.get("inventory"):
        inventory_path = os.path.abspath(ceph_cluster.get("inventory"))
        with open(inventory_path, "r") as fh:
            inventory = yaml.safe_load(fh) or {}

    inv_create = inventory.get("instance", {}).get("create") or {}
    # Priority: cred (osp-cred) > inventory > platform (optional conf/onecloud/X.yaml)
    preferred_project_id = (
        cred.get("project_id")
        or inv_create.get("projectID")
        or inv_create.get("project_id")
        or platform_conf.get("project_id")
    )
    try:
        preferred_project_id = (
            int(preferred_project_id) if preferred_project_id is not None else None
        )
    except (TypeError, ValueError):
        preferred_project_id = None

    site = (
        cred.get("site") or inv_create.get("site") or platform_conf.get("site") or "POK"
    )
    group_id = (
        cred.get("group_id")
        or inv_create.get("groupID")
        or platform_conf.get("group_id")
        or 1
    )
    vlan = (
        cred.get("default_vlan")
        or inv_create.get("VLAN")
        or platform_conf.get("vlan")
        or 2231
    )
    preferred_image_id = (
        cred.get("default_image_id")
        or inv_create.get("imageID")
        or inv_create.get("image_id")
        or platform_conf.get("image_id")
    )
    try:
        preferred_image_id = (
            int(preferred_image_id) if preferred_image_id is not None else None
        )
    except (TypeError, ValueError):
        preferred_image_id = None

    resources = (
        cred.get("default_resources")
        or inv_create.get("resources")
        or platform_conf.get("resources")
        or "small"
    )
    arch = (
        cred.get("default_arch") or inv_create.get("arch") or platform_conf.get("arch")
    )
    # Default to x86_64 for RHEL platforms when not specified
    if not arch and platform and str(platform).lower().startswith("rhel"):
        arch = "x86_64"
    cluster_name = ceph_cluster.get("name", "ceph")
    try:
        _inst_name = instances_name or os.getlogin()
    except OSError:
        _inst_name = instances_name or "cephci"

    # Build virtualMachines array from cluster nodes
    virtual_machines = []
    node_specs = {}  # vmname -> (node_key, node_dict, role, id, ...)

    for i in range(1, 100):
        node_key = "node" + str(i)
        if not ceph_cluster.get(node_key):
            break

        node_dict = ceph_cluster.get(node_key)
        role = RolesContainer(node_dict.get("role") or ["pool"])
        # OneCloud API: VM names must be 1-25 chars, alphanumeric + hyphens only.
        # Pass CLI instances_name only (not login/cephci default used for cluster name).
        node_name = generate_onecloud_node_name(
            run_id, node_key, role, instances_name=instances_name
        )
        vm_spec = {
            "vmname": node_name,
            "vmnotes": f"CephCI node {node_key}",
        }
        extra_disks = extra_disks_for_onecloud_vm(role, node_dict)
        extra_disk_sizes = [int(d["size_gb"]) for d in extra_disks]
        if extra_disks:
            vm_spec["disks"] = extra_disks
        virtual_machines.append(vm_spec)
        node_specs[node_name] = {
            "node_key": node_key,
            "node_dict": node_dict,
            "role": role,
            "id": node_dict.get("id") or node_key,
            "location": node_dict.get("location"),
            "extra_disk_sizes": extra_disk_sizes,
        }

    if not virtual_machines:
        raise NodeError("OneCloud: no nodes in cluster config")

    client = get_onecloud_client(api_key, base_url, verify_ssl=verify_ssl)
    vlan = get_vlan_for_site(client, site, vlan)
    os_hint = inv_create.get("os") or platform_conf.get("os") or "RedHat"
    # Prefer images matching inventory version_id (e.g. 9.7) when specified
    version_preference = inventory.get("version_id")
    if version_preference is not None:
        version_preference = str(version_preference).strip() or None
    excluded_images = []
    resp = None
    for _ in range(5):  # Max 5 image attempts
        image_id = resolve_image_for_site(
            client,
            site,
            preferred_image_id,
            arch=arch,
            os_hint=os_hint,
            exclude_image_ids=excluded_images or None,
            platform_filter=platform,
            version_preference=version_preference,
        )
        project_id = resolve_project_for_site(client, site, preferred_project_id)

        body = {
            "name": f"{cluster_name}-{_inst_name}-{run_id}"[:64],
            "virtualMachines": virtual_machines,
            "imageID": int(image_id),
            "resources": resources,
            "projectID": int(project_id),
            "site": site,
            "groupID": int(group_id),
        }
        # VLAN is optional—when portal uses "Default" network, omitting VLAN may use it
        if vlan is not None:
            body["VLAN"] = int(vlan)
        # OneCloud API only accepts arch for s390x/ppc64le; omit for x86_64 (default)
        if arch and arch.lower() in ("s390x", "ppc64le"):
            body["arch"] = arch

        log.info("Deploying OneCloud cluster with %d VMs", len(virtual_machines))
        resp = client.post("/clusters", json=body)
        if resp.status_code in (200, 201):
            break
        err_text = resp.text.lower()
        is_image_site_error = (
            resp.status_code == 400
            and "image" in err_text
            and ("not available" in err_text or "given site" in err_text)
        )
        if is_image_site_error and image_id not in excluded_images:
            excluded_images.append(image_id)
            log.warning(
                "OneCloud: image_id %s rejected at site %s, trying another image",
                image_id,
                site,
            )
            continue
        log.error(
            "OneCloud deploy failed. Request body: %s. Response: %s",
            body,
            resp.text[:1000],
        )
        raise NodeError(
            f"OneCloud deploy failed: {resp.status_code} {resp.text[:500]}. "
            "Verify image_id, project_id, site, groupID, VLAN in osp-cred or inventory."
        )

    if resp is None or resp.status_code not in (200, 201):
        raise NodeError(
            "OneCloud deploy failed: no image available at site. "
            "Try a different site or set image_id in osp-cred/inventory."
        )

    result = resp.json()
    if isinstance(result, dict):
        cluster_id = result.get("clusterid") or (result.get("data") or {}).get(
            "clusterID"
        )
    else:
        cluster_id = result
    if cluster_id is None:
        raise NodeError("OneCloud deploy: no clusterid in response")

    # Poll for VMs to be ready (immediate first poll, then sleep between polls)
    start = time.time()
    vms_by_name = {}
    first_poll = True
    tried_cluster_id_param = False
    logged_empty_structure = False
    while time.time() - start < VM_POLL_TIMEOUT:
        if not first_poll:
            sleep(VM_POLL_INTERVAL)
        first_poll = False

        # Try clusterid first; some APIs expect clusterID (camelCase)
        vm_resp = client.get(f"/vm?clusterid={cluster_id}")
        if not tried_cluster_id_param:
            tried_cluster_id_param = True
            needs_retry = vm_resp.status_code != 200 or not parse_vm_list_from_response(
                vm_resp.json()
            )
            if needs_retry:
                vm_resp = client.get(f"/vm?clusterID={cluster_id}")
        if vm_resp.status_code != 200:
            log.warning("OneCloud: failed to list VMs: %s", vm_resp.status_code)
            continue

        vm_data = vm_resp.json()
        vms = parse_vm_list_from_response(vm_data)
        vms_by_name = {}
        for v in vms:
            name = get_vm_name(v)
            if name:
                vms_by_name[name] = v

        # Debug: response structure not recognized (log once)
        if not vms and isinstance(vm_data, dict) and not logged_empty_structure:
            logged_empty_structure = True
            log.info(
                "OneCloud: GET /vm response top-level keys: %s",
                list(vm_data.keys())[:15],
            )
        # Debug: API returned VMs but none had recognizable names
        if vms and not vms_by_name:
            sample = vms[0]
            keys = list(sample.keys()) if isinstance(sample, dict) else []
            log.warning(
                "OneCloud: GET /vm returned %d VM(s) but no vmname/vmName found. "
                "First VM keys: %s",
                len(vms),
                keys[:20],
            )
        ready_count = sum(
            1
            for v in vms_by_name.values()
            if (v.get("state") or "").lower() in VM_READY_STATES and get_vm_ip(v)
        )
        if ready_count >= len(virtual_machines) and len(vms_by_name) >= len(
            virtual_machines
        ):
            break
        log.info(
            "OneCloud: waiting for VMs (%d/%d ready, %d/%d found)",
            ready_count,
            len(virtual_machines),
            len(vms_by_name),
            len(virtual_machines),
        )

    if time.time() - start >= VM_POLL_TIMEOUT and len(vms_by_name) < len(
        virtual_machines
    ):
        raise NodeError(
            f"OneCloud: VMs not ready within {VM_POLL_TIMEOUT}s "
            f"({len(vms_by_name)}/{len(virtual_machines)} found)"
        )

    ceph_nodes = {}
    for vmname, spec in node_specs.items():
        vm_data = vms_by_name.get(vmname)
        if not vm_data:
            log.warning("OneCloud: VM %s not found in cluster response", vmname)
            continue

        vm_data = verify_onecloud_extra_disks(
            vmname,
            vm_data,
            spec["extra_disk_sizes"],
            client=client,
        )
        vm = CephVMNodeOneCloud(
            node=vm_data,
            api_key=api_key,
            base_url=base_url,
            verify_ssl=verify_ssl,
        )
        vm.role = spec["role"]
        vm.id = spec["id"]
        vm.location = spec["location"]
        ceph_nodes[spec["node_key"]] = vm

    if len(ceph_nodes) != len(node_specs):
        raise NodeError(
            f"OneCloud: mismatch - expected {len(node_specs)} nodes, got {len(ceph_nodes)}"
        )

    log.info("Done creating OneCloud nodes")
    return ceph_nodes


def create_ceph_nodes(
    cluster_conf,
    inventory,
    osp_cred,
    run_id,
    instances_name=None,
    enable_eus=False,
    custom_config=None,
):
    log.info("Creating osp instances")
    osp_glbs = osp_cred.get("globals")
    os_cred = osp_glbs.get("openstack-credentials")
    params = dict()
    ceph_cluster = cluster_conf.get("ceph-cluster")

    if ceph_cluster.get("inventory"):
        inventory_path = os.path.abspath(ceph_cluster.get("inventory"))
        with open(inventory_path, "r") as inventory_stream:
            inventory = yaml.safe_load(inventory_stream)

    node_count = 0
    params["cloud-data"] = inventory.get("instance").get("setup")
    params["username"] = os_cred["username"]
    params["password"] = os_cred["password"]
    params["auth-url"] = os_cred["auth-url"]
    params["auth-version"] = os_cred["auth-version"]
    params["tenant-name"] = os_cred["tenant-name"]
    params["service-region"] = os_cred["service-region"]
    params["domain"] = os_cred["domain"]
    params["tenant-domain-id"] = os_cred["tenant-domain-id"]
    params["keypair"] = os_cred.get("keypair", None)
    ceph_nodes = dict()
    if enable_eus and not inventory.get("instance").get("eus-supported", False):
        raise Exception("EUS release is not supported for this distro")
    if inventory.get("instance").get("create"):
        if ceph_cluster.get("image-name"):
            params["image-name"] = ceph_cluster.get("image-name")
        else:
            params["image-name"] = (
                inventory.get("instance").get("create").get("image-name")
            )

        params["cluster-name"] = ceph_cluster.get("name")
        params["vm-network"] = inventory.get("instance").get("create").get("vm-network")

        # Process the VM flavor and network. Highest precedence goes to custom-config
        params["vm-size"] = inventory.get("instance").get("create").get("vm-size")
        overrides = parse_custom_config_list(custom_config)
        if overrides.get("openstack_vm_profile"):
            params["vm-size"] = overrides["openstack_vm_profile"]
        openstack_network_override = None
        if overrides.get("openstack_networks"):
            _nets = [
                n.strip()
                for n in overrides["openstack_networks"].split(",")
                if n.strip()
            ]
            if _nets:
                openstack_network_override = _nets

        with parallel() as p:
            for node in range(1, 100):
                sleep(10 * node)
                node = "node" + str(node)
                if not ceph_cluster.get(node):
                    break

                node_dict = ceph_cluster.get(node)
                node_params = params.copy()
                node_params["role"] = RolesContainer(node_dict.get("role"))
                user = os.getlogin()
                node_params["id"] = node_dict.get("id") or node
                node_params["location"] = node_dict.get("location")
                node_params["node-name"] = generate_node_name(
                    node_params.get("cluster-name", "ceph"),
                    instances_name or user,
                    run_id,
                    node,
                    node_params["role"],
                )

                node_params["networks"] = (
                    openstack_network_override
                    if openstack_network_override is not None
                    else node_dict.get("networks", [])
                )
                if node_dict.get("no-of-volumes"):
                    node_params["no-of-volumes"] = node_dict.get("no-of-volumes")
                    node_params["size-of-disks"] = node_dict.get("disk-size")
                    # osd-scenario option is not mandatory and,
                    # can be used only for specific OSD_SCENARIO
                    node_params["osd-scenario"] = node_dict.get("osd-scenario")

                if node_dict.get("image-name"):
                    node_params["image-name"] = node_dict["image-name"]["openstack"]

                if node_dict.get("cloud-data"):
                    node_params["cloud-data"] = node_dict.get("cloud-data")
                node_count += 1
                p.spawn(setup_vm_node, node, ceph_nodes, **node_params)

    if len(ceph_nodes) != node_count:
        log.error(
            f"Mismatch error in number of VMs creation. "
            f"Initiated: {node_count}  \tSpawned: {len(ceph_nodes)}"
        )
        raise NodeError("Required number of nodes not created")

    log.info("Done creating nodes")
    return ceph_nodes


@retry(RETRY_EXCEPTIONS, tries=3, delay=10)
def setup_vm_node(node, ceph_nodes, **params):
    """
    Create the VM node using OpenStack API calls.

    The retry decorator will trigger a rerun when a soft error is encountered. The VM
    node is removed in exception scope before throwing raising the exception again.
    """
    vm = None
    try:
        vm = CephVMNodeV2(
            os_cred={
                "username": params["username"],
                "password": params["password"],
                "auth_url": params["auth-url"],
                "auth_version": params["auth-version"],
                "tenant_name": params["tenant-name"],
                "tenant_domain_id": params["tenant-domain-id"],
                "service_region": params["service-region"],
                "domain_name": params["domain"],
            }
        )

        vm.create(
            node_name=params["node-name"],
            image_name=params["image-name"],
            vm_size=params["vm-size"],
            cloud_data=params["cloud-data"],
            vm_network=params.get("networks", []),
            size_of_disks=params.get("size-of-disks", 0),
            no_of_volumes=params.get("no-of-volumes", 0),
        )

        vm.role = params["role"]
        vm.keypair = params["keypair"]
        vm.osd_scenario = params.get("osd-scenario", False)
        vm.location = params.get("location")
        vm.id = params.get("id")
        ceph_nodes[node] = vm
    except RETRY_EXCEPTIONS as retry_except:
        log.warning(retry_except, exc_info=True)
        if vm is not None:
            vm.delete()

        raise
    except BaseException as be:  # noqa
        log.error(be, exc_info=True)
        raise


def create_aws_ceph_nodes(
    cluster_conf,
    inventory,
    aws_creds,
    run_id,
    instances_name=None,
    custom_config=None,
):
    """
    Create EC2 instances in AWS (existing VPC/subnet).

    Args:
        cluster_conf: Configuration of cluster.
        inventory: Instance configuration file (or path resolved from cluster).
        aws_creds: Global configuration file with globals["aws-credentials"].
        run_id: Unique id for the run.
        instances_name: Optional name prefix for instances.
        custom_config: CLI options (e.g. aws_vpc=default).
    """
    from compute.aws_ec2 import process_aws_custom_config

    log.info("Creating AWS instances")
    glbs = aws_creds.get("globals")
    aws_cred = glbs.get("aws-credentials")
    ceph_cluster = cluster_conf.get("ceph-cluster")
    platform = process_aws_custom_config(custom_config)

    params = dict()
    ceph_nodes = dict()

    if ceph_cluster.get("inventory"):
        inventory_path = os.path.abspath(ceph_cluster.get("inventory"))
        with open(inventory_path, "r") as inventory_stream:
            inventory = yaml.safe_load(inventory_stream)

    node_count = 0

    params["cloud-data"] = inventory.get("instance").get("setup", "")
    params["region"] = aws_cred["region"]
    # Strip whitespace from credentials
    access_key = aws_cred.get("access_key")
    secret_key = aws_cred.get("secret_key")
    params["access_key"] = access_key.strip() if access_key else None
    params["secret_key"] = secret_key.strip() if secret_key else None
    params["subnet_id"] = platform.get("subnet_id") or aws_cred["subnet_id"]
    params["security_group_ids"] = (
        platform.get("security_group_ids") or aws_cred["security_group_ids"]
    )
    if isinstance(params["security_group_ids"], str):
        params["security_group_ids"] = [params["security_group_ids"]]
    params["key_name"] = platform.get("key_name") or aws_cred["key_name"]
    # Prefer instance type from platform/custom_config (--custom-config aws_instance_type=...),
    # then inventory (instance.create.instance_type or vm-size),
    # then osp-cred, then default
    inv_create = inventory.get("instance", {}).get("create") or {}
    params["instance_type"] = (
        platform.get("instance_type")
        or inv_create.get("instance_type")
        or inv_create.get("vm-size")
        or aws_cred.get("instance_type")
        or "t3.medium"
    )

    if inventory.get("instance", {}).get("create"):
        if ceph_cluster.get("image-name"):
            params["image-id"] = ceph_cluster.get("image-name")
        else:
            params["image-id"] = (
                inventory.get("instance").get("create").get("image-name")
            )
        if not params["image-id"]:
            raise NodeError(
                "AWS create: image-name (AMI id) is required in inventory or cluster"
            )

        params["cluster-name"] = ceph_cluster.get("name")
        with parallel() as p:
            for node in range(1, 100):
                node_key = "node" + str(node)
                if not ceph_cluster.get(node_key):
                    break

                node_dict = ceph_cluster.get(node_key)
                node_params = params.copy()
                node_params["role"] = RolesContainer(node_dict.get("role"))
                node_params["id"] = node_dict.get("id") or node_key
                node_params["location"] = node_dict.get("location")
                node_params["node-name"] = generate_node_name(
                    node_params.get("cluster-name", "ceph"),
                    instances_name or os.getlogin(),
                    run_id,
                    node_key,
                    node_params["role"],
                )

                if node_dict.get("no-of-volumes"):
                    node_params["no-of-volumes"] = node_dict.get("no-of-volumes")
                    node_params["size-of-disks"] = node_dict.get("disk-size")
                    node_params["osd-scenario"] = node_dict.get("osd-scenario")
                else:
                    node_params["no-of-volumes"] = 0
                    node_params["size-of-disks"] = 0

                if node_dict.get("image-name"):
                    node_params["image-id"] = node_dict["image-name"].get(
                        "aws", node_params["image-id"]
                    )

                if node_dict.get("cloud-data"):
                    node_params["cloud-data"] = node_dict.get("cloud-data")

                sleep(node_count * 5)
                node_count += 1
                p.spawn(setup_vm_node_aws, node_key, ceph_nodes, **node_params)

    if node_count and len(ceph_nodes) != node_count:
        log.error(
            "Mismatch error in number of VMs creation. Initiated: %s  Spawned: %s",
            node_count,
            len(ceph_nodes),
        )
        raise NodeError("Required number of nodes not created")

    log.info("Done creating AWS nodes")
    return ceph_nodes


@retry(RETRY_EXCEPTIONS, tries=3, delay=10)
def setup_vm_node_aws(node, ceph_nodes, **params):
    """
    Create the VM node using AWS EC2 API.

    The retry decorator will trigger a rerun when a soft error is encountered. The VM
    node is removed in exception scope before re-raising.
    """
    from compute.aws_ec2 import CephVMNodeAWS

    vm = None
    try:
        vm = CephVMNodeAWS(
            aws_cred={
                "region": params["region"],
                "access_key": params.get("access_key"),
                "secret_key": params.get("secret_key"),
            }
        )

        vm.create(
            node_name=params["node-name"],
            image_id=params["image-id"],
            subnet_id=params["subnet_id"],
            security_group_ids=params["security_group_ids"],
            key_name=params["key_name"],
            instance_type=params["instance_type"],
            userdata=params.get("cloud-data", ""),
            size_of_disks=params.get("size-of-disks", 0),
            no_of_volumes=params.get("no-of-volumes", 0),
        )

        vm.role = params["role"]
        vm.osd_scenario = params.get("osd-scenario")
        vm.location = params.get("location")
        vm.id = params.get("id")
        ceph_nodes[node] = vm
    except RETRY_EXCEPTIONS as retry_except:
        log.warning(retry_except, exc_info=True)
        if vm is not None:
            vm.delete()
        raise
    except BaseException as be:  # noqa
        log.error(be, exc_info=True)
        raise


def create_ocpvirt_ceph_nodes(
    cluster_conf,
    inventory,
    ocp_creds,
    run_id,
    instances_name=None,
    custom_config=None,
):
    """
    Create VirtualMachines on OCP Virtualization (KubeVirt).

    Args:
        cluster_conf: Configuration of cluster (from --global-conf).
        inventory: Instance configuration (image-name, cloud-init setup).
        ocp_creds: Auth-only credential file with globals["ocpvirt-credentials"].
        run_id: Unique id for the run.
        instances_name: Optional name prefix for instances.
        custom_config: CLI overrides (ocpvirt_namespace, ocpvirt_profile /
            ocpvirt_cpu+ocpvirt_memory, batch sizes).
    """
    batch_cfg = process_ocpvirt_custom_config(custom_config)
    pvc_batch_size = batch_cfg["pvc_batch_size"]
    vm_batch_size = batch_cfg["vm_batch_size"]
    profile = batch_cfg.get("ocpvirt_profile")
    cpu = batch_cfg.get("ocpvirt_cpu")
    memory = batch_cfg.get("ocpvirt_memory")
    if cpu is not None and memory is not None:
        log.info(
            "Creating OCP Virtualization instances "
            "(pvc_batch_size=%s, vm_batch_size=%s, cpu=%s, memory=%s)",
            pvc_batch_size,
            vm_batch_size,
            cpu,
            memory,
        )
    elif profile:
        log.info(
            "Creating OCP Virtualization instances "
            "(pvc_batch_size=%s, vm_batch_size=%s, profile=%s)",
            pvc_batch_size,
            vm_batch_size,
            profile,
        )
    else:
        log.info(
            "Creating OCP Virtualization instances "
            "(pvc_batch_size=%s, vm_batch_size=%s)",
            pvc_batch_size,
            vm_batch_size,
        )
    ocp_cred = resolve_ocpvirt_credentials(ocp_creds, custom_config)

    ceph_cluster = cluster_conf.get("ceph-cluster")
    params = dict()
    ceph_nodes = dict()

    if ceph_cluster.get("inventory"):
        inventory_path = os.path.abspath(ceph_cluster.get("inventory"))
        with open(inventory_path, "r") as inventory_stream:
            inventory = yaml.safe_load(inventory_stream)

    inv_params = validate_ocpvirt_inventory(inventory, ceph_cluster, ocp_cred)
    inv_params = apply_ocpvirt_vm_profile(inv_params, ocp_cred, custom_config)
    params.update(inv_params)
    params["ocp-cred"] = ocp_cred
    params["namespace"] = ocp_cred.get("namespace")
    params["storage_class"] = ocp_cred.get("storage_class")
    params["network"] = ocp_cred.get("network", "default")
    params["cluster-name"] = ceph_cluster.get("name")

    pvc_needed = estimate_pvc_requirement(ceph_cluster)
    root_disk_size = ocp_cred.get("root_disk_size") or DEFAULT_OCPVIRT_ROOT_DISK_SIZE
    storage_needed_bytes = estimate_storage_requirement_bytes(
        ceph_cluster, root_disk_size
    )
    try:
        compute_needed = estimate_compute_requirement(
            ceph_cluster,
            cpu=params.get("cpu"),
            memory=params.get("memory"),
            instancetype_name=params.get("instancetype"),
            ocp_cred=ocp_cred,
        )
    except NodeError as exc:
        # Best-effort: profile was already validated via list; a failed get
        # must not abort provision. PVC/storage checks still run.
        log.warning("Skipping CPU/memory quota pre-check: %s", exc)
        compute_needed = {"cpu_millicores": 0, "memory_bytes": 0}
    ensure_namespace_quota(
        params["namespace"],
        pvc_needed,
        ocp_cred,
        storage_needed_bytes=storage_needed_bytes,
        cpu_needed_millicores=compute_needed["cpu_millicores"],
        memory_needed_bytes=compute_needed["memory_bytes"],
    )

    node_work = []
    precreated_by_node = {}
    for node in range(1, 100):
        node_key = "node" + str(node)
        if not ceph_cluster.get(node_key):
            break

        node_dict = ceph_cluster.get(node_key)
        node_params = params.copy()
        node_params["role"] = RolesContainer(node_dict.get("role"))
        node_params["id"] = node_dict.get("id") or node_key
        node_params["location"] = node_dict.get("location")
        node_params["node-name"] = generate_node_name(
            node_params.get("cluster-name", "ceph"),
            instances_name or os.getlogin(),
            run_id,
            node_key,
            node_params["role"],
        )

        if node_dict.get("no-of-volumes"):
            node_params["no-of-volumes"] = node_dict.get("no-of-volumes")
            node_params["size-of-disks"] = node_dict.get("disk-size")
            node_params["osd-scenario"] = node_dict.get("osd-scenario")
        else:
            node_params["no-of-volumes"] = 0
            node_params["size-of-disks"] = 0

        if node_dict.get("image-name"):
            img = node_dict["image-name"]
            if isinstance(img, dict):
                node_params["image-name"] = img.get(
                    "ocpvirt", node_params["image-name"]
                )
            else:
                node_params["image-name"] = img
            node_params["image-name"] = resolve_ocpvirt_image_name(
                node_params["image-name"], ocp_cred
            )

        if node_dict.get("cloud-data"):
            node_params["cloud-data"] = node_dict.get("cloud-data")

        vol_names = non_root_datavolume_names(
            node_params["node-name"], node_params["no-of-volumes"]
        )
        precreated_by_node[node_key] = vol_names
        node_work.append((node_key, node_params))

    pvc_jobs = []
    for node_key, node_params in node_work:
        for vol_name in precreated_by_node.get(node_key, []):
            pvc_jobs.append(
                {
                    "node_key": node_key,
                    "vol_name": vol_name,
                    "ocp-cred": node_params["ocp-cred"],
                    "size-of-disks": node_params.get("size-of-disks", 0),
                    "storage_class": node_params.get("storage_class"),
                }
            )

    try:
        if pvc_jobs:
            log.info(
                f"Creating {len(pvc_jobs)} non-root DataVolume(s) in batches "
                f"of {pvc_batch_size}"
            )
            _run_in_batches(
                pvc_jobs, pvc_batch_size, _create_ocpvirt_non_root_datavolume
            )

        def _setup_ocpvirt_vm(item):
            node_key, node_params = item
            node_params = node_params.copy()
            node_params["precreated_volume_names"] = precreated_by_node.get(
                node_key, []
            )
            setup_vm_node_ocpvirt(node_key, ceph_nodes, **node_params)

        log.info(
            f"Creating {len(node_work)} VirtualMachine(s) in batches of {vm_batch_size}"
        )
        _run_in_batches(node_work, vm_batch_size, _setup_ocpvirt_vm)
    except Exception:
        volumes_to_cleanup = []
        for node_key, vol_names in precreated_by_node.items():
            if node_key not in ceph_nodes:
                volumes_to_cleanup.extend(vol_names)
        cleanup_precreated_datavolumes(ocp_cred, volumes_to_cleanup)
        raise

    node_count = len(node_work)
    if node_count and len(ceph_nodes) != node_count:
        log.error(
            f"Mismatch error in number of VMs creation. "
            f"Initiated: {node_count}  Spawned: {len(ceph_nodes)}"
        )
        raise NodeError("Required number of nodes not created")

    log.info("Done creating OCP Virt nodes")
    return ceph_nodes


@retry(RETRY_EXCEPTIONS, tries=3, delay=10)
def setup_vm_node_ocpvirt(node, ceph_nodes, **params):
    """
    Create the VM node using OCP Virtualization (KubeVirt) API.

    The retry decorator will trigger a rerun when a soft error is encountered. The VM
    node is removed in exception scope before re-raising.
    """
    vm = None
    validate_ocpvirt_node_params(params)
    precreated_volume_names = params["precreated_volume_names"]
    try:
        vm = CephVMNodeOCP(ocp_cred=params["ocp-cred"])
        vm.create(
            node_name=params["node-name"],
            image_name=params["image-name"],
            cloud_data=params.get("cloud-data", ""),
            size_of_disks=params.get("size-of-disks", 0),
            no_of_volumes=params.get("no-of-volumes", 0),
            storage_class=params.get("storage_class"),
            network=params.get("network"),
            precreated_volume_names=precreated_volume_names,
            instancetype=params.get("instancetype") or "",
            cpu=params.get("cpu"),
            memory=params.get("memory"),
            secure_boot=params.get("secure_boot", True),
        )
        vm.role = params["role"]
        vm.osd_scenario = params.get("osd-scenario")
        vm.location = params.get("location")
        vm.id = params.get("id")
        ceph_nodes[node] = vm
    except RETRY_EXCEPTIONS as retry_except:
        log.warning(retry_except, exc_info=True)
        if vm is not None:
            vm.delete()
        else:
            cleanup_precreated_datavolumes(params["ocp-cred"], precreated_volume_names)
        raise
    except BaseException as be:  # noqa
        log.error(be, exc_info=True)
        raise


def get_openstack_driver(yaml):
    OpenStack = get_driver(Provider.OPENSTACK)
    glbs = yaml.get("globals")
    os_cred = glbs.get("openstack-credentials")
    username = os_cred["username"]
    password = os_cred["password"]
    auth_url = os_cred["auth-url"]
    auth_version = os_cred["auth-version"]
    tenant_name = os_cred["tenant-name"]
    service_region = os_cred["service-region"]
    domain_name = os_cred["domain"]
    tenant_domain_id = os_cred["tenant-domain-id"]
    driver = OpenStack(
        username,
        password,
        ex_force_auth_url=auth_url,
        ex_force_auth_version=auth_version,
        ex_tenant_name=tenant_name,
        ex_force_service_region=service_region,
        ex_domain_name=domain_name,
        ex_tenant_domain_id=tenant_domain_id,
    )
    return driver


def cleanup_ceph_nodes(osp_cred, pattern=None, timeout=300):
    log.info("Destroying existing osp instances..")
    user = os.getlogin()
    name = pattern if pattern else "-{user}-".format(user=user)
    driver = get_openstack_driver(osp_cred)
    timeout = datetime.timedelta(seconds=timeout)
    with parallel() as p:
        for volume in driver.list_volumes():
            if volume.name is None:
                log.info("Volume has no name, skipping")
            elif name in volume.name:
                p.spawn(volume_cleanup, volume, osp_cred)
                sleep(1)
        sleep(30)
        log.info("Done cleaning up volumes")
        for node in driver.list_nodes():
            if name in node.name:
                starttime = datetime.datetime.now()
                log.info(
                    "Destroying node {node_name} with {timeout} timeout".format(
                        node_name=node.name, timeout=timeout
                    )
                )
                while True:
                    try:
                        node.destroy()
                        break
                    except AttributeError:
                        if datetime.datetime.now() - starttime > timeout:
                            raise RuntimeError(
                                "Failed to destroy node {node_name} with {timeout} timeout:\n{stack_trace}".format(
                                    node_name=node.name,
                                    timeout=timeout,
                                    stack_trace=traceback.format_exc(),
                                )
                            )
                        else:
                            sleep(1)
                sleep(5)
    log.info("Done cleaning up nodes")


def volume_cleanup(volume, osp_cred):
    log.info("Removing volume %s", volume.name)
    errors = {}
    driver = get_openstack_driver(osp_cred)
    sleep(10)
    timeout = datetime.timedelta(seconds=200)
    starttime = datetime.datetime.now()
    while True:
        try:
            volobj = driver.ex_get_volume(volume.id)
            driver.detach_volume(volobj)
            sleep(30)
            driver.destroy_volume(volobj)
            break
        except BaseHTTPError as e:
            log.error(e, exc_info=True)
            errors.update({volume.name: e.message})
            if errors:
                if datetime.datetime.now() - starttime > timeout:
                    for vol, err in errors.items():
                        log.error(
                            "Error destroying {vol}: {err}".format(vol=vol, err=err)
                        )
                    return 1


def keep_alive(ceph_nodes):
    for node in ceph_nodes:
        node.exec_command(cmd="uptime", check_ec=False)


def setup_repos(
    ceph,
    base_url,
    platform=None,
    installer_url=None,
    repos=["MON", "OSD", "Tools"],
    cloud_type="openstack",
    ibm_build=False,
):
    if base_url.endswith(".repo"):
        cmd = f"yum-config-manager --add-repo {base_url}"
        ceph.exec_command(sudo=True, cmd=cmd)

    elif base_url.endswith("/repo"):
        cmd = f"curl -L -o /etc/yum.repos.d/upstream.repo {base_url}"
        ceph.exec_command(sudo=True, cmd=cmd)

        if "centos" in base_url:
            add_centos_epel_repo(ceph, platform)

    else:
        base_repo = generate_repo_file(base_url, repos, cloud_type)
        base_file = ceph.remote_file(
            sudo=True, file_name="/etc/yum.repos.d/ceph_build.repo", file_mode="w"
        )
        base_file.write(base_repo)
        base_file.flush()

    if installer_url is not None:
        installer_repos = ["Agent", "Main", "Installer"]
        inst_repo = generate_repo_file(installer_url, installer_repos)
        log.info("Setting up repo on %s", ceph.hostname)
        inst_file = ceph.remote_file(
            sudo=True, file_name="/etc/yum.repos.d/rh_ceph_inst.repo", file_mode="w"
        )
        inst_file.write(inst_repo)
        inst_file.flush()


def remove_repos(
    ceph_node,
    exclude_repos=[
        "hashicorp.repo",
        "redhat.repo",
        "appstream.repo",
        "baseos.repo",
        "crb.repo",
    ],
    repo_dir="/etc/yum.repos.d/",
):
    """Method to remove all repos from a desired directory except 'exclude_repos' entries
    This method can also be used to remove general files from any directory on input node
    Args:
        ceph_node: node on which repos should be removed
        exclude_repos: list of repos that will be excluded and retained
        repo_dir: repo directory defaulted to '/etc/yum.repos.d/'
    """
    rm_repo_cmd = f"find {repo_dir} -type f -delete"
    if exclude_repos:
        rm_repo_cmd = (
            f"find {repo_dir} -type f ! -name "
            + " ! -name ".join(exclude_repos)
            + " -delete"
        )
    for _cmd in [rm_repo_cmd, "yum clean all"]:
        ceph_node.exec_command(sudo=True, cmd=_cmd)


def check_ceph_healthly(
    ceph_mon, num_osds, num_mons, build, mon_container=None, timeout=300
):
    """
    Function to check ceph is in healthy state

    Args:
       ceph_mon: monitor node
       num_osds: number of osds in cluster
       num_mons: number of mons in cluster
       build: rhcs build version
       mon_container: monitor container name if monitor is placed in the container
       timeout: 300 seconds(default) max time to check

    :note:  if cluster is not healthy within timeout period return 1

    Returns:
       return 0 when ceph is in healthy state, else 1
    """

    timeout = datetime.timedelta(seconds=timeout)
    starttime = datetime.datetime.now()
    pending_states = ["peering", "activating", "creating"]
    valid_states = ["active+clean"]

    out = None
    while datetime.datetime.now() - starttime <= timeout:
        if mon_container:
            distro_info = ceph_mon.distro_info
            distro_ver = distro_info["VERSION_ID"]
            if distro_ver.startswith("8"):
                out, _ = ceph_mon.exec_command(
                    cmd="sudo podman exec {container} ceph -s".format(
                        container=mon_container
                    )
                )
            else:
                out, _ = ceph_mon.exec_command(
                    cmd="sudo docker exec {container} ceph -s".format(
                        container=mon_container
                    )
                )
        else:
            out, _ = ceph_mon.exec_command(sudo=True, cmd="ceph -s -f json")

        if not any(state in out for state in pending_states):
            if all(state in out for state in valid_states):
                break
        sleep(5)
    log.info(out)
    if not all(state in out for state in valid_states):
        log.error("Valid States are not found in the health check")
        return 1
    if build.startswith("4"):
        match = re.search(r"(\d+)\s+osds:\s+(\d+)\s+up\s\(\w+\s\w+\),\s(\d+)\sin", out)
    else:
        match = re.search(r"(\d+)\s+osds:\s+(\d+)\s+up,\s+(\d+)\s+in", out)
    cluster_status = json.loads(out)
    all_osds = cluster_status["osdmap"]["num_osds"]
    up_osds = cluster_status["osdmap"]["num_up_osds"]
    in_osds = cluster_status["osdmap"]["num_in_osds"]
    if num_osds != all_osds:
        log.error("Not all osd's are up. %s / %s" % (num_osds, all_osds))
        return 1
    if up_osds != in_osds:
        log.error("Not all osd's are in. %s / %s" % (up_osds, all_osds))
        return 1

    # attempt luminous pattern first, if it returns none attempt jewel pattern
    match = re.search(r"(\d+) daemons, quorum", out)
    if not match:
        match = re.search(r"(\d+) mons at", out)
    all_mons = cluster_status["monmap"]["num_mons"]
    if all_mons != num_mons:
        log.error("Not all monitors are in cluster")
        return 1
    if "HEALTH_ERR" in out:
        log.error("HEALTH in ERROR STATE")
        return 1
    return 0


def generate_repo_file(base_url, repos, cloud_type="openstack"):
    return Ceph.generate_repository_file(base_url, repos, cloud_type)


def get_iso_file_url(base_url):
    return Ceph.get_iso_file_url(base_url)


def create_ceph_conf(
    fsid,
    mon_hosts,
    pg_num="128",
    pgp_num="128",
    size="2",
    auth="cephx",
    pnetwork="172.16.0.0/12",
    jsize="1024",
):
    fsid = "fsid = " + fsid + "\n"
    mon_init_memb = "mon initial members = "
    mon_host = "mon host = "
    public_network = "public network = " + pnetwork + "\n"
    auth = "auth cluster required = cephx\nauth service \
            required = cephx\nauth client required = cephx\n"
    jsize = "osd journal size = " + jsize + "\n"
    size = "osd pool default size = " + size + "\n"
    pgnum = "osd pool default pg num = " + pg_num + "\n"
    pgpnum = "osd pool default pgp num = " + pgp_num + "\n"
    for mhost in mon_hosts:
        mon_init_memb = mon_init_memb + mhost.shortname + ","
        mon_host = mon_host + mhost.internal_ip + ","
    mon_init_memb = mon_init_memb[:-1] + "\n"
    mon_host = mon_host[:-1] + "\n"
    conf = "[global]\n"
    conf = (
        conf
        + fsid
        + mon_init_memb
        + mon_host
        + public_network
        + auth
        + size
        + jsize
        + pgnum
        + pgpnum
    )
    return conf


def setup_deb_repos(node, ubuntu_repo):
    node.exec_command(cmd="sudo rm -f /etc/apt/sources.list.d/*")
    repos = ["MON", "OSD", "Tools"]
    for repo in repos:
        cmd = (
            "sudo echo deb "
            + ubuntu_repo
            + "/{0}".format(repo)
            + " $(lsb_release -sc) main"
        )
        node.exec_command(cmd=cmd + " > " + "/tmp/{0}.list".format(repo))
        node.exec_command(
            cmd="sudo cp /tmp/{0}.list /etc/apt/sources.list.d/".format(repo)
        )
    ds_keys = [
        "https://www.redhat.com/security/897da07a.txt",
        "https://www.redhat.com/security/f21541eb.txt",
        # 'https://prodsec.redhat.com/keys/00da75f2.txt',
        # TODO: replace file file.corp.redhat.com/~kdreyer with prodsec.redhat.com when it's back
        "http://file.corp.redhat.com/~kdreyer/keys/00da75f2.txt",
        "https://www.redhat.com/security/data/fd431d51.txt",
    ]

    for key in ds_keys:
        wget_cmd = "sudo wget -O - " + key + " | sudo apt-key add -"
        node.exec_command(cmd=wget_cmd)
    node.exec_command(cmd="sudo apt-get update")


def setup_deb_cdn_repo(node, build=None):
    user = "redhat"
    passwd = "masked"
    num = build.split(".")[0]
    cmd = (
        "umask 0077; echo deb https://{user}:{passwd}@rhcs.download.redhat.com/{num}-updates/Tools "
        "$(lsb_release -sc) main | tee /etc/apt/sources.list.d/Tools.list".format(
            user=user, passwd=passwd, num=num
        )
    )
    node.exec_command(sudo=True, cmd=cmd)
    node.exec_command(
        sudo=True,
        cmd="wget -O - https://www.redhat.com/security/fd431d51.txt | apt-key add -",
    )
    node.exec_command(sudo=True, cmd="apt-get update")


def update_ca_cert(node, cert_url, out_file, timeout=120, check_ec=True):
    """
    Update CA cert in the nodes.
      by default options picked for RHEL platforms

    Args:
        node: node object
        cert_url: path to download certificate
        out_file: output file name
        timeout: timeout in seconds
        check_ec: bool by default true, checks the error code
    """
    output_dir = "/etc/pki/ca-trust/source/anchors/"
    update_cmd = "update-ca-trust extract"

    if node.pkg_type == "deb":
        output_dir = "/usr/local/share/ca-certificates/"
        update_cmd = "update-ca-certificates"

    download_cmd = f"curl -m 120 --fail {cert_url} -o {output_dir}{out_file}"
    for cmd in [download_cmd, update_cmd]:
        node.exec_command(
            sudo=True,
            cmd=cmd,
            timeout=timeout,
            check_ec=check_ec,
        )


def search_ethernet_interface(ceph_node, ceph_node_list):
    """
    Search interface on the given node node which allows every node in the cluster accesible by it's shortname.

    Args:
        ceph_node (ceph.ceph.CephNode): node where check is performed
        ceph_node_list(list): node list to check
    """
    return ceph_node.search_ethernet_interface(ceph_node_list)


def config_ntp(ceph_node, cloud_type="openstack"):
    """
    Configure NTP/Chronyc service based on the OS platform

    Args:
        ceph_node:      Ceph Node
        cloud_type:     IaaS provider
    """
    distro_info = ceph_node.distro_info
    distro_ver = distro_info["VERSION_ID"]
    key = "7" if distro_ver.split(".")[0] == "7" else "all"

    ntp_config = {
        "7": [
            "sed -i '/server*/d' /etc/ntp.conf",
            "echo 'server clock.corp.redhat.com iburst' | tee -a /etc/ntp.conf",
        ],
        "all": [
            "sed -i '/pool*/d;/server*/d' /etc/chrony.conf",
            "sed -i '1i server clock.corp.redhat.com iburst' /etc/chrony.conf",
        ],
    }
    if cloud_type not in ["ibmc", "baremetal"]:
        # IBM-Cloud hosted environments are configured via the DHCP client.
        # One exec instead of a round-trip per sub-command.
        ceph_node.exec_command(
            sudo=True, cmd=" && ".join(ntp_config[key]), long_running=True
        )

    ntp_run = {
        "7": [
            "ntpd -gq",
            "systemctl enable ntpd",
            "systemctl start ntpd",
            "ntpq -p",
            "ntpstat",
        ],
        "all": [
            "systemctl stop chronyd.service",
            "systemctl start chronyd.service",
            "chronyc makestep",
            "chronyc sources",
        ],
    }
    # One exec instead of a round-trip per sub-command (see above).
    ceph_node.exec_command(sudo=True, cmd=" && ".join(ntp_run[key]), long_running=True)

    return True


def get_ceph_versions(ceph_nodes, containerized=False):
    """
    Log and return the ceph or ceph-ansible versions for each node in the cluster.

    Args:
        ceph_nodes: nodes in the cluster
        containerized: is the cluster containerized or not

    Returns:
        A dict of the name / version pair for each node or container in the cluster
    """
    versions_dict = {}

    for node in ceph_nodes:
        try:
            if node.role == "installer":
                if node.pkg_type == "rpm":
                    out, rc = node.exec_command(cmd="rpm -qa | grep ceph-ansible")
                else:
                    out, rc = node.exec_command(cmd="dpkg -s ceph-ansible")
                log.info(out)
                versions_dict.update({node.shortname: out.rstrip()})

            else:
                if containerized:
                    containers = []
                    # client and grafana role not supported for ceph commands
                    if node.role == "client" or node.role == "grafana":
                        pass
                    else:
                        distro_info = node.distro_info
                        distro_ver = distro_info["VERSION_ID"]
                        if distro_ver.startswith("8"):
                            out, rc = node.exec_command(
                                sudo=True, cmd='podman ps --format "{{.Names}}"'
                            )
                        else:
                            out, rc = node.exec_command(
                                sudo=True, cmd='docker ps --format "{{.Names}}"'
                            )
                        containers = [
                            container
                            for container in out.split("\n")
                            if container != ""
                        ]
                        log.info("Containers: {}".format(containers))

                    for container_name in containers:
                        # node-exporter container not supported for ceph commands
                        if container_name != "node-exporter":
                            if distro_ver.startswith("8"):
                                out, rc = node.exec_command(
                                    sudo=True,
                                    cmd="sudo podman exec {container} ceph --version".format(
                                        container=container_name
                                    ),
                                )
                            else:
                                out, rc = node.exec_command(
                                    sudo=True,
                                    cmd="sudo docker exec {container} ceph --version".format(
                                        container=container_name
                                    ),
                                )
                        log.info(out)
                        versions_dict.update({container_name: out.rstrip()})

                else:
                    #  client and grafana role not supported for ceph commands
                    if node.role == "client" or node.role == "grafana":
                        pass
                    out, rc = node.exec_command(cmd="ceph --version")
                    output = out.rstrip()
                    log.info(output)
                    versions_dict.update({node.shortname: output})

        except CommandFailed:
            log.info("No ceph versions on {}".format(node.shortname))

    return versions_dict


def hard_reboot(gyaml, name=None):
    user = os.getlogin()
    if name is None:
        name = "ceph-" + user
    driver = get_openstack_driver(gyaml)
    for node in driver.list_nodes():
        if node.name.startswith(name):
            log.info("Hard-rebooting %s" % node.name)
            driver.ex_hard_reboot_node(node)

    return 0


def node_power_failure(gyaml, sleep_time=300, name=None):
    user = os.getlogin()
    if name is None:
        name = "ceph-" + user
    driver = get_openstack_driver(gyaml)
    for node in driver.list_nodes():
        if node.name.startswith(name):
            log.info("Doing power-off on %s" % node.name)
            driver.ex_stop_node(node)
            time.sleep(20)
            op = driver.ex_get_node_details(node)
            if op.state == "stopped":
                log.info("Node stopped successfully")
            time.sleep(sleep_time)
            log.info("Doing power-on on %s" % node.name)
            driver.ex_start_node(node)
            time.sleep(20)
            op = driver.ex_get_node_details(node)
            if op.state == "running":
                log.info("Node restarted successfully")
            time.sleep(20)
    return 0


def get_root_permissions(node, path):
    """
    Transfer ownership of root to current user for the path given. Recursive.
    Args:
        node(ceph.ceph.CephNode):
        path: file path
    """
    node.obtain_root_permissions(path)


def get_public_network(nodes):
    """Get the configured public network subnet from nodes in the cluster.

    Args:
        nodes: cluster nodes

    Returns:
        (str) public network subnet(s)
    """
    subnets = []
    for node in nodes:
        subnet = node.subnet
        if subnet and subnet not in subnets:
            subnets.append(subnet)
    return ",".join(subnets)


def get_public_network_ipv6(nodes):
    """Get IPv6 public network subnet(s) from nodes that have ipv6_subnet.
    Used only when cluster.use_ipv6 is True (OpenStack dual-stack).

    Args:
        nodes: cluster nodes (CephNode with optional ipv6_subnet)

    Returns:
        (str) comma-separated IPv6 CIDRs, or empty string if none
    """
    subnets = []
    for node in nodes:
        ipv6_sub = getattr(node, "ipv6_subnet", None)
        if ipv6_sub and ipv6_sub not in subnets:
            subnets.append(ipv6_sub)
    return ",".join(subnets)


def get_disk_info(node):
    """
    Get node disk(s) info

    Args:
        node: remote node object
    Returns:
        disks: remote disk details
    """
    _BOOT_DISK = "findmnt -v -n -T / -o SOURCE "
    _GET_DISKS = "lsblk -np -r -o {} "

    # get boot disk
    out, _ = node.exec_command(cmd="%s" % _BOOT_DISK)

    boot_disk = re.sub(r"\d", "", out)
    log.info("Boot disk found : %s", boot_disk)

    # get disk and skip boot disk
    headers = ["name", "type"]
    out, _ = node.exec_command(
        cmd="{} | grep disk".format(_GET_DISKS.format(",".join(headers)))
    )
    disks_info = out.strip().split("\n")

    disks = []
    for disk in list([x for x in disks_info if x]):
        disk_info = dict(list(zip(headers, re.split(r"\s+", disk))))
        disk_name = disk_info["name"]

        if boot_disk in disk_name:
            continue
        disks.append(disk_name)

    return disks


def get_node_by_id(cluster, node_name):
    """
    Fetch node using provided node substring::

        As per the naming convention used at VM creation, where each node.shortname
        is framed with hyphen("-") separated string as below, please refer
        ceph.utils.create_ceph_nodes definition
            "ceph-<name>-node1-<roles>"

            name: RHOS-D username or provided --instances-name
            roles: roles attached to node in inventory file

        In this method we use hyphen("-") appended to node_name string to try fetch exact node.
        for example,
            "node1" ----> "node1-"

        Note: But however if node_name doesn't follow naming convention as mentioned in
        inventory, the first searched node will be returned.
        for example,
            "node" ----> it might return any node which matched first, like node11.

        return None, If this cluster has no nodes with this substring.

    Args:
        cluster: ceph object
        node_name: node1        # try to use node<Id>
    Returns:
        node instance (CephVMNode)
    """
    for node in cluster.get_nodes():
        searches = re.findall(rf"{node_name}?\d*", node.hostname, re.IGNORECASE)
        for ele in searches:
            if ele == node_name:
                return node
        else:
            if node_name == node.id:
                return node


def get_nodes_by_ids(cluster, node_names):
    """
    Fetch nodes using provided substring of nodes

    Returns node list which matched node ID(eg., 'node1')
    else all nodes object list if node_names is empty.

    Args:
        cluster: ceph object
        node_names: node name list (eg., ['node1'])

    Returns:
        node_list: list of nodes
    """
    if not node_names:
        return cluster.get_nodes()

    nodes = []
    for name in node_names:
        node = get_node_by_id(cluster, name)
        if node:
            nodes.append(node)
    return nodes


def fetch_image_builds(version):
    """
    Fetch ceph container image builds

        1) Search Share path for ceph image under DEFAULT_OSBS_SERVER
        2) look for particular RHCS version json files.
        3) Sort builds based on timestamp and return builds.

    todo: Fix when upgrade scenario needs image from source path
    """
    try:
        cwd, c_list = fetch_listing(DEFAULT_OSBS_SERVER, timeout=60)
        assert c_list, "Container file(s) not found"
        c_list = [i for i in c_list if i.endswith("json")]

        builds = dict()
        for comp in c_list:
            if version in comp.name:
                dt = datetime.datetime.fromtimestamp(mktime(comp.modified)).timestamp()
                builds.update({dt: comp})

        builds = [builds[k] for k in sorted(builds)]

        return builds
    except AssertionError as err:
        log.warning(err)
        raise AssertionError(f"Ceph Image builds not found : {DEFAULT_OSBS_SERVER}")


def fetch_build(version, custom_build):
    """
    Fetch build details based on the custom build
    Args:
        version: rhceph version
        custom_build:

    Returns:
        ceph image and compose

    custom_build:
        latest_build: latest ceph image to be considered
        last_previous_build: last but one ceph image(n-1)

    todo: Fix when upgrade scenario needs image from source path
    """
    builds = fetch_image_builds(version)

    def get_build_details(build):
        build = requests.get(f"{DEFAULT_OSBS_SERVER}{build.name}", verify=False).json()
        return build.get("compose_url"), build.get("repository")

    # To fetch (N-1) ceph image and build compose
    if custom_build == "last_previous_build":
        if len(builds) < 2:
            raise AssertionError("Only one Ceph Image build found, needed N-1")
        return get_build_details(builds[-2])
    elif custom_build == "latest_build":
        return get_build_details(builds[-1])
    else:
        raise NotImplementedError


def translate_to_ip(clusters, cluster_name: str, string: str) -> str:
    """
    Return the string after replacing node_ip: <node> pattern with IP address of <node>.

    In this method, the pattern {node_ip:<cluster>#<node>} would be replaced with the
    value of node.ipaddress.

    Args:
        clusters:       Ceph cluster instance
        cluster_name:   Name of the cluster under test.
        string:         String that needs to be searched

    Return:
        String with node IDs replaced with IP addresses
    """
    replaced_string = string
    node_list = re.findall("{node_ip:(.+?)}", string)

    for node in node_list:
        node_ = node
        if "#" in node:
            cluster_name, node = node.split("#")

        node_ip = get_node_by_id(clusters[cluster_name], node).ip_address
        replacement_pattern = "{node_ip:" + node_ + "}"
        replaced_string = re.sub(replacement_pattern, node_ip, replaced_string)

    return replaced_string


def set_container_info(ceph_cluster, config, use_cdn, containerized):
    """
    Set container information in ansible configuration
    Args:
        ceph_cluster: ceph cluster object
        use_cdn: boolean to check CDN
        config: test config
        containerized: boolean indicates containerized build.
    Returns:
        ansi_config
    """
    ansi_config = dict()

    if use_cdn:
        ceph_cluster.use_cdn = True
        config["use_cdn"] = True
        ansi_config["ceph_origin"] = "repository"
        ansi_config["ceph_repository_type"] = "cdn"
    else:
        if containerized:
            ansi_config["ceph_docker_registry"] = config.get("ceph_docker_registry")
            ansi_config["ceph_docker_image"] = config.get("ceph_docker_image")
            ansi_config["ceph_docker_image_tag"] = config.get("ceph_docker_image_tag")
    return ansi_config


def is_legacy_container_present(ceph_cluster):
    """
    Verifies if any legacy containers are present in any of the nodes in the cluster
    Args:
        ceph_cluster: The ceph_cluster object

    Returns:
        True if legacy containers are present in any of the nodes, else False
    """
    for node in ceph_cluster.get_nodes(ignore="client"):
        out, err = node.exec_command(cmd="cephadm ls", sudo=True)
        legacy_services = [x for x in loads(out) if x["style"] == "legacy"]
        if legacy_services:
            log.info(
                f"Legacy services present in cephadm node {node.hostname} after adopting the cluster"
            )
            return True

    return False


def systemctl(node, op, unit):
    """Execute systemctl command operation(op) on specific service unit.

    Args:
        node: node to execute command
        op: systemctl supported action (ex., start|stop|enable|disable..,)
        unit: unit service-name

    Returns:
        out, err

    """
    cmd_ = f"systemctl {op} {unit}.service"
    out, err = node.exec_command(cmd=cmd_, sudo=True)
    log.info(out)
    return out, err


def host_shutdown(gyaml, name) -> bool:
    """
    Method to shut down the openstack instance
    Args:
        gyaml: openstack credentials to be used
        name: Name of the host to be operated upon
    Return:
        Pass -> True ( host shutdown successfully )
        Fail -> False ( Host not shutdown )
    """
    driver = get_openstack_driver(gyaml)
    pattern = re.compile(name, re.IGNORECASE)
    for node in driver.list_nodes():
        if pattern.search(node.name):
            log.debug("Doing power-off on %s" % node.name)
            driver.ex_stop_node(node)
            time.sleep(20)
            op = driver.ex_get_node_details(node)
            if op.state == "stopped":
                log.info(f"Node: {name} stopped successfully")
                return True
            else:
                log.error(f"Failed to stop host {name}")
                return False
    log.error(f"node {name} not found in the list obtained from driver")
    return False


def host_restart(gyaml, name) -> bool:
    """
    Method to restart the openstack instance
    Args:
        gyaml: openstack credentials to be used
        name: Name of the host to be operated upon
    Return:
        Pass -> True ( host re-start successfully )
        Fail -> False ( Host could not be restarted )
    """
    driver = get_openstack_driver(gyaml)
    pattern = re.compile(name, re.IGNORECASE)
    for node in driver.list_nodes():
        if pattern.search(node.name):
            log.debug("Doing power-on on %s" % node.name)
            driver.ex_start_node(node)
            time.sleep(20)
            op = driver.ex_get_node_details(node)
            if op.state == "running":
                log.info(f"Node {name} restarted successfully")
                return True
            else:
                log.error(f"Failed to start node : {name}")
                return False
    log.error(f"node {name} not found in the list obtained from driver")
    return False


def find_vm_node_by_hostname(ceph_cluster, target_hostname):
    """
    Find and return the vm_node object based on the target hostname.
    Args:
        ceph_cluster (Ceph): The Ceph cluster object containing the node list.
        target_hostname (str): The hostname to search for.
    Returns:
        The vm_node object if found, otherwise None.
    """
    return next(
        (
            getattr(node, "vm_node", None)
            for node in ceph_cluster.node_list
            if getattr(node, "hostname", None) == target_hostname
        ),
        None,
    )


def is_client(ceph_node):
    """
    Return True if client node else False
    """
    return len(ceph_node.role.role_list) == 1 and "client" in ceph_node.role.role_list


def enable_coredump(node):
    """
    Method to enable coredump collection
    Refer: https://bugzilla.redhat.com/show_bug.cgi?id=2170213#c1
    Args:
        node: ceph node object
    Returns:
        None
    """
    log.info("Enabling coredump collection on %s" % node.hostname)
    # One exec instead of a round-trip per sub-command: at fleet scale the
    # per-exec SSH overhead of one-liners adds real wall-clock.
    out, err = node.exec_command(
        sudo=True,
        cmd=(
            "test -e /etc/systemd/system.conf || "
            "touch /etc/systemd/system.conf; "
            "echo 'fs.suid_dumpable = 2' >> /etc/sysctl.conf && "
            "sysctl -p && "
            "sed -i '/DefaultLimitCORE/d' /etc/systemd/system.conf && "
            "echo 'DefaultLimitCORE=infinity' >> /etc/systemd/system.conf && "
            "systemctl daemon-reexec"
        ),
    )
    log.info("Out: %s \n Err: %s" % (out, err))


def get_daemon_versions(
    node, daemon_type: str, daemon_id: str = None
) -> Tuple[str, str]:
    """
    Method to get a ceph daemon's versions.
    This function requires a CephAdmin node object
    instead of a generic ceph node object.
    Use node.shell() method instead of exec_command().
    Note that in case multiple versions of input daemon type exist, \
    this method returns version of the first entry.
    Args:
        node: cephAdmin node object having cephadm package
        daemon_type: The type of ceph daemon e.g. mgr, mon, osd, etc
        daemon_id: name or id of ceph daemon e.g. 0, ceph-name-dc0dxh-node2
    Returns:
        a tuple of (common_version, downstream_version)
        e.g. 20.2.1,9.9.1.0
    """
    if daemon_id:
        out = get_daemon_metadata(node, daemon_type, daemon_id)
    else:
        out, _ = node.shell(args=["ceph versions -f json"])
    try:
        ceph_versions = json.loads(out)
    except json.JSONDecodeError as e:
        log.exception(e)
        raise

    if daemon_id and ceph_versions.get("ceph_version"):
        daemon_ver_text = ceph_versions["ceph_version"]
        return extract_ceph_version(daemon_ver_text), extract_version(daemon_ver_text)
    if ceph_versions.get(daemon_type):
        daemon_ver_text = next(iter(ceph_versions[daemon_type]))
        return extract_ceph_version(daemon_ver_text), extract_version(daemon_ver_text)

    log.warning("No versions found for %s", daemon_type)
    return "", ""


def get_daemon_metadata(node, daemon_type: str, daemon_id: str = None):
    """
    Method to fetch the metadata for any daemon
    If daemon id is not provided, return complete output of
    ceph <daemon_type> metadata
    Args:
        node: ceph node object having cephadm package
        daemon_type: The type of ceph daemon e.g. mgr, mon, osd, etc
        daemon_id: name or id of ceph daemon e.g. 0, ceph-name-dc0dxh-node2
    Returns:
        metadata (List) -> If daemon_id is not provided
        metadata (Dict) -> If daemon_id is provided
        None if metadata is not found
    """
    log.debug("Passed daemon type : %s, Daemon ID : %s", daemon_type, daemon_id)
    base_cmd = f"ceph {daemon_type} metadata "
    if daemon_id is not None:
        base_cmd += daemon_id

    for _ in range(3):
        try:
            out, _ = node.shell(args=[base_cmd])
            break
        except Exception as e:
            debug_msg = f"Passed daemon type : {daemon_type}, Daemon ID : {daemon_id}, Error : {e}"
            log.debug(debug_msg)
            log.warning("ceph metadata command failed. retrying after 30 seconds.")
            time.sleep(30)
    else:
        log.debug("Metadata command execution failed 3 consecutive tries")
        return None

    if out is None:
        log.error(
            "Metadata info for the input daemon: %s.%s not found",
            daemon_type,
            daemon_id,
        )
    return out


def mgr_accept_license(node, img):
    """
    Method to accept IBM ceph license
    Args:
        node: cephadm(CephAdmin) node object
        img: ibm ceph image for which license is to be accepted
    Returns: None
    """
    mgr_version_common, mgr_version_downstream = get_daemon_versions(
        node=node, daemon_type="mgr"
    )
    log.debug("MGR common version: %s", mgr_version_common)
    log.debug("MGR downstream version: %s", mgr_version_downstream)
    common_ver_check = mgr_version_common and Version(mgr_version_common) >= Version(
        "20.2.1"
    )
    downstream_ver_check = mgr_version_downstream and Version(
        mgr_version_downstream
    ) >= Version("9.9.1.0")
    if common_ver_check or downstream_ver_check:
        license_cmd = f"ceph orch accept-license --image {img}"
        try:
            out, _ = node.shell(args=[license_cmd])
            log.debug(out)
            log.info("Successfully accepted license for image: %s", img)
        except Exception as e:
            log.error("Failed to accept license for image %s: %s", img, e)
            raise
