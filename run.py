#!/usr/bin/env python3

import datetime
import importlib
import json
import os
import pickle
import re
import sys
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from copy import deepcopy
from getpass import getuser

import requests
import yaml
from docopt import docopt
from libcloud.common.types import LibcloudError

import init_suite
from ceph.ceph import Ceph, CephNode
from ceph.clients import WinNode
from ceph.utils import (
    cleanup_ceph_nodes,
    cleanup_ibmc_ceph_nodes,
    create_aws_ceph_nodes,
    create_baremetal_ceph_nodes,
    create_ceph_nodes,
    create_ibmc_ceph_nodes,
    create_ocpvirt_ceph_nodes,
    create_onecloud_ceph_nodes,
)
from cephci.cluster_info import collect_ceph_coredumps, get_ceph_var_logs
from cephci.utils.build_info import CephTestManifest
from cli.performance.memory_and_cpu_utils import (
    start_logging_processes,
    stop_logging_process,
    upload_mem_and_cpu_logger_script,
)
from compute.aws_ec2 import cleanup_aws_ceph_nodes
from compute.onecloud import cleanup_onecloud_ceph_nodes, expand_private_key_path
from compute.openshift import cleanup_ocpvirt_ceph_nodes, resolve_ocpvirt_credentials
from utility import sosreport
from utility.log import Log
from utility.polarion import post_to_polarion
from utility.retry import retry
from utility.utils import (  # ReportPortal,
    check_build_overrides,
    compose_container_image,
    create_run_dir,
    create_unique_test_name,
    email_results,
    generate_unique_id,
    magna_url,
    resolve_use_ipv6,
    setup_cluster_access,
    validate_conf,
    validate_image,
)
from utility.xunit import create_xunit_results

doc = """
A simple test suite wrapper that executes tests based on yaml test configuration

 Usage:
  run.py (--rhbuild BUILD | --release ceph_release)
        (--platform <name>)
        (--suite <FILE>)...
        (--global-conf FILE | --cluster-conf FILE)
        [--cloud <openstack> | <ibmc> | <aws> | <baremetal> | <onecloud> | <ocpvirt>]
        [--build <name>]
        [--inventory FILE]
        [--ssh-private-key <path>]
        [--ssh-pub-key <path>]
        [--osp-cred <file>]
        [--rhs-ceph-repo <repo>]
        [--add-repo <repo>]
        [--kernel-repo <repo>]
        [--store | --reuse <file>]
        [--skip-cluster]
        [--skip-subscription]
        [--docker-registry <registry>]
        [--docker-image <image>]
        [--docker-tag <tag>]
        [--insecure-registry]
        [--post-results]
        [--upstream-build <upstream-build>]
        [--log-level <LEVEL>]
        [--log-dir  <directory-name>]
        [--instances-name <name>]
        [--osp-image <image>]
        [--filestore]
        [--use-ec-pool <k,m>]
        [--hotfix-repo <repo>]
        [--skip-version-compare]
        [--custom-config <key>=<value>]...
        [--custom-config-file <file>]
        [--xunit-results]
        [--enable-eus]
        [--skip-enabling-rhel-rpms]
        [--skip-sos-report]
        [--skip-tc <items>]
        [--monitor-performance]
        [--disable-console-log]
        [--product <community> | <redhat> | <ibm>]
        [--dashboard-repo <path>]
        [--dashboard-marker <expr>]
  run.py --cleanup=name --osp-cred <file> [--cloud <str>]
        [--log-level <LEVEL>]
        [--custom-config <key>=<value>]...

Options:
  -h --help                         show this screen
  -v --version                      run version
  -s <smoke> --suite <smoke>        test suite to run
                                    eg: -s smoke or -s rbd
  -f <tests> --filter <tests>       filter tests based on the patter
                                    eg: -f 'rbd' will run tests that have 'rbd'
  --global-conf <file>              global cloud configuration file
  --cluster-conf <file>             cluster configuration file
  --inventory <file>                hosts inventory file
  --ssh-private-key <path>          Path to the private key used to access the
                                    systems as cephuser
  --ssh-pub-key <path>              Path to the public key authorized for
                                    cephuser and root on the systems
  --cloud <cloud_type>              cloud type (openstack|ibmc|aws|baremetal|onecloud|ocpvirt) [default: openstack]
  --osp-cred <file>                 openstack credentials as separate file
  --rhbuild <1.3.0>                 ceph downstream version
                                    eg: 1.3.0, 2.0, 2.1 etc
                                    Depreciated in favor of --release
  --release <ceph_version>          Ceph version. It can be download stream or
                                    upstream distinct name.
  --build <nightly>                 Type of build to be use for testing
                                    eg: nightly|stable|released|zX
                                    [default: released]
  --upstream-build <upstream-build> eg: quincy|pacific
                                    Depreciated in favor of --release
  --platform <rhel-8>               select platform version eg., rhel-8, rhel-7
  --rhs-ceph-repo <repo>            location of rhs-ceph repo
                                    Top level location of compose
  --add-repo <repo>                 Any additional repo's need to be enabled
  --kernel-repo <repo>              Zstream Kernel Repo location
  --store                           store the current vm state for reuse
  --reuse <file>                    use the stored vm state for rerun
  --skip-cluster                    skip cluster creation from ansible/ceph-deploy
  --skip-subscription               skip subscription manager if using beta rhel images
  --docker-registry <registry>      Docker registry, default value is taken from ansible
                                    config
  --docker-image <image>            Docker image, default value is taken from ansible
                                    config
  --docker-tag <tag>                Docker tag, default value is 'latest'
  --insecure-registry               Disable security check for docker registry
  --post-results                    Post results to polarion, needs Polarion IDs
                                    in test suite yamls. Requires config file, see
                                    README.
  --log-level <LEVEL>               Set logging level
  --log-dir <LEVEL>                 Set log directory
  --instances-name <name>           Name that will be used for instances creation
  --osp-image <image>               Image for osp instances, default value is taken from
                                    conf file
  --filestore                       To specify filestore as osd object store
  --use-ec-pool <k,m>               To use ec pools instead of replicated pools
  --hotfix-repo <repo>              To run sanity on hotfix build
  --skip-version-compare            Skip verification that ceph versions change post
                                    upgrade
  -c --custom-config <name>=<value> Add a custom config key/value to ceph_conf_overrides
                                    Cephadm ODF/Rook-like profile (opt-in via -c)
                                    apply-odf-defaults=true merges
                                    conf/tentacle/rook/odf_rook_defaults.yaml into
                                    bootstrap --config (OSDMap ratios, ms_bind_msgr1=false,
                                    RBD ms_mode); v2-only mon set-addrs runs at end of
                                    bootstrap.py, after test_cephadm deploy,
                                    tests/ceph_installer/deploy_rook_defaults_ceph.py
                                    after mon apply, and in
                                    tests/cephadm/test_mon.py after mon apply.
                                    apply-odf-topology=true is DO-NOT-USE (legacy
                                    zone CRUSH path); use deploy_rook_defaults_ceph.py
                                    for rack+ssd topology instead.
                                    verify-odf-defaults=true checks config/osd/mon dump.
  --custom-config-file <file>       Add custom config yaml to ceph_conf_overrides
  --xunit-results                   Create xUnit result file for test suite run
                                    [default: false]
  --enable-eus                      Enables EUS rpms on EUS suppored distro
                                    [default: false]
  --skip-enabling-rhel-rpms         skip adding rpms from subscription if using beta
                                    rhel images for Interop runs
  --skip-sos-report                 Enables to collect sos-report on test suite failures
                                    [default: false]
  --skip-tc <items>                 skip test case provided in comma seperated fashion
  --monitor-performance             Monitor performance and CPU usage on all/required nodes
                                    for every test and collects data to specified dir
  --disable-console-log             To stopping logging to console
                                    [default: false]
  --product <product>               The edition of Ceph. Accepted values are
                                    community, redhat and ibm
  --dashboard-repo <path>           Checkout of ceph_dashboard_api_automation.
                                    eg: --dashboard-repo ~/ceph_dashboard_api_automation
                                    When set, pytest runs after a successful
                                    deploy. Omit it to keep the existing run.py
                                    behavior.
  --dashboard-marker <expr>         pytest -m expression. Required with
                                    --dashboard-repo. Quote expressions that
                                    contain spaces.
                                    eg: --dashboard-marker "p0 and readonly"
"""
log = Log()
test_names = []
run_summary = {}


class CephCIArgumentError(Exception):
    pass


@retry(LibcloudError, tries=5, delay=15)
def create_nodes(
    conf,
    inventory,
    osp_cred,
    run_id,
    cloud_type="openstack",
    instances_name=None,
    enable_eus=False,
    custom_config=None,
    platform=None,
    ssh_private_key=None,
    ssh_pub_key=None,
):
    """Creates the system under test environment.

    Args:
        conf            Platform
        inventory       Test environment
        osp_cred        Platform access information
        run_id          execution identifier
        cloud_type      The platform to be used for deployment.
        instances_name  system names
        enable_eus      Extended OS support
        custom_config   list of <key>=<value>
        platform        RHEL platform (e.g. rhel-9, rhel-10) for OneCloud image selection
        ssh_private_key Overrides the private key used to access the systems
        ssh_pub_key     Public key content authorized for cephuser and root;
                        used to guarantee root access on the systems

    Notes:
        use custom_config to specify the environments or configuration to
        be used when using generic inventory files. Ensure to prefix the
        platform. For exmaple

            --custom-config ibmc_vpc=ci-vpc-01
            --custom-config ibmc_profile=bx2-2x8
            --custom-config ocpvirt_namespace=rdu3_ceph_jenkins
            --custom-config ocpvirt_profile=cx1.2xlarge  # optional; default o1.large
            # or custom sizing (mutually exclusive with ocpvirt_profile):
            # --custom-config ocpvirt_cpu=4 --custom-config ocpvirt_memory=16Gi
            --custom-config openstack_vm_profile=c1.standard.xl
            --custom-config openstack_networks=provider_net_cci_1
            --custom-config use_ipv6=true
            # node-parallel bootstrap pacing (ceph_admin loops, install_prereq)
            --custom-config parallel_spawn_interval=2
            --custom-config parallel_max_worker=50

        If these values are not provided then the defaults would be used.
        openstack_networks (single or comma-separated) overrides cluster conf for all OpenStack VMs.
        The defaults are the ones used in the example.
    """

    validate_conf(conf)
    validate_image(conf, cloud_type)
    if cloud_type == "openstack":
        cleanup_ceph_nodes(osp_cred, instances_name)
    elif cloud_type == "ibmc":
        cleanup_ibmc_ceph_nodes(osp_cred, instances_name, custom_config=None)
    elif cloud_type == "aws":
        cleanup_aws_ceph_nodes(osp_cred, instances_name, custom_config=None)
    elif cloud_type == "onecloud":
        cleanup_onecloud_ceph_nodes(
            osp_cred, instances_name, custom_config=custom_config
        )
    elif cloud_type == "ocpvirt":
        cleanup_ocpvirt_ceph_nodes(
            osp_cred, instances_name, custom_config=custom_config
        )

    ceph_cluster_dict = {}
    clients = []
    for cluster in conf.get("globals"):
        if cloud_type == "openstack":
            ceph_vmnodes = create_ceph_nodes(
                cluster,
                inventory,
                osp_cred,
                run_id,
                instances_name,
                enable_eus=enable_eus,
                custom_config=custom_config,
            )
        elif cloud_type == "ibmc":
            ceph_vmnodes = create_ibmc_ceph_nodes(
                cluster, inventory, osp_cred, run_id, instances_name, custom_config
            )
        elif cloud_type == "aws":
            ceph_vmnodes = create_aws_ceph_nodes(
                cluster, inventory, osp_cred, run_id, instances_name, custom_config
            )
        elif cloud_type == "onecloud":
            ceph_vmnodes = create_onecloud_ceph_nodes(
                cluster,
                inventory,
                osp_cred,
                run_id,
                instances_name,
                custom_config,
                platform=platform,
            )
        elif cloud_type == "ocpvirt":
            ceph_vmnodes = create_ocpvirt_ceph_nodes(
                cluster, inventory, osp_cred, run_id, instances_name, custom_config
            )
        elif "baremetal" in cloud_type:
            ceph_vmnodes = create_baremetal_ceph_nodes(cluster)
        else:
            log.error(f"Unknown cloud type: {cloud_type}")
            raise AssertionError("Unsupported test environment.")

        # Resolve use_ipv6 before building nodes so CephNode can use it for SSH when requested
        use_ipv6 = resolve_use_ipv6(custom_config, cloud_type, osp_cred)

        ceph_nodes = []
        # OneCloud creds: globals.onecloud-credentials (osp-cred) or credentials.cloud.onecloud (cephci.yaml)
        onecloud_cfg = {}
        if cloud_type == "onecloud":
            glbs = osp_cred.get("globals") or {}
            onecloud_cfg = (
                (glbs.get("onecloud-credentials") if isinstance(glbs, dict) else {})
                or ((osp_cred.get("credentials") or {}).get("cloud") or {}).get(
                    "onecloud"
                )
                or {}
            )
            log.info(
                "OneCloud auth: private_key_path=%s",
                onecloud_cfg.get("private_key_path", "(none)"),
            )
        for node in ceph_vmnodes.values():
            private_key_path = ""
            private_key_password = None
            bootstrap_key_path = ""
            bootstrap_key_password = ""
            ssh_username = "cephuser"
            root_username = None  # None = use default "root"

            if cloud_type == "openstack":
                glbs = osp_cred.get("globals") or {}
                os_cfg = glbs.get("openstack-credentials") or {}
                private_key_path = os_cfg.get("private_key_path", "")
                private_key_password = os_cfg.get("private_key_password")
                private_ip = node.get_private_ip()
                ceph_nodename = node.node.name
            elif "baremetal" in cloud_type:
                private_key_path = node.private_key if node.private_key else ""
                private_ip = node.ip_address
                ceph_nodename = node.hostname
            elif cloud_type == "ibmc":
                glbs = osp_cred.get("globals")
                ibmc = glbs.get("ibm-credentials")
                private_key_path = ibmc.get("private_key_path")
                private_ip = node.ip_address
                ceph_nodename = node.hostname
            elif cloud_type == "aws":
                glbs = osp_cred.get("globals")
                aws_cfg = glbs.get("aws-credentials")
                private_key_path = aws_cfg.get("private_key_path", "")
                private_ip = node.ip_address
                ceph_nodename = node.hostname
            elif cloud_type == "ocpvirt":
                ocp_cfg = resolve_ocpvirt_credentials(osp_cred, custom_config)
                private_key_path = ocp_cfg.get("private_key_path", "")
                private_ip = node.ip_address
                ceph_nodename = node.hostname
            elif cloud_type == "onecloud":
                private_ip = node.ip_address
                ceph_nodename = node.hostname
                onecloud_ssh_user = onecloud_cfg.get("ssh_user", "onecloud-user")
                bootstrap_key_path = expand_private_key_path(
                    onecloud_cfg.get("bootstrap_key_path", "")
                )
                bootstrap_key_password = onecloud_cfg.get("bootstrap_key_password", "")
                ssh_username = onecloud_ssh_user
                root_username = onecloud_ssh_user
                private_key_path = onecloud_cfg.get("private_key_path", "")
                private_key_password = onecloud_cfg.get("private_key_password")

            # SSH access overrides provided via the CLI
            if ssh_private_key:
                private_key_path = ssh_private_key

            private_key_path = (
                expand_private_key_path(private_key_path) if private_key_path else ""
            )

            if node.role == "win-iscsi-clients":
                clients.append(
                    WinNode(ip_address=node.ip_address, private_ip=private_ip)
                )
            else:
                # IPv6 attrs only when available (OpenStack dual-stack); other envs have no ipv6_* on node
                ipv6_address = getattr(node, "ipv6_address", None)
                ipv6_subnet = getattr(node, "ipv6_subnet", None)
                ceph = CephNode(
                    username=ssh_username,
                    root_username=root_username,
                    private_key_path=private_key_path,
                    private_key_password=private_key_password,
                    bootstrap_key_path=bootstrap_key_path,
                    bootstrap_key_password=bootstrap_key_password,
                    ssh_pub_key=ssh_pub_key,
                    role=node.role,
                    no_of_volumes=node.no_of_volumes,
                    ipv4_address=node.ip_address,
                    ipv4_subnet=node.subnet,
                    private_ip=private_ip,
                    hostname=node.hostname,
                    ceph_vmnode=node,
                    ceph_nodename=ceph_nodename,
                    id=node.id,
                    ipv6_address=ipv6_address,
                    ipv6_subnet=ipv6_subnet,
                    use_ipv6=use_ipv6,
                )
                ceph_nodes.append(ceph)

        cluster_name = cluster.get("ceph-cluster").get("name", "ceph")
        ceph_cluster_dict[cluster_name] = Ceph(cluster_name, ceph_nodes)

        # Drive IPv6 when requested via --custom-config use_ipv6=true (any infra)
        ceph_cluster_dict[cluster_name].use_ipv6 = use_ipv6

        # Set the network attributes of the cluster
        # ToDo: Support other providers like openstack and IBM-C
        if "baremetal" in cloud_type:
            ceph_cluster_dict[cluster_name].networks = deepcopy(
                cluster.get("ceph-cluster", {}).get("networks", {})
            )

    # TODO: refactor cluster dict to cluster list
    log.info("Done creating osp instances")
    log.info("Waiting for Floating IPs to be available")
    if cloud_type == "onecloud":
        wait_sec = 75
        log.info("OneCloud: sleeping %ds for VM readiness", wait_sec)
        time.sleep(wait_sec)
    else:
        log.info("Sleeping 15 Seconds")
        time.sleep(15)

    # Connect all VMs concurrently; see _run_on_nodes for why.
    instances = [
        instance for cluster in ceph_cluster_dict.values() for instance in cluster
    ]
    _run_on_nodes(instances, lambda instance: instance.connect(), "SSH connect")

    return ceph_cluster_dict, clients


def _run_on_nodes(nodes, fn, label):
    """Run fn(node) across the fleet concurrently.

    Per-node SSH work (connects, reconnects, command distribution) is I/O
    bound and independent per node: every node owns its own
    SSHConnectionManager objects and paramiko clients, so a sequential loop
    only serializes the round-trips — which dominates the wall-clock time on
    large fleets (200+ VMs). All nodes are attempted; failures are aggregated
    into one error listing the unreachable nodes. Tune the worker count via
    CEPHCI_CONNECT_CONCURRENCY (default 32).
    """
    nodes = list(nodes)
    if not nodes:
        return
    max_workers = min(
        len(nodes), int(os.environ.get("CEPHCI_CONNECT_CONCURRENCY", "32"))
    )
    log.info("%s: %d nodes (concurrency: %d)", label, len(nodes), max_workers)
    connected = 0
    failures = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fn, node): node for node in nodes}
        for future in as_completed(futures):
            node = futures[future]
            try:
                future.result()
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as err:  # noqa: broad - report per node
                failures.append((node, err))
                log.error(
                    "%s failed for %s (%s): %s",
                    label,
                    getattr(node, "vmname", "?"),
                    getattr(node, "ip_address", "?"),
                    err,
                )
            else:
                connected += 1
                if connected % 10 == 0:
                    log.info("%s: %d/%d nodes done", label, connected, len(nodes))
    if failures:
        details = ", ".join(
            f"{getattr(node, 'vmname', '?')} "
            f"({getattr(node, 'ip_address', '?')}): {err}"
            for node, err in failures
        )
        raise AssertionError(
            f"{label} failed on {len(failures)} of {len(nodes)} nodes: {details}"
        )


def print_results(tc):
    header = "\n{name:<30s}   {desc:<60s}   {duration:<30s}   {status:<15s}    {comments:>15s}".format(
        name="TEST NAME",
        desc="TEST DESCRIPTION",
        duration="DURATION",
        status="STATUS",
        comments="COMMENTS",
    )
    print(header)
    for test in tc:
        if test.get("duration"):
            dur = str(test["duration"])
        else:
            dur = "0s"

        name = test["name"]
        desc = test["desc"] or "None"
        status = test["status"]
        comments = test["comments"]
        line = f"{name:<30.30s}   {desc:<60.60s}   {dur:<30s}   {status:<15s}   {comments:>15s}"

        print(line)


def load_file(file_name):
    """Retrieve yaml data content from file."""
    file_path = os.path.abspath(file_name)
    with open(file_path, "r") as conf_:
        content = yaml.safe_load(conf_)

    return content


def configure_ssh_user(inventory: dict, pub_key: str) -> None:
    """
    Authorize the provided public key for cephuser and root in the inventory's
    cloud-init configuration.

    The framework accesses the systems as cephuser (and root for privileged
    operations), hence the key is authorized for both. A missing cephuser
    entry is created along with its primary group and passwordless sudo
    privileges.

    Args:
        inventory:  content of the inventory file
        pub_key:    public key content (single line) to authorize
    """
    instance = inventory.setdefault("instance", {})

    try:
        cloud_config = yaml.safe_load(instance.get("setup") or "") or {}
    except yaml.YAMLError as err:
        raise RuntimeError(f"Invalid cloud-config in the inventory: {err}")

    if not isinstance(cloud_config, dict):
        raise RuntimeError("The inventory instance setup is not a valid cloud-config.")

    # Ensure the primary group of cephuser exists
    groups = cloud_config.get("groups") or []
    if "cephuser" not in groups:
        groups.append("cephuser")
        cloud_config["groups"] = groups

    users = cloud_config.get("users") or []

    def _user_entry(name, defaults):
        entry = next(
            (
                user
                for user in users
                if isinstance(user, dict) and user.get("name") == name
            ),
            None,
        )
        if entry is None:
            entry = {"name": name, **defaults}
            users.append(entry)
        return entry

    ceph_user = _user_entry(
        "cephuser",
        {
            "primary-group": "cephuser",
            "sudo": "ALL=(ALL) NOPASSWD:ALL",
            "shell": "/bin/bash",
        },
    )
    ceph_keys = ceph_user.setdefault("ssh-authorized-keys", [])
    if pub_key not in ceph_keys:
        ceph_keys.append(pub_key)

    # The framework connects as root as well, hence the key must be authorized
    # for root too.
    root_user = _user_entry("root", {})
    root_keys = root_user.setdefault("ssh-authorized-keys", [])
    if pub_key not in root_keys:
        root_keys.append(pub_key)

    cloud_config["users"] = users
    cloud_config["disable_root"] = False

    content = yaml.safe_dump(cloud_config, sort_keys=False, default_flow_style=False)
    instance["setup"] = f"#cloud-config\n{content}"


def get_tier_level(files: str) -> str:
    """
    Retrieves the RHCS QE tier level based on the suite path or filename.

    The argument contains "::" as a separate for multiple test suite execution. The
    understanding in both the cases is that, the qe stage is provided at the starting
    of the filename or directory.

    Supported formats are

        tier_0/
        tier-1/
        tier_0_rgw.yhaml
        tier-1_cephadm.yaml

    Args:
        files (str):    The suite files passed for execution.

    Returns:
        (str) Tier level
    """
    file = files.split("::")[0]
    file_name = file.split("/")[-1]

    if file_name.startswith("tier_"):
        return "-".join(file_name.split("_")[0:2])

    if file_name.startswith("tier-"):
        return file_name.split("_")[0]

    return "Unknown"


def get_html_page(url: str) -> str:
    """Returns the content of the provided link."""
    resp = requests.get(url, verify=False)

    try:
        if resp.ok:
            return resp.text
    except BaseException as be:  # noqa
        log.debug(f"Failed to retrieve contents at {url}")

    return ""


def run(args):
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    # Mandatory arguments
    rhbuild = args.get("--release") or args["--rhbuild"]
    suite_files = args["--suite"]

    glb_file = args.get("--global-conf")
    if args.get("--cluster-conf"):
        glb_file = args["--cluster-conf"]

    # Deciders
    reuse = args.get("--reuse")
    cloud_type = args.get("--cloud")

    # These are not mandatory options
    inventory_file = args.get("--inventory")
    osp_cred_file = args.get("--osp-cred")

    # OneCloud: default to osp-cred-ci-2.yaml when --osp-cred not provided
    if cloud_type == "onecloud" and osp_cred_file is None:
        default_osp_cred = os.path.expanduser("~/osp-cred-ci-2.yaml")
        if os.path.exists(default_osp_cred):
            osp_cred_file = default_osp_cred

    osp_cred = load_file(osp_cred_file) if osp_cred_file else dict()

    cleanup_name = args.get("--cleanup")

    # Optional dashboard pytest. Absent flags leave deploy-only runs unchanged.
    # Reject a bad checkout before any VM is created.
    dashboard_repo = None
    if not cleanup_name:
        from utility.dashboard_pytest import (
            DashboardPytestError,
            validate_dashboard_pytest_args,
        )

        try:
            dashboard_repo = validate_dashboard_pytest_args(
                args.get("--dashboard-repo"), args.get("--dashboard-marker")
            )
        except DashboardPytestError as exc:
            print("Error: %s" % exc)
            return 1

    # Set log directory and get absolute path
    console_log_level = args.get("--log-level")
    log_directory = args.get("--log-dir")
    disable_console_log = args.get("--disable-console-log") or False
    post_to_report_portal = args.get("--report-portal")

    # Get Perf and CPU mon param
    enable_perf_mon = args.get("--monitor-performance") or False

    # jenkin job url
    jenkin_job_url = os.environ.get("BUILD_URL")

    run_id = generate_unique_id(length=6)

    run_dir = create_run_dir(run_id, log_directory)

    log.configure_logger("startup", run_dir, disable_console_log)

    if console_log_level:
        log.logger.setLevel(console_log_level.upper())

    run_start_time = datetime.datetime.now()
    trigger_user = getuser()

    build = None
    base_url = None
    docker_registry = None
    docker_image = None
    docker_tag = None

    ceph_name = None

    if cleanup_name and not osp_cred:
        raise Exception("Need cloud credentials to perform cleanup.")

    if cleanup_name:
        if cloud_type == "openstack":
            cleanup_ceph_nodes(osp_cred, cleanup_name)
        elif cloud_type == "ibmc":
            cleanup_ibmc_ceph_nodes(
                osp_cred, cleanup_name, custom_config=args.get("--custom-config")
            )
        elif cloud_type == "aws":
            cleanup_aws_ceph_nodes(
                osp_cred, cleanup_name, custom_config=args.get("--custom-config")
            )
        elif cloud_type == "onecloud":
            cleanup_onecloud_ceph_nodes(
                osp_cred, cleanup_name, custom_config=args.get("--custom-config")
            )
        elif cloud_type == "ocpvirt":
            cleanup_ocpvirt_ceph_nodes(
                osp_cred, cleanup_name, custom_config=args.get("--custom-config")
            )
        else:
            log.warning("Unknown cloud type.")

        return 0

    if glb_file is None and not reuse:
        raise Exception("Unable to gather information about cluster layout.")

    if (
        osp_cred_file is None
        and not reuse
        and cloud_type in ["openstack", "ibmc", "aws", "ocpvirt"]
    ):
        raise Exception("Require cloud credentials to create cluster.")
    if not reuse and cloud_type == "onecloud" and not osp_cred:
        raise Exception(
            "OneCloud requires credentials. Use --osp-cred <file> or place "
            "globals.onecloud-credentials in ~/osp-cred-ci-2.yaml."
        )

    if (
        inventory_file is None
        and not reuse
        and cloud_type in ["openstack", "ibmc", "aws", "onecloud", "ocpvirt"]
    ):
        raise Exception("Require system configuration information to provision.")

    # Required arguments to determine the test build details
    product: str = args.get("--product") or "redhat"
    release: str = args.get("--release") or rhbuild
    platform: str = args["--platform"]
    build: str = args.get("--build")

    # Upstream
    upstream_build = args.get("--upstream-build")
    if upstream_build:
        product = "community"
        release = upstream_build

    # FixMe: We should be using product for differentiation.
    ibm_build = False
    # disable coredump collection by default
    collect_coredump = False
    crimson = False

    # Custom or override configurations
    kernel_repo = args.get("--kernel-repo")
    custom_config = args.get("--custom-config")
    custom_config_file = args.get("--custom-config-file")

    # Convert custom_config to a dict
    custom_config_dict = {}
    if custom_config:
        custom_config_dict = {
            item.split("=")[0]: item.split("=")[1] for item in custom_config
        }

    if "ibm-build" in custom_config_dict.keys():
        ibm_build = bool(custom_config_dict["ibm-build"])
        if ibm_build:
            if upstream_build:
                msg = "The following are not compatible --upstream-build and"
                msg += " --custom-config ibm-build=True. Please rectify."
                raise RuntimeError(msg)

            product = "ibm"

    if "crimson" in custom_config_dict.keys():
        crimson = bool(custom_config_dict["crimson"])

    # Setting to released by default is not right as there is case wherein it
    # would be unavailable. Hence switching accordingly to released or nightly.
    if build == "released":
        try:
            tmp_ctm = CephTestManifest(product, release, "released", platform)
            _ = tmp_ctm.build_info
        except RuntimeError:
            log.debug("Switching to nightly as released section is unavailable.")
            build = "nightly"

    # Now handle the manifest. At this point we are allowing failures
    ctm: CephTestManifest = CephTestManifest(
        product, release, build, platform, crimson=crimson
    )

    base_url = args.get("--rhs-ceph-repo")
    docker_registry = args.get("--docker-registry")
    docker_image = args.get("--docker-image")
    docker_tag = args.get("--docker-tag")

    if not check_build_overrides(base_url, docker_registry, docker_image, docker_tag):
        # In case the overrides are not valid, we are switching them to other inputs.
        base_url = ctm.repository
        docker_registry = ctm.ceph_image_dtr
        docker_image = ctm.ceph_image_path
        docker_tag = ctm.ceph_image_tag

    store = args.get("--store") or False

    docker_insecure_registry = args.get("--insecure-registry")

    post_results = args.get("--post-results")
    skip_setup = args.get("--skip-cluster")
    skip_tc = args.get("--skip-tc")
    if skip_tc:
        skip_tc_list = (
            [item for item in skip_tc.split(",")] if "," in skip_tc else [skip_tc]
        )
    else:
        skip_tc_list = []
    skip_subscription = args.get("--skip-subscription")

    instances_name = args.get("--instances-name")
    if instances_name:
        instances_name = instances_name.replace(".", "-")

    osp_image = args.get("--osp-image")
    filestore = args.get("--filestore")
    ec_pool_vals = args.get("--use-ec-pool")
    skip_version_compare = args.get("--skip-version-compare")
    xunit_results = args.get("--xunit-results")

    enable_eus = args.get("--enable-eus")
    skip_enabling_rhel_rpms = args.get("--skip-enabling-rhel-rpms")
    skip_sos_report = args.get("--skip-sos-report")

    # Pre define the variables for coredump and logs collection.
    # By default we don't collect any logs.
    collect_coredump = False
    collect_ceph_logs = False

    if "collect-coredump" in custom_config_dict.keys():
        collect_coredump = bool(custom_config_dict["collect-coredump"])

    if "collect-ceph-logs" in custom_config_dict.keys():
        collect_ceph_logs = bool(custom_config_dict["collect-ceph-logs"])

    # load config, suite and inventory yaml files
    conf = load_file(glb_file)
    suite = init_suite.load_suites(suite_files)
    log.debug(f"Found the following valid test suites: {suite['tests']}")
    if suite["nan"] and not suite["tests"]:
        raise Exception("Please provide valid test suite name")

    cli_arguments = f"{sys.executable} {' '.join(sys.argv)}"
    log.info(f"The CLI for the current run :\n{cli_arguments}\n")
    log.info(f"RPM Compose source - {base_url}")
    log.info(
        "Red Hat Ceph Image used - %s",
        compose_container_image(docker_registry, docker_image, docker_tag),
    )

    ceph_version = [ctm.ceph_version]
    distro = []
    clients = []

    inventory = None
    image_name = None
    if inventory_file:
        inventory = load_file(inventory_file)

        if osp_image and inventory.get("instance", {}).get("create"):
            inventory.get("instance").get("create").update({"image-name": osp_image})

        inv_create = inventory.get("instance", {}).get("create", {})
        image_name = inv_create.get("image-name") or inv_create.get("image_id")

        if inv_create and image_name is not None:
            distro.append(str(image_name).replace(".iso", ""))

    # The framework accesses the systems as cephuser (root for privileged
    # operations) with the cloud credentials key by default. The key may be
    # overridden via the CLI; the provided public key is then authorized for
    # cephuser and root on the systems.
    ssh_private_key = args.get("--ssh-private-key")
    if ssh_private_key:
        ssh_private_key = os.path.expanduser(ssh_private_key)
    ssh_pub_key = args.get("--ssh-pub-key")
    ssh_keys_overridden = bool(ssh_private_key or ssh_pub_key)
    ssh_pub_key_content = None

    if ssh_keys_overridden and reuse:
        log.warning(
            "--ssh-private-key/--ssh-pub-key are ignored with --reuse; the "
            "cluster is accessed with the keys it was created with"
        )
        # Honor the warning: drop the override so the recreate-cluster path
        # (which may create fresh nodes) uses the cloud-credentials key that
        # the inventory authorizes. The override key was never authorized on
        # the reused cluster's nodes, so keeping it would make every connect
        # to freshly created nodes time out.
        ssh_private_key = None
    elif ssh_keys_overridden:
        if ssh_private_key and not os.path.isfile(ssh_private_key):
            raise RuntimeError(
                f"The private key file {ssh_private_key} does not exist."
            )

        # The public key must be authorized on the systems. Fall back to the
        # private key's counterpart when not provided explicitly.
        pub_key_path = (
            os.path.expanduser(ssh_pub_key) if ssh_pub_key else f"{ssh_private_key}.pub"
        )
        if not pub_key_path or not os.path.isfile(pub_key_path):
            raise RuntimeError(
                "Unable to locate the public key. Provide it using --ssh-pub-key or"
                " place it alongside the private key as <private-key>.pub"
            )

        with open(pub_key_path, "r") as pub_key_fh:
            ssh_pub_key_content = pub_key_fh.read().strip()

        if not ssh_pub_key_content:
            raise RuntimeError(f"The public key file {pub_key_path} is empty.")

        log.info(
            "Using cephuser with private key %s for system access",
            ssh_private_key or "(runner default keys)",
        )

        # Ensure the public key is authorized for cephuser and root in the
        # inventories so that the systems are accessible post deployment.
        if inventory:
            configure_ssh_user(inventory, ssh_pub_key_content)

        for cluster in conf.get("globals") or []:
            cluster_inventory_path = (cluster.get("ceph-cluster") or {}).get(
                "inventory"
            )
            if not cluster_inventory_path:
                continue

            cluster_inventory_path = os.path.abspath(cluster_inventory_path)
            with open(cluster_inventory_path, "r") as inv_fh:
                cluster_inventory = yaml.safe_load(inv_fh) or {}

            configure_ssh_user(cluster_inventory, ssh_pub_key_content)

            # Node creation reads the cluster inventory from disk, hence the
            # updated content is persisted and the reference updated.
            updated_path = os.path.join(
                run_dir, f"inventory-{os.path.basename(cluster_inventory_path)}"
            )
            with open(updated_path, "w") as updated_fh:
                yaml.safe_dump(cluster_inventory, updated_fh, sort_keys=False)

            cluster["ceph-cluster"]["inventory"] = updated_path
            log.info("Updated cluster inventory: %s", updated_path)

    for cluster in conf.get("globals"):
        if cluster.get("ceph-cluster").get("inventory"):
            cluster_inventory_path = os.path.abspath(
                cluster.get("ceph-cluster").get("inventory")
            )
            with open(cluster_inventory_path, "r") as inventory_stream:
                cluster_inventory = yaml.safe_load(inventory_stream)
            inv_create = cluster_inventory.get("instance", {}).get("create", {})
            image_name = inv_create.get("image-name") or inv_create.get("image_id")
            if image_name is not None:
                distro.append(str(image_name).replace(".iso", ""))

        # Find the Ceph version
        if build not in ["released", "cvp", "upstream", None]:
            # By default, we assume the base url is taken from CI_MESSAGE
            ver_url = f"{base_url}/compose/Tools/x86_64/os/Packages/"

            # Incase we are executing from other environments
            # For now, only switch if type is IBMC
            if cloud_type and cloud_type.startswith("ibmc"):
                ver_url = f"{base_url}/Tools/Packages/"

            # Ceph Version
            ver_text = get_html_page(url=ver_url)
            search_results = re.search(r"ceph-common-(.*?).x86", ver_text)
            if search_results:
                ceph_version.append(search_results.group(1))

    distro = ", ".join(list(set(distro)))
    if build == "upstream":
        ceph_version.append(upstream_build)

    ceph_version = ", ".join(list(set(ceph_version)))
    log.info("Testing Ceph Version: %s" % (ceph_version))

    suite_name = "::".join(suite_files)

    def fetch_test_details(var) -> dict:
        """
        Accepts the test and then provides the parameters of that test as a list.

        :param var: the test collected from the suite file
        :return: Returns a dictionary of the various test params
        """
        details = dict()
        details["docker-containers-list"] = []
        details["name"] = var.get("name")
        details["desc"] = var.get("desc")
        details["file"] = var.get("module")
        details["cli_arguments"] = cli_arguments
        details["polarion-id"] = var.get("polarion-id")
        polarion_default_url = "https://polarion.engineering.redhat.com/polarion/#/project/CEPH/workitem?id="
        details["polarion-id-link"] = "{}{}".format(
            polarion_default_url, details["polarion-id"]
        )
        details["testrail-id"] = var.get("testrail-id")
        details["rhbuild"] = rhbuild
        details["cloud-type"] = cloud_type
        details["ceph-version"] = ceph_version
        details["platform"] = platform
        details["product"] = product
        details["release"] = release
        details["distro"] = distro
        details["suite-name"] = suite_name
        details["suite-file"] = suite_files
        details["conf-file"] = glb_file
        details["ceph-version-name"] = ceph_name
        details["duration"] = "0s"
        details["status"] = "Not Executed"
        details["comments"] = var.get("comments", str())
        details["jenkin-url"] = jenkin_job_url
        details["cloud-type"] = cloud_type
        details["instance-name"] = instances_name
        details["invoked-by"] = trigger_user
        return details

    if reuse is None:
        try:
            ceph_cluster_dict, clients = create_nodes(
                conf,
                inventory,
                osp_cred,
                run_id,
                cloud_type,
                instances_name,
                enable_eus=enable_eus,
                custom_config=custom_config,
                platform=platform,
                ssh_private_key=ssh_private_key,
                ssh_pub_key=ssh_pub_key_content,
            )

        except Exception as err:
            log.error(err)
            tests = suite.get("tests")
            res = []
            for test in tests:
                test = test.get("test")
                tmp = fetch_test_details(test)
                res.append(tmp)

            run_end_time = datetime.datetime.now()
            duration = divmod((run_end_time - run_start_time).total_seconds(), 60)
            total_time = {
                "start": run_start_time.strftime("%d %B %Y , %I:%M:%S %p"),
                "end": run_end_time.strftime("%d %B %Y , %I:%M:%S %p"),
                "total": f"{int(duration[0])} mins, {int(duration[1])} secs",
            }
            send_to_cephci = post_results or post_to_report_portal
            info = {
                "status": "Fail",
                "trace": (traceback.format_exc(limit=2)).split("\n"),
            }
            test_res = {
                "result": res,
                "run_id": run_id,
                "trigger_user": trigger_user,
                "run_directory": run_dir,
                "total_time": total_time,
                "info": info,
                "send_to_cephci": send_to_cephci,
                "prefix": instances_name,
            }
            email_results(test_result=test_res)

            return 1
    else:
        ceph_store_nodes = open(reuse, "rb")
        ceph_cluster_dict = pickle.load(ceph_store_nodes)
        ceph_store_nodes.close()
        nodes = [node for cluster in ceph_cluster_dict.values() for node in cluster]
        _run_on_nodes(nodes, lambda node: node.reconnect(), "SSH reconnect")

    if store:
        ceph_clusters_file = f"rerun/{instances_name}-{run_id}"
        if not os.path.exists(os.path.dirname(ceph_clusters_file)):
            os.makedirs(os.path.dirname(ceph_clusters_file))

        store_cluster_state(ceph_cluster_dict, ceph_clusters_file)

    sys.path.append(os.path.abspath("tests"))
    sys.path.append(os.path.abspath("tests/rados"))
    sys.path.append(os.path.abspath("tests/cephadm"))
    sys.path.append(os.path.abspath("tests/rbd"))
    sys.path.append(os.path.abspath("tests/rbd/rest"))
    sys.path.append(os.path.abspath("tests/rbd_mirror"))
    sys.path.append(os.path.abspath("tests/cephfs"))
    sys.path.append(os.path.abspath("tests/iscsi"))
    sys.path.append(os.path.abspath("tests/rgw"))
    sys.path.append(os.path.abspath("tests/ceph_ansible"))
    sys.path.append(os.path.abspath("tests/ceph_installer"))
    sys.path.append(os.path.abspath("tests/mgr"))
    sys.path.append(os.path.abspath("tests/dashboard"))
    sys.path.append(os.path.abspath("tests/misc_env"))
    sys.path.append(os.path.abspath("tests/parallel"))
    sys.path.append(os.path.abspath("tests/upgrades"))
    sys.path.append(os.path.abspath("tests/ceph_volume"))
    sys.path.append(os.path.abspath("tests/nvmeof"))
    sys.path.append(os.path.abspath("tests/nvmeof/rest"))
    sys.path.append(os.path.abspath("tests/rgw/rest"))
    sys.path.append(os.path.abspath("tests/nfs"))
    sys.path.append(os.path.abspath("tests/smb"))
    sys.path.append(os.path.abspath("tests/scale"))

    tests = suite.get("tests")
    tcs = []
    jenkins_rc = 0
    _rhcs_version = ctm.release

    # use ceph_test_data to pass around dynamic data between tests
    ceph_test_data = dict()
    ceph_test_data["custom-config"] = custom_config
    ceph_test_data["custom-config-file"] = custom_config_file

    # Adding processed custom_config
    ceph_test_data["custom_config_dict"] = deepcopy(custom_config_dict)

    # Initialize test return code
    rc = 0
    run_config = {
        "log_dir": run_dir,
        "run_id": run_id,
    }
    download_path = run_dir if not log_directory else log_directory
    cluster_info = []

    for test in tests:
        test = test.get("test")
        tc = fetch_test_details(test)
        do_not_skip_test = test.get("do-not-skip-tc", False)
        test_file = tc["file"]
        unique_test_name = create_unique_test_name(tc["name"], test_names)
        test_names.append(unique_test_name)

        tc["log-link"] = log.configure_logger(
            unique_test_name, run_dir, disable_console_log
        )
        run_config.update({"test_name": unique_test_name, "log_link": tc["log-link"]})
        mod_file_name = os.path.splitext(test_file)[0]
        test_mod = importlib.import_module(mod_file_name)
        print("\nRunning test: {test_name}".format(test_name=tc["name"]))

        if tc.get("log-link"):
            print("Test logfile location: {log_url}".format(log_url=tc["log-link"]))

        log.info(f"Running test {test_file}")
        start = datetime.datetime.now()

        for cluster_name in test.get("clusters", ceph_cluster_dict):
            # Add cluster names
            if cluster_name not in cluster_info:
                cluster_info.append(cluster_name)

            # If Performance and CPU usage monitoring is enabled, perform pre-reqs
            if enable_perf_mon:
                if not upload_mem_and_cpu_logger_script(
                    ceph_cluster_dict[cluster_name]
                ):
                    log.error(
                        "Failed to upload Memory and CPU monitoring scripts to nodes. "
                        "The tests will proceed without monitoring"
                    )
                    enable_perf_mon = False

            if test.get("clusters"):
                config = test.get("clusters").get(cluster_name).get("config", {})
            else:
                config = test.get("config", {})

            parallel = test.get("parallel", [])

            if not config.get("base_url"):
                config["base_url"] = base_url

            config["rhbuild"] = f"{rhbuild}-{platform}"
            config["cloud-type"] = cloud_type

            if skip_setup is True:
                config["skip_setup"] = True

            if skip_subscription is True:
                config["skip_subscription"] = True

            if config.get("skip_version_compare"):
                skip_version_compare = config.get("skip_version_compare")

            if args.get("--add-repo"):
                repo = args.get("--add-repo")
                if repo.startswith("http"):
                    config["add-repo"] = repo

            config["build_type"] = build
            config["upstream_build"] = upstream_build
            config["enable_eus"] = enable_eus
            config["skip_enabling_rhel_rpms"] = skip_enabling_rhel_rpms
            config["docker-insecure-registry"] = docker_insecure_registry
            config["skip_version_compare"] = skip_version_compare
            config["container_image"] = compose_container_image(
                docker_registry,
                docker_image,
                docker_tag,
            )

            if custom_config_dict:
                config["ibm_build"] = ibm_build

                if "enable-fips-mode" in custom_config_dict:
                    config["enable_fips_mode"] = custom_config_dict["enable-fips-mode"]

                if "enable-firewall" in custom_config_dict:
                    config["enable_firewall"] = custom_config_dict["enable-firewall"]

                if "podman-auth-file" in custom_config_dict:
                    config["podman_auth_file"] = custom_config_dict["podman-auth-file"]

                # Node-parallel bootstrap pacing (ceph_admin node loops and
                # install_prereq): parallel_spawn_interval=<secs>,
                # parallel_max_worker=<n>
                if "parallel_spawn_interval" in custom_config_dict:
                    config["parallel_spawn_interval"] = custom_config_dict[
                        "parallel_spawn_interval"
                    ]

                if "parallel_max_worker" in custom_config_dict:
                    config["parallel_max_worker"] = custom_config_dict[
                        "parallel_max_worker"
                    ]

            config["ceph_docker_registry"] = docker_registry
            config["ceph_docker_image"] = docker_image
            config["ceph_docker_image_tag"] = docker_tag

            # New manifest details
            config["manifest"] = ctm
            config["product"] = ctm.product
            config["platform"] = ctm.platform
            config["release"] = ctm.release

            if filestore:
                config["filestore"] = filestore

            if ec_pool_vals:
                config["ec-pool-k-m"] = ec_pool_vals

            if args.get("--hotfix-repo"):
                hotfix_repo = args.get("--hotfix-repo")
                if hotfix_repo.startswith("http"):
                    config["hotfix_repo"] = hotfix_repo

            if kernel_repo is not None:
                config["kernel-repo"] = kernel_repo

            if osp_cred:
                config["osp_cred"] = osp_cred

            # if Kernel Repo is defined in ENV then set the value in config
            if os.environ.get("KERNEL-REPO-URL") is not None:
                config["kernel-repo"] = os.environ.get("KERNEL-REPO-URL")

            # Start performance and Cpu usage monitoring
            if enable_perf_mon:
                logging_process, tracker = start_logging_processes(
                    ceph_cluster_dict[cluster_name], unique_test_name
                )

            try:
                # FixMe: I don't think we use `build` as part of test data
                # configuration. This needs to investigated and fixed.
                if "build" in config.keys():
                    _rhcs_version = config["build"]

                # Initialize the cluster with the expected rhcs_version
                ceph_cluster_dict[cluster_name].rhcs_version = _rhcs_version
                if mod_file_name not in skip_tc_list or do_not_skip_test:
                    if parallel:
                        parallel_tcs, rc = test_mod.run(
                            ceph_cluster=ceph_cluster_dict[cluster_name],
                            ceph_nodes=ceph_cluster_dict[cluster_name],
                            config=config,
                            parallel=parallel,
                            test_data=ceph_test_data,
                            ceph_cluster_dict=ceph_cluster_dict,
                            clients=clients,
                            run_config=run_config,
                            tc=tc,
                        )

                        # Convert duration string to timedelta object for updating xunit
                        for ptc in parallel_tcs:
                            val = ptc.get("duration", "00:00:00")
                            if isinstance(val, str):
                                hrs, mins, secs = val.split(":")
                                ptc["duration"] = datetime.timedelta(
                                    hours=int(hrs),
                                    minutes=int(mins),
                                    seconds=float(secs),
                                )
                        tcs.extend(parallel_tcs)
                    else:
                        rc = test_mod.run(
                            ceph_cluster=ceph_cluster_dict[cluster_name],
                            ceph_nodes=ceph_cluster_dict[cluster_name],
                            config=config,
                            parallel=parallel,
                            test_data=ceph_test_data,
                            ceph_cluster_dict=ceph_cluster_dict,
                            clients=clients,
                            run_config=run_config,
                        )
                else:
                    rc = -1

            except BaseException as be:  # noqa
                # Log exception to stdout
                log.exception(be)

                # Set failure details
                tc["err_type"] = "exception"
                tc["err_msg"] = str(be)
                tc["err_text"] = traceback.format_exc()

                # Set return code to 1
                rc = 1

            finally:
                # Stop performance and Cpu usage monitoring
                if enable_perf_mon:
                    stop_logging_process(
                        ceph_cluster_dict[cluster_name],
                        logging_process,
                        download_path,
                        tracker,
                    )
                collect_recipe(ceph_cluster_dict[cluster_name])
                if store:
                    store_cluster_state(ceph_cluster_dict, ceph_clusters_file)

                # Artifacts from test appended to comments
                if config.get("artifacts"):
                    tc["comments"] += f"\n{config['artifacts']}"

            # Check for Log object
            _objects, _object = vars(test_mod), None
            for k in _objects.keys():
                if type(_objects.get(k)) is Log:
                    _object = _objects.get(k)
                    break

            if rc != 0:
                # Check if err_type is set for exception
                if _object and not (tc.get("err_type") == "exception"):
                    tc["err_type"], tc["err_msg"] = "error", ""

                    # Get error messages
                    tc["err_msg"] = "\n".join(map(str, _object._log_errors))

                break

        # Calculate test execution time
        elapsed = datetime.datetime.now() - start
        tc["duration"] = elapsed

        # Reset errors list
        if _object:
            _object._log_errors = []

        if rc == 0:
            tc["status"] = "Pass"
            msg = "Test {} passed".format(test_mod)
            log.info(msg)
            print(msg)

            if post_results:
                post_to_polarion(tc=tc)

        elif rc == -1:
            tc["status"] = "Skipped"
            msg = "Test {} Skipped".format(test_mod)
            log.info(msg)
            print(msg)

            if post_results:
                post_to_polarion(tc=tc)

        else:
            tc["status"] = "Failed"
            msg = "Test {} failed".format(test_mod)
            log.info(msg)
            print(msg)
            jenkins_rc = 1

            if post_results:
                post_to_polarion(tc=tc)

            if test.get("abort-on-fail", False):
                log.info("Aborting on test failure")
                tcs.append(tc)
                break

        if test.get("destroy-cluster") is True:
            if cloud_type == "openstack":
                cleanup_ceph_nodes(osp_cred, instances_name)
            elif cloud_type == "ibmc":
                cleanup_ibmc_ceph_nodes(osp_cred, instances_name)
            elif cloud_type == "aws":
                cleanup_aws_ceph_nodes(osp_cred, instances_name)
            elif cloud_type == "onecloud":
                cleanup_onecloud_ceph_nodes(
                    osp_cred, instances_name, custom_config=custom_config
                )
            elif cloud_type == "ocpvirt":
                cleanup_ocpvirt_ceph_nodes(
                    osp_cred, instances_name, custom_config=custom_config
                )

        if test.get("recreate-cluster") is True:
            ceph_cluster_dict, clients = create_nodes(
                conf,
                inventory,
                osp_cred,
                run_id,
                cloud_type,
                instances_name,
                enable_eus=enable_eus,
                platform=platform,
                ssh_private_key=ssh_private_key,
                ssh_pub_key=ssh_pub_key_content,
            )

        tcs.append(tc)

    url_base = (
        magna_url + run_dir.split("/")[-1]
        if "/ceph/cephci-jenkins" in run_dir
        else run_dir
    )
    log.info("\nAll test logs located here: {base}".format(base=url_base))

    log.close_and_remove_filehandlers()

    test_run_metadata = {
        "jenkin-url": jenkin_job_url,
        "build": rhbuild,
        "ceph-version": ceph_version,
        "base_url": base_url,
        "suite-name": suite_name,
        "conf-file": glb_file,
        "polarion-project-id": "CEPH",
        "distro": distro,
        "container-registry": docker_registry,
        "container-image": docker_image,
        "container-tag": docker_tag,
        "log-dir": run_dir,
        "run-id": run_id,
        "cloud-type": cloud_type,
        "instance-name": instances_name,
        "invoked-by": trigger_user,
    }

    if xunit_results:
        create_xunit_results(suite_name, tcs, test_run_metadata)

    print("\nAll test logs located here: {base}".format(base=url_base))
    print_results(tcs)
    send_to_cephci = post_results  # or post_to_report_portal
    run_end_time = datetime.datetime.now()
    duration = divmod((run_end_time - run_start_time).total_seconds(), 60)
    total_time = {
        "start": run_start_time.strftime("%d %B %Y , %I:%M:%S %p"),
        "end": run_end_time.strftime("%d %B %Y , %I:%M:%S %p"),
        "total": f"{int(duration[0])} mins, {int(duration[1])} secs",
    }

    info = {"status": "Pass"}
    with open(f"{run_dir}/run_summary.json", "w", encoding="utf-8") as f:
        json.dump(run_summary, f, ensure_ascii=False, indent=4)

    test_res = {
        "result": tcs,
        "run_id": run_id,
        "trigger_user": trigger_user,
        "run_directory": run_dir,
        "total_time": total_time,
        "info": info,
        "send_to_cephci": send_to_cephci,
        "cluster_info": cluster_info,
        "prefix": instances_name,
    }

    email_results(test_result=test_res)

    # Dashboard pytest is opt-in. A failed deploy must not start it, and a
    # failed pytest must fail the run.
    if dashboard_repo:
        if jenkins_rc:
            log.error("Skipping dashboard pytest because cluster deploy failed")
        else:
            from utility.dashboard_pytest import run_dashboard_pytest

            if run_dashboard_pytest(
                dashboard_repo,
                args.get("--dashboard-marker"),
                run_dir,
            ):
                jenkins_rc = 1

    if jenkins_rc or collect_coredump:
        log.info(
            "\n\nPreserving core-dump directory due to failures in testcase or user instructed"
        )
        for cluster in ceph_cluster_dict.keys():
            # method to collect coredumps from ceph nodes
            collect_ceph_coredumps(ceph_cluster_dict[cluster], run_dir)
        log.info(f"Generated coredump location : {url_base}/ceph_coredumps\n")

    if jenkins_rc and not skip_sos_report:
        log.info(
            "\n\nGenerating sosreports for all the nodes due to failures in testcase"
        )
        for cluster in ceph_cluster_dict.keys():
            log.info(f"Installing Ceph-common on {cluster} nodes to gather Sos report")

            _run_on_nodes(
                ceph_cluster_dict[cluster].get_nodes(),
                lambda node: setup_cluster_access(ceph_cluster_dict[cluster], node),
                "Cluster access setup",
            )

            installer = ceph_cluster_dict[cluster].get_nodes(role="installer")[0]
            sosreport.run(
                installer.ip_address,
                installer.username,
                installer.private_key_path,
                run_dir,
            )

        log.info(f"Generated sosreports location : {url_base}/sosreports\n")

    if jenkins_rc or collect_ceph_logs:
        log.info(
            "\n\nCopying Ceph cluster logs due to failures in testcase or user instructed"
        )
        for cluster in ceph_cluster_dict.keys():
            # method to collect logs from ceph nodes
            get_ceph_var_logs(ceph_cluster_dict[cluster], run_dir)

        log.info(f"Generated cluster log location : {url_base}/ceph_logs\n")

    return jenkins_rc


def store_cluster_state(ceph_cluster_object, ceph_clusters_file_name):
    cn = open(ceph_clusters_file_name, "w+b")
    pickle.dump(ceph_cluster_object, cn)
    cn.close()
    log.info("ceph_clusters_file %s", ceph_clusters_file_name)


def collect_recipe(ceph_cluster):
    """
    Gather the system under test details.

    At present, the following information are gathered
        container (podman/docker)   version
        ceph                        Deployed Ceph version

    Args:
        ceph_cluster:   Cluster participating in the test.

    Returns:
        None
    """
    version_details = {}
    installer_node = ceph_cluster.get_ceph_objects("installer")
    client_node = ceph_cluster.get_ceph_objects("client")

    if installer_node:
        # podman version
        out, _ = installer_node[0].exec_command(
            sudo=True, cmd="podman --version | awk {'print $3'}", check_ec=False
        )

        output = out.rstrip()
        if output:
            log.info(f"Podman Version {output}")
            version_details["PODMAN"] = output

        # docker version
        out, _ = installer_node[0].exec_command(
            sudo=True, cmd="docker --version | awk {'print $3'}", check_ec=False
        )
        output = out.rstrip()
        if output:
            log.info(f"Docker Version {output}")
            version_details["DOCKER"] = output

        # cephadm version
        out, _ = installer_node[0].exec_command(
            sudo=True, cmd="cephadm version", check_ec=False
        )
        output = out.rstrip()
        if output:
            log.info(f"cephadm Version: {output}")
    if client_node:
        # client rpm version
        out, _ = client_node[0].exec_command(
            sudo=True, cmd="ceph --version | awk '{print $3}'", check_ec=False
        )
        output = out.rstrip()
        if output:
            log.info(f"ceph client rpm Version: {output}")

        # ceph cluster version
        out, _ = client_node[0].exec_command(
            sudo=True, cmd="ceph version", check_ec=False
        )
        output = out.rstrip()
        if output:
            match = re.search(r"ceph version (\S+)", output)
            short_version = match.group(1) if match else output
            log.info(f"Ceph cluster Version: {output}")
            version_details["CEPH"] = short_version

    with open("version_info.json", "w") as version_detail:
        json.dump(version_details, version_detail)


if __name__ == "__main__":
    args = docopt(doc)
    rc = run(args)
    log.info("final rc of test run %d" % rc)
    sys.exit(rc)
