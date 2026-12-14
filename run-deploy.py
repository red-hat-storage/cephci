#!/usr/bin/env python
"""
Standalone utility that provisions the systems (VMs) for a Ceph cluster.

The utility only creates the systems described by the cluster configuration,
connects to them over SSH and stores the resulting cluster state in a pickle
file. It neither installs Ceph nor executes any test. The stored state can be
consumed later using ``run.py --reuse <store-file>``.

Note: existing instances are never deleted by this utility.
"""

import os
import pickle
import sys
import tempfile
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed

import yaml
from docopt import docopt

from ceph.ceph import Ceph, CephNode
from ceph.clients import WinNode
from ceph.utils import (
    create_aws_ceph_nodes,
    create_ibmc_ceph_nodes,
    create_ocpvirt_ceph_nodes,
    create_onecloud_ceph_nodes,
)
from compute.onecloud import expand_private_key_path
from compute.openshift import resolve_ocpvirt_credentials
from utility.log import Log
from utility.utils import (
    create_run_dir,
    generate_unique_id,
    parse_custom_config_list,
    resolve_use_ipv6,
    validate_conf,
    validate_image,
)

doc = """
Provision the systems of a Ceph cluster and store the cluster state.

 Usage:
  run-deploy.py (--cluster-conf FILE)
        (--store-file <path>)
        (--cloud <type>)
        (--inventory FILE)
        (--instances-name <name>)
        [--cloud-cred <file>]
        [--image <image>]
        [--ssh-private-key <path>]
        [--ssh-pub-key <path>]
        [--custom-config <key>=<value>]...
        [--log-level <LEVEL>]
        [--log-dir <directory-name>]
        [--disable-console-log]

Options:
  -h --help                         show this screen
  --cluster-conf <file>             cluster configuration file
  --store-file <path>               file to which the cluster state is stored,
                                    usable with run.py --reuse
  --cloud <type>                    cloud type (ibmc|aws|onecloud|ocpvirt)
  --inventory <file>                hosts inventory file
  --instances-name <name>           Name that will be used for instances creation
  --cloud-cred <file>               cloud credentials file. Required for ibmc, aws
                                    and ocpvirt. For onecloud, ~/osp-cred-ci-2.yaml
                                    is used when the option is not provided
  --image <image>                   Image to be used for the instances. Overrides
                                    the image of the inventory files. It is
                                    image-name for ibmc, aws and ocpvirt and the
                                    numeric image id for onecloud
  --ssh-private-key <path>          Path to the private key used to access the
                                    systems as cephuser
  --ssh-pub-key <path>              Path to the public key authorized for
                                    cephuser and root on the systems
  -c --custom-config <name>=<value> Provisioning options of the cloud, for example
                                    ibmc_vpc, aws_vpc, onecloud_site,
                                    ocpvirt_namespace (mandatory for ocpvirt)
                                    and use_ipv6
  --log-level <LEVEL>               Set logging level
  --log-dir <directory-name>        Set log directory
  --disable-console-log             To stopping logging to console
                                    [default: false]
"""
log = Log()

SUPPORTED_CLOUDS = ("ibmc", "aws", "onecloud", "ocpvirt")
ONECLOUD_DEFAULT_CRED = "~/osp-cred-ci-2.yaml"
REPO_ROOT = os.path.dirname(os.path.abspath(__file__))


def load_file(file_name):
    """Retrieve yaml data content from file."""
    file_path = os.path.abspath(os.path.expanduser(file_name))
    with open(file_path, "r") as conf_:
        content = yaml.safe_load(conf_)

    return content


def validate_inputs(args):
    """Validate the command line arguments before any resource is touched.

    Args:
        args:   arguments parsed by docopt

    Returns:
        dict with the resolved cloud, cloud credential file and instance name

    Raises:
        ValueError: when the combination of the arguments is not usable
    """
    cloud_type = args.get("--cloud")
    if cloud_type not in SUPPORTED_CLOUDS:
        raise ValueError(
            f"Unsupported cloud '{cloud_type}'. Supported clouds are: "
            f"{', '.join(SUPPORTED_CLOUDS)}"
        )

    for option in ("--cluster-conf", "--inventory"):
        file_name = os.path.expanduser(args[option])
        if not os.path.isfile(file_name):
            raise ValueError(f"The file provided to {option} does not exist.")

    cloud_cred_file = args.get("--cloud-cred")
    if cloud_cred_file is None and cloud_type == "onecloud":
        default_cred = os.path.expanduser(ONECLOUD_DEFAULT_CRED)
        if os.path.isfile(default_cred):
            cloud_cred_file = default_cred

    if cloud_cred_file is None:
        raise ValueError(
            f"Cloud credentials are required for {cloud_type}. "
            "Use --cloud-cred <file>."
        )

    if not os.path.isfile(os.path.expanduser(cloud_cred_file)):
        raise ValueError("The file provided as cloud credentials does not exist.")

    instances_name = (args.get("--instances-name") or "").replace(".", "-")
    if not instances_name:
        raise ValueError("--instances-name must not be empty.")

    if cloud_type == "ocpvirt":
        namespace = parse_custom_config_list(args.get("--custom-config")).get(
            "ocpvirt_namespace"
        )
        if not namespace:
            raise ValueError(
                "ocpvirt requires --custom-config ocpvirt_namespace=<name>."
            )

        if not os.path.isfile(
            os.path.join(REPO_ROOT, "conf", "ocpvirt", f"{namespace}.yaml")
        ):
            raise ValueError(
                f"OCP Virt namespace config conf/ocpvirt/{namespace}.yaml not found."
            )

    image = args.get("--image")
    if image and cloud_type == "onecloud" and not str(image).isdigit():
        raise ValueError("onecloud requires --image to be the numeric image id.")

    return {
        "cloud_type": cloud_type,
        "cloud_cred_file": cloud_cred_file,
        "instances_name": instances_name,
    }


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


def apply_image(inventory: dict, cloud_type: str, image: str) -> None:
    """
    Override the image of the inventory.

    The key differs by the cloud. onecloud selects the image using its numeric
    id (imageID takes precedence over image_id, hence it is removed) while the
    rest use image-name.

    Args:
        inventory:  content of the inventory file
        cloud_type: cloud for which the inventory is used
        image:      image-name or the numeric image id (onecloud)
    """
    create = (inventory.get("instance") or {}).get("create")
    if not create:
        raise RuntimeError("The inventory does not have the instance create section.")

    if cloud_type == "onecloud":
        create.pop("imageID", None)
        create["image_id"] = int(image)
        return

    create["image-name"] = image


def warn_on_image_overrides(conf: dict) -> None:
    """Warn about image-name in the cluster configuration that wins over --image."""
    for cluster in conf.get("globals") or []:
        ceph_cluster = cluster.get("ceph-cluster") or {}
        if ceph_cluster.get("image-name"):
            log.warning(
                "image-name of cluster %s in --cluster-conf takes precedence "
                "over --image",
                ceph_cluster.get("name", "ceph"),
            )

        for key, node in ceph_cluster.items():
            if key.startswith("node") and isinstance(node, dict):
                if node.get("image-name"):
                    log.warning(
                        "image-name of %s in --cluster-conf takes precedence "
                        "over --image",
                        key,
                    )


def read_ssh_pub_key(ssh_private_key, ssh_pub_key):
    """Validate the SSH key inputs and return the public key content.

    The public key must be authorized on the systems. Falls back to the
    private key's counterpart when the public key is not provided explicitly.
    """
    if ssh_private_key and not os.path.isfile(ssh_private_key):
        raise RuntimeError(f"The private key file {ssh_private_key} does not exist.")

    pub_key_path = (
        os.path.expanduser(ssh_pub_key) if ssh_pub_key else f"{ssh_private_key}.pub"
    )
    if not pub_key_path or not os.path.isfile(pub_key_path):
        raise RuntimeError(
            "Unable to locate the public key. Provide it using --ssh-pub-key or"
            " place it alongside the private key as <private-key>.pub"
        )

    with open(pub_key_path, "r") as pub_key_fh:
        content = pub_key_fh.read().strip()

    if not content:
        raise RuntimeError(f"The public key file {pub_key_path} is empty.")

    return content


def prepare_inventories(conf, inventory, cloud_type, image, ssh_pub_key, run_dir):
    """Apply the image and the SSH key overrides to the inventories.

    The top level inventory is updated in memory. The inventories referred by
    the clusters of the configuration are read again by the node creation, hence
    their updated copy is persisted in the run directory and the reference of
    the configuration is switched to it.
    """
    if image:
        apply_image(inventory, cloud_type, image)

    if ssh_pub_key:
        configure_ssh_user(inventory, ssh_pub_key)

    if not (image or ssh_pub_key):
        return

    for index, cluster in enumerate(conf.get("globals") or []):
        cluster_inventory_path = (cluster.get("ceph-cluster") or {}).get("inventory")
        if not cluster_inventory_path:
            continue

        cluster_inventory = load_file(cluster_inventory_path) or {}
        if image:
            apply_image(cluster_inventory, cloud_type, image)

        if ssh_pub_key:
            configure_ssh_user(cluster_inventory, ssh_pub_key)

        updated_path = os.path.join(
            run_dir,
            f"inventory-{index}-{os.path.basename(cluster_inventory_path)}",
        )
        with open(updated_path, "w") as updated_fh:
            yaml.safe_dump(cluster_inventory, updated_fh, sort_keys=False)

        cluster["ceph-cluster"]["inventory"] = updated_path
        log.info("Updated cluster inventory: %s", updated_path)


def _run_on_nodes(nodes, fn, label):
    """Run fn(node) across the fleet concurrently.

    Per-node SSH work is I/O bound and independent per node, so a sequential
    loop only serializes the round-trips. All nodes are attempted; failures are
    aggregated into one error listing the unreachable nodes. Tune the worker
    count via CEPHCI_CONNECT_CONCURRENCY (default 32).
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


def create_nodes(
    conf,
    inventory,
    cloud_cred,
    run_id,
    cloud_type,
    instances_name,
    custom_config=None,
    ssh_private_key=None,
    ssh_pub_key=None,
):
    """Creates the systems of the clusters and connects to them.

    Existing instances are never deleted.

    Args:
        conf            Cluster configuration
        inventory       Test environment
        cloud_cred      Cloud access information
        run_id          execution identifier
        cloud_type      The cloud to be used for deployment.
        instances_name  system names
        custom_config   list of <key>=<value>
        ssh_private_key Overrides the private key used to access the systems
        ssh_pub_key     Public key content authorized for cephuser and root;
                        used to guarantee root access on the systems

    Returns:
        tuple of the cluster dictionary and the list of windows clients
    """
    validate_conf(conf)
    validate_image(conf, cloud_type)

    ceph_cluster_dict = {}
    clients = []
    for cluster in conf.get("globals"):
        if cloud_type == "ibmc":
            ceph_vmnodes = create_ibmc_ceph_nodes(
                cluster, inventory, cloud_cred, run_id, instances_name, custom_config
            )
        elif cloud_type == "aws":
            ceph_vmnodes = create_aws_ceph_nodes(
                cluster, inventory, cloud_cred, run_id, instances_name, custom_config
            )
        elif cloud_type == "onecloud":
            ceph_vmnodes = create_onecloud_ceph_nodes(
                cluster,
                inventory,
                cloud_cred,
                run_id,
                instances_name,
                custom_config,
            )
        elif cloud_type == "ocpvirt":
            ceph_vmnodes = create_ocpvirt_ceph_nodes(
                cluster, inventory, cloud_cred, run_id, instances_name, custom_config
            )
        else:
            raise AssertionError(f"Unsupported cloud: {cloud_type}")

        # Resolve use_ipv6 before building nodes so CephNode can use it for SSH
        use_ipv6 = resolve_use_ipv6(custom_config, cloud_type, cloud_cred)

        glbs = cloud_cred.get("globals") or {}
        onecloud_cfg = {}
        ocp_cfg = {}
        if cloud_type == "onecloud":
            # globals.onecloud-credentials or credentials.cloud.onecloud
            onecloud_cfg = (
                glbs.get("onecloud-credentials")
                or ((cloud_cred.get("credentials") or {}).get("cloud") or {}).get(
                    "onecloud"
                )
                or {}
            )
        elif cloud_type == "ocpvirt":
            ocp_cfg = resolve_ocpvirt_credentials(cloud_cred, custom_config)

        ceph_nodes = []
        for node in ceph_vmnodes.values():
            private_key_password = None
            bootstrap_key_path = ""
            bootstrap_key_password = ""
            ssh_username = "cephuser"
            root_username = None  # None = use default "root"
            private_ip = node.ip_address
            ceph_nodename = node.hostname

            if cloud_type == "ibmc":
                private_key_path = glbs.get("ibm-credentials").get("private_key_path")
            elif cloud_type == "aws":
                private_key_path = glbs.get("aws-credentials").get(
                    "private_key_path", ""
                )
            elif cloud_type == "ocpvirt":
                private_key_path = ocp_cfg.get("private_key_path", "")
            else:
                # onecloud
                ssh_username = onecloud_cfg.get("ssh_user", "onecloud-user")
                root_username = ssh_username
                bootstrap_key_path = expand_private_key_path(
                    onecloud_cfg.get("bootstrap_key_path", "")
                )
                bootstrap_key_password = onecloud_cfg.get("bootstrap_key_password", "")
                private_key_path = onecloud_cfg.get("private_key_path", "")
                private_key_password = onecloud_cfg.get("private_key_password")

            # SSH access override provided via the CLI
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
                # IPv6 attrs only when available; other envs have no ipv6_* on node
                ceph_nodes.append(
                    CephNode(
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
                        ipv6_address=getattr(node, "ipv6_address", None),
                        ipv6_subnet=getattr(node, "ipv6_subnet", None),
                        use_ipv6=use_ipv6,
                    )
                )

        cluster_name = cluster.get("ceph-cluster").get("name", "ceph")
        ceph_cluster_dict[cluster_name] = Ceph(cluster_name, ceph_nodes)
        ceph_cluster_dict[cluster_name].use_ipv6 = use_ipv6

    log.info("Done creating instances")
    if cloud_type == "onecloud":
        wait_sec = 75
        log.info("OneCloud: sleeping %ds for VM readiness", wait_sec)
        time.sleep(wait_sec)
    else:
        log.info("Waiting for the instances to be available. Sleeping 15 Seconds")
        time.sleep(15)

    # Connect all VMs concurrently; see _run_on_nodes for why.
    instances = [
        instance for cluster in ceph_cluster_dict.values() for instance in cluster
    ]
    _run_on_nodes(instances, lambda instance: instance.connect(), "SSH connect")

    return ceph_cluster_dict, clients


def store_cluster_state(ceph_cluster_object, ceph_clusters_file_name):
    """Pickle the cluster state, the file is replaced only on complete write."""
    target_dir = os.path.dirname(ceph_clusters_file_name)
    fd, tmp_name = tempfile.mkstemp(dir=target_dir, prefix=".run-deploy-")
    try:
        with os.fdopen(fd, "wb") as cn:
            pickle.dump(ceph_cluster_object, cn)
        os.replace(tmp_name, ceph_clusters_file_name)
    except BaseException:
        if os.path.exists(tmp_name):
            os.remove(tmp_name)
        raise

    log.info("ceph_clusters_file %s", ceph_clusters_file_name)


def print_summary(ceph_cluster_dict, store_file, run_dir):
    """Display the provisioned systems. No credentials are displayed."""
    print("\nProvisioned systems:")
    for cluster_name, cluster in ceph_cluster_dict.items():
        print(f"  Cluster: {cluster_name}")
        for node in cluster:
            roles = ",".join(node.role)
            print(f"    {node.vmname:<40s} {str(node.ip_address):<40s} {roles}")

    print(f"\nCluster state : {store_file}")
    print(f"Run directory : {run_dir}")


def run(args):
    import urllib3

    urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

    try:
        inputs = validate_inputs(args)
    except ValueError as err:
        log.error(str(err))
        return 1

    cloud_type = inputs["cloud_type"]
    instances_name = inputs["instances_name"]
    custom_config = args.get("--custom-config") or None
    image = args.get("--image")
    disable_console_log = args.get("--disable-console-log") or False

    store_file = os.path.abspath(os.path.expanduser(args["--store-file"]))
    store_dir = os.path.dirname(store_file)

    run_id = generate_unique_id(length=6)
    run_dir = create_run_dir(run_id, args.get("--log-dir"))
    log.configure_logger("startup", run_dir, disable_console_log)

    try:
        if args.get("--log-level"):
            log.logger.setLevel(args["--log-level"].upper())

        # Fail before provisioning when the state cannot be stored
        os.makedirs(store_dir, exist_ok=True)
        if not os.access(store_dir, os.W_OK):
            raise RuntimeError(f"The directory {store_dir} is not writable.")

        ssh_private_key = args.get("--ssh-private-key")
        if ssh_private_key:
            ssh_private_key = os.path.expanduser(ssh_private_key)

        ssh_pub_key_content = None
        if ssh_private_key or args.get("--ssh-pub-key"):
            ssh_pub_key_content = read_ssh_pub_key(
                ssh_private_key, args.get("--ssh-pub-key")
            )
            log.info(
                "Using cephuser with private key %s for system access",
                ssh_private_key or "(cloud credentials key)",
            )

        conf = load_file(args["--cluster-conf"])
        inventory = load_file(args["--inventory"])
        cloud_cred = load_file(inputs["cloud_cred_file"])

        log.info(
            "Cloud: %s, cluster conf: %s, inventory: %s, instances name: %s",
            cloud_type,
            args["--cluster-conf"],
            args["--inventory"],
            instances_name,
        )

        if image:
            warn_on_image_overrides(conf)

        prepare_inventories(
            conf, inventory, cloud_type, image, ssh_pub_key_content, run_dir
        )

        ceph_cluster_dict, _ = create_nodes(
            conf,
            inventory,
            cloud_cred,
            run_id,
            cloud_type,
            instances_name,
            custom_config=custom_config,
            ssh_private_key=ssh_private_key,
            ssh_pub_key=ssh_pub_key_content,
        )

        store_cluster_state(ceph_cluster_dict, store_file)
    except Exception as err:  # noqa: broad - report and exit with failure
        log.error(f"Provisioning failed: {err}")
        log.debug(traceback.format_exc())
        return 1

    print_summary(ceph_cluster_dict, store_file, run_dir)
    return 0


if __name__ == "__main__":
    arguments = docopt(doc)
    rc = run(arguments)
    log.info("final rc of provisioning %d" % rc)
    sys.exit(rc)
