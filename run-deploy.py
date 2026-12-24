#!/usr/bin/env python
"""
Standalone utility that provisions the systems (VMs) for a Ceph cluster and,
optionally, deploys Ceph on them.

The utility creates the systems described by the cluster configuration,
connects to them over SSH and writes the resulting cluster conf (YAML, no
pickle) to the store file before anything is deployed. The stored conf can be
consumed later using ``run.py --cloud baremetal --cluster-conf <store-file>``.

When ``--ceph-conf`` (with ``--release``) is passed, Ceph is deployed on the new
systems after the cluster conf is written: pre-requisites, cephadm deploy and
clients, in this fixed order. The ceph-conf is validated before any system is
created. A failed deploy exits with 1 and keeps the systems and the cluster
conf. Without ``--ceph-conf`` nothing is installed and no test is executed.

Note: existing instances are never deleted by this utility.
"""

import copy
import importlib
import os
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
    get_disk_info,
)
from compute.onecloud import expand_private_key_path
from compute.openshift import resolve_ocpvirt_credentials
from utility.log import Log
from utility.utils import (
    compose_container_image,
    create_run_dir,
    create_unique_test_name,
    generate_unique_id,
    is_image_digest,
    parse_custom_config_list,
    resolve_use_ipv6,
    split_container_image,
    validate_conf,
    validate_image,
)

doc = """
Provision the systems of a Ceph cluster and store the cluster state.

 Usage:
  run-deploy.py (--cluster-conf <file>)
        (--store-file <path>)
        (--cloud <type>)
        (--inventory <file>)
        (--instances-name <name>)
        [--cloud-cred <file>]
        [--image <image>]
        [--ssh-private-key <path>]
        [--ssh-pub-key <path>]
        [--ceph-conf <file>]
        [--release <version>]
        [--product <name>]
        [--custom-config <key>=<value>]...
        [--log-level <LEVEL>]
        [--log-dir <directory-name>]
        [--disable-console-log]

Options:
  -h --help                         show this screen
  --cluster-conf <file>             cluster configuration file
  --store-file <path>               file to which the generated cluster-conf YAML
                                    is written, usable as the cluster conf of
                                    run.py with --cloud baremetal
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
  --ceph-conf <file>                Ceph deployment configuration file (YAML)
  --release <version>               Ceph release version (e.g. 9.1, or community
                                    reef|squid|tentacle)
  --product <name>                  Ceph product name (community|redhat|ibm)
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
SUPPORTED_PRODUCTS = ("community", "redhat", "ibm")
COMMUNITY_RELEASES = ("reef", "squid", "tentacle")
ONECLOUD_DEFAULT_CRED = "~/osp-cred-ci-2.yaml"
REPO_ROOT = os.path.dirname(os.path.abspath(__file__))
ALLOWED_TOP_LEVEL_CEPH_CONF_KEYS = {"repo", "image", "cephadm", "prereq", "client"}
ALLOWED_CLIENT_KEYS = {
    "id",
    "node",
    "copy_admin_keyring",
    "install_packages",
    "caps",
    "copy_ceph_conf",
    "store-keyring",
}
DISALLOWED_CLIENT_KEYS = {
    "command": "Invalid client key 'command': client steps in ceph-conf always use 'add'",
    "nodes": "Invalid client key 'nodes': use a single 'node' string instead",
    "rhcs_version": "Invalid client key 'rhcs_version': CDN releases are not supported in ceph-conf",
    "git_clone": "Invalid client key 'git_clone': test environment setup is not supported in ceph-conf",
    "git_node_role": "Invalid client key 'git_node_role': test environment setup is not supported in ceph-conf",
    "remove_packages": "Invalid client key 'remove_packages': client removal is not supported in ceph-conf",
    "remove_admin_keyring": "Invalid client key 'remove_admin_keyring': client removal is not supported in ceph-conf",
}
PREREQ_MODULE = "install_prereq.py"
CEPHADM_MODULE = "test_cephadm.py"
CLIENT_MODULE = "test_client.py"
DEFAULT_CLIENT_PACKAGES = ["ceph-common"]
# Directories (relative to the repository root) searched for the step modules.
# Same list as run.py so that the modules resolve their siblings identically.
MODULE_PATHS = (
    "tests",
    "tests/rados",
    "tests/cephadm",
    "tests/rbd",
    "tests/rbd/rest",
    "tests/rbd_mirror",
    "tests/cephfs",
    "tests/iscsi",
    "tests/rgw",
    "tests/ceph_ansible",
    "tests/ceph_installer",
    "tests/mgr",
    "tests/dashboard",
    "tests/misc_env",
    "tests/parallel",
    "tests/upgrades",
    "tests/ceph_volume",
    "tests/nvmeof",
    "tests/nvmeof/rest",
    "tests/rgw/rest",
    "tests/nfs",
    "tests/smb",
    "tests/scale",
)


def load_file(file_name):
    """Retrieve yaml data content from file."""
    file_path = os.path.abspath(os.path.expanduser(file_name))
    with open(file_path, "r") as conf_:
        content = yaml.safe_load(conf_)

    return content


def load_ceph_conf(file):
    """Load and validate the --ceph-conf YAML file.

    Args:
        file: Path to the ceph-conf YAML file or open file-like object.

    Returns:
        Validated ceph-conf dict.

    Raises:
        ValueError: If validation fails.
    """
    if isinstance(file, (str, bytes, os.PathLike)):
        file_path = os.path.abspath(os.path.expanduser(file))
        with open(file_path, "r") as f:
            conf = yaml.safe_load(f)
    else:
        conf = yaml.safe_load(file)

    if not isinstance(conf, dict):
        raise ValueError(
            f"Invalid ceph-conf: expected a mapping at top level, got {type(conf).__name__}"
        )

    for key in conf:
        if key not in ALLOWED_TOP_LEVEL_CEPH_CONF_KEYS:
            if key in ("release", "product"):
                raise ValueError(
                    f"Found '{key}' in ceph-conf; use CLI option '--{key}' instead"
                )
            if key in ("build", "platform"):
                raise ValueError(
                    f"Key '{key}' in ceph-conf is not configurable (platform is derived "
                    "at runtime, build is not needed with custom repo/image)"
                )
            if (
                key in ("tests", "deploy-suite", "suite")
                or key.startswith("test")
                or key.endswith("-suite")
                or key.endswith("_suite")
            ):
                raise ValueError(
                    f"Found '{key}' in ceph-conf; test suites are not supported, "
                    "use 'prereq', 'cephadm', and 'client' sections"
                )
            if key == "ceph_config":
                raise ValueError(
                    "Top-level 'ceph_config' in ceph-conf is not supported; "
                    "use 'cephadm.ceph_config' instead"
                )
            raise ValueError(
                f"Unknown top-level key '{key}' in ceph-conf. Allowed keys are: "
                f"{', '.join(sorted(ALLOWED_TOP_LEVEL_CEPH_CONF_KEYS))}"
            )

    # 1. repo (required non-empty string)
    if "repo" not in conf:
        raise ValueError("Missing required top-level key 'repo' in ceph-conf")
    if not isinstance(conf["repo"], str) or not conf["repo"].strip():
        raise ValueError("Top-level key 'repo' in ceph-conf must be a non-empty string")

    # 2. image (required string: registry/name:tag or registry/name@sha256:<hex>)
    if "image" not in conf:
        raise ValueError("Missing required top-level key 'image' in ceph-conf")
    if not isinstance(conf["image"], str) or not conf["image"].strip():
        raise ValueError(
            "Top-level key 'image' in ceph-conf must be a non-empty string"
        )

    image_ref = conf["image"].strip()
    registry, img_name, tag = split_container_image(image_ref)
    if not registry or not img_name or not tag:
        raise ValueError(
            f"Invalid container image '{image_ref}' in ceph-conf: "
            "missing registry, name, or tag/digest"
        )
    if "@" in image_ref or tag.startswith("sha256:"):
        if not is_image_digest(tag):
            raise ValueError(
                f"Invalid container image '{image_ref}' in ceph-conf: "
                "malformed image digest"
            )

    # 3. prereq (optional dict)
    if "prereq" in conf:
        if not isinstance(conf["prereq"], dict):
            raise ValueError("Section 'prereq' in ceph-conf must be a mapping")

    # 4. cephadm (required dict, non-empty steps list)
    if "cephadm" not in conf:
        raise ValueError("Missing required top-level key 'cephadm' in ceph-conf")
    if not isinstance(conf["cephadm"], dict):
        raise ValueError("Section 'cephadm' in ceph-conf must be a mapping")

    cephadm_section = conf["cephadm"]
    if "steps" not in cephadm_section:
        raise ValueError("Section 'cephadm' must contain a 'steps' list")
    if (
        not isinstance(cephadm_section["steps"], list)
        or len(cephadm_section["steps"]) == 0
    ):
        raise ValueError("Section 'cephadm.steps' must be a non-empty list")

    for idx, step in enumerate(cephadm_section["steps"]):
        if (
            not isinstance(step, dict)
            or "config" not in step
            or not isinstance(step["config"], dict)
        ):
            raise ValueError(
                f"Step #{idx + 1} in 'cephadm.steps' must be a mapping containing a 'config' mapping"
            )
        step_cfg = step["config"]
        if step_cfg.get("command") == "bootstrap":
            args = step_cfg.get("args")
            if isinstance(args, dict):
                if "rhcs-version" in args or "release" in args:
                    raise ValueError(
                        "Baseline-pinned bootstrap steps ('rhcs-version' or 'release' in args) "
                        "are not supported in ceph-conf"
                    )
                if str(args.get("custom_repo", "")).lower() == "cdn":
                    raise ValueError("CDN custom_repo is not supported in ceph-conf")
            if str(step_cfg.get("custom_repo", "")).lower() == "cdn":
                raise ValueError("CDN custom_repo is not supported in ceph-conf")

    if "ceph_config" in cephadm_section:
        ceph_cfg = cephadm_section["ceph_config"]
        if not isinstance(ceph_cfg, dict) or not all(
            isinstance(v, dict) for v in ceph_cfg.values()
        ):
            raise ValueError(
                "'cephadm.ceph_config' must be a mapping of section names to settings mappings"
            )

    # 5. client (optional list of dicts)
    if "client" in conf:
        if not isinstance(conf["client"], list):
            raise ValueError("Section 'client' in ceph-conf must be a list")

        for idx, item in enumerate(conf["client"]):
            if not isinstance(item, dict):
                raise ValueError(f"Client entry #{idx + 1} must be a mapping")

            for k in item:
                if k in DISALLOWED_CLIENT_KEYS:
                    raise ValueError(
                        f"Client entry #{idx + 1}: {DISALLOWED_CLIENT_KEYS[k]}"
                    )
                if k not in ALLOWED_CLIENT_KEYS:
                    raise ValueError(
                        f"Client entry #{idx + 1}: unsupported client configuration key '{k}'"
                    )

            if "id" not in item:
                raise ValueError(f"Client entry #{idx + 1} missing required key 'id'")
            if not isinstance(item["id"], str) or not item["id"].strip():
                raise ValueError(
                    f"Client entry #{idx + 1} 'id' must be a non-empty string"
                )

            if "node" not in item:
                raise ValueError(f"Client entry #{idx + 1} missing required key 'node'")
            if not isinstance(item["node"], str) or not item["node"].strip():
                raise ValueError(
                    f"Client entry #{idx + 1} 'node' must be a non-empty string "
                    "(dict or list format not supported)"
                )

            if "copy_admin_keyring" not in item:
                raise ValueError(
                    f"Client entry #{idx + 1} missing required key 'copy_admin_keyring'"
                )
            if not isinstance(item["copy_admin_keyring"], bool):
                raise ValueError(
                    f"Client entry #{idx + 1} 'copy_admin_keyring' must be a boolean"
                )

            if "install_packages" in item:
                if not isinstance(item["install_packages"], list) or not all(
                    isinstance(p, str) and p.strip() for p in item["install_packages"]
                ):
                    raise ValueError(
                        f"Client entry #{idx + 1} 'install_packages' must be a list of strings"
                    )

            if "caps" in item:
                if not isinstance(item["caps"], dict) or not all(
                    isinstance(k, str) and isinstance(v, str)
                    for k, v in item["caps"].items()
                ):
                    raise ValueError(
                        f"Client entry #{idx + 1} 'caps' must be a mapping of string to string"
                    )

            if "copy_ceph_conf" in item and not isinstance(
                item["copy_ceph_conf"], bool
            ):
                raise ValueError(
                    f"Client entry #{idx + 1} 'copy_ceph_conf' must be a boolean"
                )

            if "store-keyring" in item and not isinstance(item["store-keyring"], bool):
                raise ValueError(
                    f"Client entry #{idx + 1} 'store-keyring' must be a boolean"
                )

    log.info(f"Loaded ceph-conf with repo='{conf['repo']}' and image='{conf['image']}'")
    return conf


class StaticBuildInfo:
    """Static build information replacing CephTestManifest for run-deploy."""

    RELEASE_MAP = {"reef": 7, "squid": 8, "tentacle": 9}

    def __init__(self, product: str, release: str, platform: str) -> None:
        self.product = product
        self.platform = platform
        if product == "community":
            self.release = self.RELEASE_MAP.get(str(release), release)
        else:
            self.release = release
        self.build_type = None
        self.repository = None
        self.repo_id = None
        self.custom_images = {}


def detect_platform(ceph_cluster_dict: dict) -> str:
    """Detect platform from node distro_info across clusters.

    Args:
        ceph_cluster_dict: Dict of cluster_name -> cluster object.

    Returns:
        Platform string like 'rhel-9' or 'rocky-10'.

    Raises:
        ValueError: If ceph_cluster_dict is empty, contains no nodes,
                    or distro_info is missing required keys ('ID', 'VERSION_ID').
    """
    if not ceph_cluster_dict:
        raise ValueError("Cannot detect platform: ceph_cluster_dict is empty.")

    first_platform = None
    first_node_name = None

    for cluster in ceph_cluster_dict.values():
        nodes = getattr(cluster, "node_list", cluster)
        for node in nodes:
            distro = getattr(node, "distro_info", None)
            if distro is None:
                raise ValueError(
                    f"Node '{getattr(node, 'hostname', getattr(node, 'id', node))}' has no distro_info."
                )
            if "ID" not in distro or "VERSION_ID" not in distro:
                node_id = getattr(node, "hostname", getattr(node, "id", str(node)))
                raise ValueError(
                    f"Node '{node_id}' distro_info is missing required key ('ID' or 'VERSION_ID')."
                )
            os_id = distro["ID"].lower()
            version_id = distro["VERSION_ID"].strip('"')
            major = version_id.split(".")[0]
            node_platform = f"{os_id}-{major}"

            if first_platform is None:
                first_platform = node_platform
                first_node_name = getattr(
                    node, "hostname", getattr(node, "id", "first node")
                )
            elif node_platform != first_platform:
                curr_node_name = getattr(node, "hostname", getattr(node, "id", "node"))
                log.warning(
                    f"Node '{curr_node_name}' platform '{node_platform}' differs from "
                    f"first node '{first_node_name}' platform '{first_platform}'. "
                    f"Using '{first_platform}'."
                )

    if first_platform is None:
        raise ValueError("Cannot detect platform: no nodes found in ceph_cluster_dict.")

    log.info(f"Detected platform: {first_platform}")
    return first_platform


def build_step_config(
    step_config: dict,
    repo: str,
    image: str,
    cloud_type: str,
    build_info: StaticBuildInfo,
    custom_config_dict=None,
) -> dict:
    """Produce the per-step config dictionary needed by install modules.

    Args:
        step_config: Base config dictionary for the step.
        repo: Base repository URL.
        image: Container image reference.
        cloud_type: Cloud infrastructure type (e.g. 'ibmc', 'aws').
        build_info: StaticBuildInfo instance with build metadata.
        custom_config_dict: Optional dict of custom configuration key-values.

    Returns:
        New dict with merged step configuration and build keys.
    """
    config = copy.deepcopy(step_config) if step_config else {}

    if not config.get("base_url"):
        config["base_url"] = repo

    registry, img_name, tag = split_container_image(image)

    if "ceph_docker_registry" not in config:
        config["ceph_docker_registry"] = registry
    if "ceph_docker_image" not in config:
        config["ceph_docker_image"] = img_name
    if "ceph_docker_image_tag" not in config:
        config["ceph_docker_image_tag"] = tag
    if "container_image" not in config:
        config["container_image"] = compose_container_image(registry, img_name, tag)

    if "cloud-type" not in config:
        config["cloud-type"] = cloud_type

    if "rhbuild" not in config:
        config["rhbuild"] = f"{build_info.release}-{build_info.platform}"
    if "manifest" not in config:
        config["manifest"] = build_info
    if "product" not in config:
        config["product"] = build_info.product
    if "platform" not in config:
        config["platform"] = build_info.platform
    if "release" not in config:
        config["release"] = build_info.release
    if "ibm_build" not in config:
        config["ibm_build"] = build_info.product == "ibm"
    if "build_type" not in config:
        config["build_type"] = None

    if custom_config_dict:
        if (
            "enable-fips-mode" in custom_config_dict
            and "enable_fips_mode" not in config
        ):
            config["enable_fips_mode"] = custom_config_dict["enable-fips-mode"]

        if "enable-firewall" in custom_config_dict and "enable_firewall" not in config:
            config["enable_firewall"] = custom_config_dict["enable-firewall"]

        if (
            "podman-auth-file" in custom_config_dict
            and "podman_auth_file" not in config
        ):
            config["podman_auth_file"] = custom_config_dict["podman-auth-file"]

        if (
            "parallel_spawn_interval" in custom_config_dict
            and "parallel_spawn_interval" not in config
        ):
            config["parallel_spawn_interval"] = custom_config_dict[
                "parallel_spawn_interval"
            ]

        if (
            "parallel_max_worker" in custom_config_dict
            and "parallel_max_worker" not in config
        ):
            config["parallel_max_worker"] = custom_config_dict["parallel_max_worker"]

    return config


def build_test_data(custom_config=None, custom_config_dict=None) -> dict:
    """Build the test_data dictionary passed to test step modules.

    Args:
        custom_config: List of 'key=value' strings from --custom-config.
        custom_config_dict: Pre-parsed dictionary of custom config options.

    Returns:
        Dict with 'custom-config', 'custom-config-file', and 'custom_config_dict'.
    """
    if custom_config_dict is None:
        custom_config_dict = parse_custom_config_list(custom_config)
    return {
        "custom-config": custom_config,
        "custom-config-file": None,
        "custom_config_dict": copy.deepcopy(custom_config_dict),
    }


def _inject_ceph_config(cephadm_config: dict, ceph_config: dict) -> None:
    """Merge ceph_config into args.config of every bootstrap step (in place).

    The sections are merged per section; values defined by the step win.
    """
    for step in cephadm_config.get("steps", []):
        step_cfg = step["config"]
        if step_cfg.get("command") != "bootstrap":
            continue
        if not isinstance(step_cfg.get("args"), dict):
            step_cfg["args"] = {}
        step_args = step_cfg["args"]
        existing = step_args.get("config")
        merged = copy.deepcopy(ceph_config)
        if isinstance(existing, dict):
            for section, values in existing.items():
                if isinstance(values, dict) and isinstance(merged.get(section), dict):
                    merged[section].update(copy.deepcopy(values))
                else:
                    merged[section] = copy.deepcopy(values)
        step_args["config"] = merged


def build_deploy_steps(ceph_conf: dict) -> list:
    """Assemble the fixed, ordered install steps from a loaded ceph-conf.

    Order: prerequisites, cephadm deploy, one client step per 'client' item.
    No validation is done here (see load_ceph_conf). The ceph_conf is never
    mutated: every step receives fresh deep copies of its section.

    Args:
        ceph_conf: dict returned by load_ceph_conf.

    Returns:
        List of step dicts with the keys name, desc, module, config and
        abort-on-fail, in the shape run.py expects of a suite 'test' entry.
    """
    steps = [
        {
            "name": "setup pre-requisites",
            "desc": "Setup phase for Ceph install pre-requisites",
            "module": PREREQ_MODULE,
            "config": copy.deepcopy(ceph_conf.get("prereq") or {}),
            "abort-on-fail": True,
        }
    ]

    cephadm_config = copy.deepcopy(ceph_conf["cephadm"])
    ceph_config = cephadm_config.pop("ceph_config", None)
    if ceph_config:
        _inject_ceph_config(cephadm_config, ceph_config)
    steps.append(
        {
            "name": "Deploy cluster using cephadm",
            "desc": "Bootstrap the cluster and deploy the services using cephadm",
            "module": CEPHADM_MODULE,
            "config": cephadm_config,
            "abort-on-fail": True,
        }
    )

    for item in ceph_conf.get("client") or []:
        client_config = copy.deepcopy(item)
        client_config["command"] = "add"
        if "install_packages" not in client_config:
            client_config["install_packages"] = list(DEFAULT_CLIENT_PACKAGES)
        steps.append(
            {
                "name": f"configure client {item['id']}",
                "desc": f"Configure the client {item['id']} on {item['node']}",
                "module": CLIENT_MODULE,
                "config": client_config,
                "abort-on-fail": True,
            }
        )

    return steps


def _print_step_summary(results: list) -> None:
    """Print a concise per-step summary, visible with --disable-console-log."""
    print("\nDeploy steps:")
    for result in results:
        print(f"  {result['status']:<8s} {result['name']}")


def run_deploy_steps(
    steps: list,
    ceph_cluster_dict: dict,
    clients: list,
    repo: str,
    image: str,
    cloud_type: str,
    build_info: StaticBuildInfo,
    test_data: dict,
    run_dir: str,
    run_id: str,
    disable_console_log: bool = False,
) -> list:
    """Run the deploy steps sequentially, stopping at the first failure.

    Reduced version of the test loop of run.py: no xunit, polarion, report
    portal, sosreport, performance monitoring, e-mail or skip-tc handling.

    Args:
        steps: list returned by build_deploy_steps.
        ceph_cluster_dict: cluster name -> Ceph object, from create_nodes.
        clients: list of client nodes, from create_nodes.
        repo: base repository URL (ceph-conf 'repo').
        image: container image reference (ceph-conf 'image').
        cloud_type: cloud the systems were provisioned on.
        build_info: StaticBuildInfo of the deployed build.
        test_data: dict returned by build_test_data.
        run_dir: directory receiving the per-step logs.
        run_id: unique id of this run.
        disable_console_log: stop the logging to the console.

    Returns:
        List of result dicts (name, module, status, duration) of the executed
        steps. status is 'Pass', 'Failed' or 'Skipped'; the last entry is the
        failing one when a step failed.
    """
    for path in MODULE_PATHS:
        full_path = os.path.join(REPO_ROOT, path)
        if full_path not in sys.path:
            sys.path.append(full_path)

    run_config: dict = {"log_dir": run_dir, "run_id": run_id}
    custom_config_dict = (test_data or {}).get("custom_config_dict")
    test_names = []
    results = []

    for step in steps:
        unique_name = create_unique_test_name(step["name"], test_names)
        test_names.append(unique_name)

        log_link = log.configure_logger(unique_name, run_dir, disable_console_log)
        run_config.update({"test_name": unique_name, "log_link": log_link})
        mod_file_name = os.path.splitext(step["module"])[0]
        step_mod = importlib.import_module(mod_file_name)
        print(f"\nRunning step: {step['name']}")
        if log_link:
            print(f"Step logfile location: {log_link}")

        log.info(f"Running step {step['module']}")
        start = time.time()
        rc = 0

        for cluster_name in step.get("clusters", ceph_cluster_dict):
            if step.get("clusters"):
                step_config = step["clusters"][cluster_name].get("config", {})
            else:
                step_config = step.get("config", {})

            config = build_step_config(
                step_config, repo, image, cloud_type, build_info, custom_config_dict
            )

            try:
                _rhcs_version = config.get("build", build_info.release)
                ceph_cluster_dict[cluster_name].rhcs_version = _rhcs_version
                rc = step_mod.run(
                    ceph_cluster=ceph_cluster_dict[cluster_name],
                    ceph_nodes=ceph_cluster_dict[cluster_name],
                    config=config,
                    parallel=step.get("parallel", []),
                    test_data=test_data,
                    ceph_cluster_dict=ceph_cluster_dict,
                    clients=clients,
                    run_config=run_config,
                )
            except Exception as err:  # noqa: broad - any step failure stops the run
                log.error(f"Step '{step['name']}' raised an exception: {err}")
                log.debug(traceback.format_exc())
                rc = 1

            if rc != 0:
                break

        if rc == 0:
            status = "Pass"
        elif rc == -1:
            status = "Skipped"
        else:
            status = "Failed"
        log.info(f"Step {step['name']} status: {status}")
        results.append(
            {
                "name": step["name"],
                "module": step["module"],
                "status": status,
                "duration": time.time() - start,
            }
        )

        if status == "Failed":
            log.error(f"Step '{step['name']}' failed, aborting the deploy")
            break

    _print_step_summary(results)
    return results


def validate_inputs(args):
    """Validate the command line arguments before any resource is touched.

    Args:
        args:   arguments parsed by docopt

    Returns:
        dict with the resolved cloud, cloud credential file, instance name,
        and deploy parameters (deploy, ceph_conf, release, product)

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

    cluster_conf_path = os.path.realpath(os.path.expanduser(args["--cluster-conf"]))
    store_file_path = os.path.realpath(os.path.expanduser(args["--store-file"]))
    if cluster_conf_path == store_file_path:
        raise ValueError(
            "--store-file must not resolve to the same file as --cluster-conf."
        )

    ceph_conf = args.get("--ceph-conf")
    release = args.get("--release")
    product = args.get("--product")

    if (release or product) and not ceph_conf:
        raise ValueError("--release and --product can only be used with --ceph-conf.")

    if ceph_conf and not release:
        raise ValueError("--release is required when --ceph-conf is specified.")

    ceph_conf_path = None
    if ceph_conf:
        ceph_conf_path = os.path.expanduser(ceph_conf)
        if not os.path.isfile(ceph_conf_path) or not os.access(ceph_conf_path, os.R_OK):
            raise ValueError(
                "The file provided to --ceph-conf does not exist or is not readable."
            )

        product = product or "redhat"
        if product not in SUPPORTED_PRODUCTS:
            raise ValueError(
                f"Unsupported product '{product}'. Supported products are: "
                f"{', '.join(SUPPORTED_PRODUCTS)}"
            )

        if product == "community" and release not in COMMUNITY_RELEASES:
            raise ValueError(
                f"Unsupported community release '{release}'. Supported community "
                f"releases are: {', '.join(COMMUNITY_RELEASES)}"
            )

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
        "deploy": ceph_conf is not None,
        "ceph_conf": ceph_conf_path,
        "release": release,
        "product": product,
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


def capture_volumes(node):
    """Reads the data disks of a node over SSH.

    Must run before the deploy: once the OSDs are created the disks are claimed
    by LVM. Only the nodes that own volumes (non-empty ``node.volume_list``) are
    read; the boot disk is never returned (see ``ceph.utils.get_disk_info``).

    Args:
        node    CephNode connected over SSH

    Returns:
        list of device paths, empty when the node has no volumes

    Raises:
        RuntimeError when the node should have volumes but reports none
    """
    expected = len(node.volume_list)
    if not expected:
        return []

    label = f"{node.id} ({node.vmname})"
    volumes = get_disk_info(node)
    if not volumes:
        raise RuntimeError(
            f"Node {label} should have {expected} data volume(s) but reports none."
        )
    if len(volumes) != expected:
        log.warning(
            "Node %s: %d data disk(s) found, %d volume(s) expected. "
            "Review the volumes of the generated cluster conf.",
            label,
            len(volumes),
            expected,
        )
    return volumes


def _unique(values):
    """Returns the values without duplicates, keeping their first-seen order."""
    return list(dict.fromkeys(values))


def build_cluster_conf(
    ceph_cluster_dict, run_id, cloud_type, instances_name, clients=None
):
    """Builds the static (baremetal format) cluster conf of the provisioned systems.

    Reads the roles and, over SSH, the data disks of the nodes, so it has to be
    called before the deploy. Only the path of the SSH private key is recorded.

    Args:
        ceph_cluster_dict   cluster name -> Ceph object, as returned by create_nodes
        run_id              execution identifier
        cloud_type          cloud the systems were created in
        instances_name      system names
        clients             windows clients returned by create_nodes; they have no
                            baremetal representation and are skipped with a warning

    Returns:
        dict with one ``globals`` entry per cluster

    Raises:
        RuntimeError when no key path, no subnet or no volumes can be determined
    """
    for client in clients or []:
        log.warning(
            "Windows client %s is not represented in the cluster conf, skipped",
            getattr(client, "ip_address", "?"),
        )

    clusters = []
    for cluster_name, cluster in ceph_cluster_dict.items():
        subnets = []
        nodes = []
        for node in cluster:
            if not node.private_key_path:
                raise RuntimeError(
                    f"No SSH private key path is known for node {node.id} "
                    f"({node.vmname}), which the cluster conf requires as "
                    "root_private_key. The systems (run id "
                    f"{run_id}, instances name {instances_name}) already exist "
                    "and were not deleted. Re-run with --ssh-private-key <path>."
                )

            if node.subnet:
                subnets.append(node.subnet)

            entry = {
                "id": node.id,
                "hostname": node.hostname,
                "ip": node.ip_address,
                "role": [role for role in _unique(node.role) if role != "pool"],
                "root_private_key": node.private_key_path,
            }
            volumes = capture_volumes(node)
            if volumes:
                entry["volumes"] = volumes
            nodes.append(entry)

        subnets = _unique(subnets)
        if not subnets:
            raise RuntimeError(
                f"No subnet is known for the nodes of cluster {cluster_name}; "
                "the cluster conf requires networks.public."
            )
        if len(subnets) > 1:
            log.warning(
                "Cluster %s has several subnets %s; run.py --cloud baremetal "
                "applies only the first one (%s) to every node",
                cluster_name,
                subnets,
                subnets[0],
            )

        clusters.append(
            {
                "ceph-cluster": {
                    "name": cluster_name,
                    "networks": {"public": subnets},
                    "nodes": nodes,
                }
            }
        )

    log.info(
        "Cluster conf built for %d cluster(s) (cloud %s)", len(clusters), cloud_type
    )
    return {"globals": clusters}


def cluster_conf_header(run_id, cloud_type, instances_name):
    """Returns the comment lines placed at the top of the generated cluster conf."""
    return (
        f"# Generated by run-deploy.py (run id {run_id}, cloud {cloud_type}, "
        f"instances name {instances_name}).\n"
        "# Usable with: run.py --cloud baremetal --cluster-conf <this file> ...\n"
    )


def write_cluster_conf(conf, path, header=None):
    """Writes the cluster conf as YAML; the file is replaced only on complete write.

    Args:
        conf    dict returned by build_cluster_conf
        path    target file
        header  comment lines (see cluster_conf_header) placed before the YAML
    """
    if header is None:
        header = "# Generated by run-deploy.py.\n"
    target_dir = os.path.dirname(path)
    fd, tmp_name = tempfile.mkstemp(dir=target_dir, prefix=".run-deploy-")
    try:
        with os.fdopen(fd, "w") as cn:
            cn.write(header)
            yaml.safe_dump(conf, cn, default_flow_style=False, sort_keys=False)
        os.replace(tmp_name, path)
    except BaseException:
        if os.path.exists(tmp_name):
            os.remove(tmp_name)
        raise

    log.info("cluster_conf_file %s", path)


def print_summary(
    ceph_cluster_dict,
    store_file,
    run_dir,
    build_info=None,
    results=None,
    total_steps=0,
):
    """Display the run summary. No credentials are displayed.

    Args:
        ceph_cluster_dict: cluster name -> Ceph object of the provisioned systems.
        store_file: path of the generated cluster-conf YAML.
        run_dir: run directory.
        build_info: StaticBuildInfo of the deployed build; None for a
            provision-only run.
        results: result dicts returned by run_deploy_steps (deploy runs only).
        total_steps: number of deploy steps that were planned.
    """
    deployed = build_info is not None
    mode = "provision + deploy" if deployed else "provision"

    print(f"\nMode          : {mode}")
    if deployed:
        print(f"Release       : {build_info.release} ({build_info.product})")
        print(f"Platform      : {build_info.platform}")
        results = results or []
        passed = sum(1 for r in results if r["status"] == "Pass")
        failed = sum(1 for r in results if r["status"] == "Failed")
        print(
            f"Deploy steps  : {passed} passed, {failed} failed, "
            f"{total_steps} planned"
        )

    print("\nProvisioned systems:")
    for cluster_name, cluster in ceph_cluster_dict.items():
        print(f"  Cluster: {cluster_name}")
        for node in cluster:
            roles = ",".join(node.role)
            print(f"    {node.vmname:<40s} {str(node.ip_address):<40s} {roles}")

    print(f"\nCluster conf  : {store_file}")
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
    deploy = inputs["deploy"]
    custom_config = args.get("--custom-config") or None
    image = args.get("--image")
    disable_console_log = args.get("--disable-console-log") or False

    store_file = os.path.abspath(os.path.expanduser(args["--store-file"]))
    store_dir = os.path.dirname(store_file)

    run_id = generate_unique_id(length=6)
    run_dir = create_run_dir(run_id, args.get("--log-dir"))
    log.configure_logger("startup", run_dir, disable_console_log)

    build_info = None
    results = None
    steps = []

    try:
        if args.get("--log-level"):
            log.logger.setLevel(args["--log-level"].upper())

        # Fail before provisioning when the cluster conf cannot be stored
        os.makedirs(store_dir, exist_ok=True)
        if not os.access(store_dir, os.W_OK):
            raise RuntimeError(f"The directory {store_dir} is not writable.")

        # Fail before provisioning, so that no orphan systems are left behind
        ceph_conf = None
        if deploy:
            ceph_conf = load_ceph_conf(inputs["ceph_conf"])
            log.info(
                "Deploy requested: release %s, product %s, repo %s, image %s",
                inputs["release"],
                inputs["product"],
                ceph_conf["repo"],
                ceph_conf["image"],
            )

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

        ceph_cluster_dict, clients = create_nodes(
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

        if deploy:
            platform = detect_platform(ceph_cluster_dict)
            build_info = StaticBuildInfo(inputs["product"], inputs["release"], platform)
            test_data = build_test_data(custom_config, None)
            steps = build_deploy_steps(ceph_conf)

        # The disks are read before the deploy claims them; the YAML is written
        # before the deploy starts and never rewritten afterwards.
        cluster_conf = build_cluster_conf(
            ceph_cluster_dict, run_id, cloud_type, instances_name, clients
        )
        write_cluster_conf(
            cluster_conf,
            store_file,
            cluster_conf_header(run_id, cloud_type, instances_name),
        )

        if deploy:
            results = run_deploy_steps(
                steps,
                ceph_cluster_dict,
                clients,
                ceph_conf["repo"],
                ceph_conf["image"],
                cloud_type,
                build_info,
                test_data,
                run_dir,
                run_id,
                disable_console_log,
            )
    except Exception as err:  # noqa: broad - report and exit with failure
        log.error(f"Run failed: {err}")
        log.debug(traceback.format_exc())
        return 1

    # run_deploy_steps reconfigures the logger per step, hence print
    print_summary(
        ceph_cluster_dict,
        store_file,
        run_dir,
        build_info=build_info,
        results=results,
        total_steps=len(steps),
    )

    if deploy and (
        len(results) != len(steps) or any(r["status"] == "Failed" for r in results)
    ):
        print("\nDeploy failed; the systems and the cluster conf were kept.")
        return 1

    return 0


if __name__ == "__main__":
    arguments = docopt(doc)
    rc = run(arguments)
    log.info("final rc of provisioning %d" % rc)
    sys.exit(rc)
