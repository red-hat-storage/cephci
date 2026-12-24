import json
from copy import deepcopy

from looseversion import LooseVersion

from ceph.nvmeof.initiators.linux import Initiator
from ceph.parallel import parallel
from ceph.utils import get_node_by_id
from tests.nvmeof.workflows.constants import (
    DEFAULT_LISTENER_PORT,
    DEFAULT_NVME_METADATA_POOL,
)
from tests.nvmeof.workflows.inband_auth import create_dhchap_key
from tests.nvmeof.workflows.initiator import NVMeInitiator
from tests.nvmeof.workflows.log_collect import (
    flush_nvmeof_log_comments,
    safe_collect_nvmeof_service_journals,
    safe_collect_open_initiator_windows,
)
from tests.nvmeof.workflows.nvme_utils import get_network_mask
from utility.log import Log
from utility.utils import generate_unique_id, log_json_dump

LOG = Log(__name__)


def validate_subsystems(nvme_service, subsystem_config):
    """
    Validate that all the subsystems present in subsystem_config are correctly configured.
    Args:
        nvme_service: NvmeService instance
        subsystem_config: List of subsystem configurations to validate
    """
    # Use the first gateway's nvmegwcli for subsystem validation
    if not nvme_service.gateways:
        raise ValueError("No gateways available for subsystem validation")

    gateway = nvme_service.gateways[0]
    args = {"base_cmd_args": {"format": "json"}}
    subsystem_list = gateway.subsystem.list(**args)
    subsystem_list = (
        json.loads(subsystem_list[0])["subsystems"] if subsystem_list else []
    )
    if not subsystem_list:
        raise ValueError("No subsystems found after configuration")

    actual_nqns = {
        s.get("nqn") or s.get("subnqn")
        for s in subsystem_list
        if s.get("nqn") or s.get("subnqn")
    }
    for sub_cfg in subsystem_config:
        nqn = sub_cfg.get("nqn") or sub_cfg.get("subnqn")
        if not nqn:
            raise ValueError("Subsystem NQN not provided in subsystem_config")
        if nqn not in actual_nqns:
            raise ValueError(
                f"Subsystem {nqn} not found in configured subsystems "
                f"(have {sorted(actual_nqns)})"
            )

    if len(subsystem_list) > len(subsystem_config):
        LOG.info(
            "More subsystems present on gateway than in this test config "
            "(%s from config, %s total); treating extras as pre-existing",
            len(subsystem_config),
            len(subsystem_list),
        )


def configure_subsystems(nvme_service, ceph_cluster=None, subsystem_config=None):
    """
    Configure subsystems, hosts, and namespaces for this gateway group.
    This is done once per group, not per gateway.
    Args:
        nvme_service: NvmeService instance
        ceph_cluster: Ceph cluster object
        subsystem_config: Optional subsystem list; defaults to nvme_service.config
    """

    # Configure subsystem
    def configure_subsystem(nvme_service, sub_cfg):
        nqn = sub_cfg.get("nqn") or sub_cfg.get("subnqn")
        if not nqn:
            raise ValueError("Subsystem NQN not provided in subsystem_config")

        # Use the first gateway's nvmegwcli for subsystem configuration
        if not nvme_service.gateways:
            raise ValueError("No gateways available for subsystem configuration")

        gateway = nvme_service.gateways[0]

        # Configure subsystem using nvmegwcli
        sub_args = {"subsystem": nqn}
        if sub_cfg.get("serial"):
            sub_args["serial-number"] = sub_cfg.get("serial")

        # Configure inband authentication if specified
        if sub_cfg.get("inband_auth"):
            sub_cfg["gw_group"] = nvme_service.group

            # Uncomment the below lines for debugging
            gateway.gateway.set_log_level(**{"args": {"level": "DEBUG"}})
            gateway.loglevel.set(**{"args": {"level": "DEBUG"}})

            # Get auth_mode from nvme_service config (gwgroup level) if not in sub_cfg
            if "auth_mode" not in sub_cfg and nvme_service.config.get(
                "inband_auth_mode"
            ):
                sub_cfg["auth_mode"] = nvme_service.config.get("inband_auth_mode")

            # if sub_cfg.get("inband_auth"):
            sub_cfg.update(
                {"initiators": create_dhchap_key(sub_cfg, nvme_service.ceph_cluster)}
            )
            sub_args["dhchap-key"] = sub_cfg["dhchap-key"]
        elif sub_cfg.get("dhchap-key"):
            sub_args["dhchap-key"] = sub_cfg["dhchap-key"]

        # Add Subsystem
        release = nvme_service.ceph_cluster.rhcs_version
        if release >= "8.0":
            no_group_append = sub_cfg.get("no-group-append", True)
        else:
            no_group_append = sub_cfg.get("no-group-append", False)

        # HA is the default for a gateway group. subsystem add rejects --enable-ha.
        args = {
            **sub_args,
            "max-namespaces": sub_cfg.get("max_ns", 32),
            "no-group-append": no_group_append,
        }

        if LooseVersion(nvme_service.ceph_version) >= LooseVersion("20.2.1"):
            secure_listener = bool(sub_cfg.get("secure_listener"))
            if secure_listener:
                # V1 podman CLI uses hyphenated flag (--secure-listeners);
                # V2 ceph-nvmeof CLI uses underscored flag (--secure_listeners).
                secure_key = (
                    "secure-listeners"
                    if getattr(gateway, "v1", False)
                    else "secure_listeners"
                )
                args[secure_key] = sub_cfg.get("secure_listener")
            # Spec listener_network_masks and a subsystem network-mask are
            # mutually exclusive. skip_network_mask creates a subsystem with
            # neither, so a later set_use_group_config_network_masks can opt in.
            use_group_masks = sub_cfg.get("use_group_config_network_masks")
            if isinstance(use_group_masks, str):
                use_group_masks = use_group_masks.strip().lower() in (
                    "true",
                    "1",
                    "yes",
                )
            else:
                use_group_masks = bool(use_group_masks)
            if use_group_masks:
                raw_mask = sub_cfg.get("network_mask", sub_cfg.get("network-mask"))
                if raw_mask not in (None, False, "", "false", "False", "no", "No"):
                    raise ValueError(
                        f"{nqn}: network_mask and use_group_config_network_masks "
                        "are mutually exclusive"
                    )
                args["use-group-config-network-masks"] = True
            # TLS-PSK / secure listeners use manual ``listener add --secure``.
            # ``subsystem add --network_mask`` auto-listeners conflict with that
            # ("manual listeners or network mask, not both") and often leave
            # zero listeners after GW redeploy. Suites can set
            # network_mask: false to force manual listeners on plain paths too.
            tls_psk = bool(getattr(nvme_service, "tls_psk", False))
            use_network_mask = not (
                tls_psk
                or secure_listener
                or use_group_masks
                or sub_cfg.get("skip_network_mask")
            )
            if sub_cfg.get("skip_network_mask"):
                LOG.info(
                    "Subsystem %s created with no network mask (skip_network_mask)",
                    nqn,
                )
            if "network_mask" in sub_cfg or "network-mask" in sub_cfg:
                explicit = sub_cfg.get("network_mask", sub_cfg.get("network-mask"))
                if explicit is False or explicit in ("", "false", "False", "no", "No"):
                    use_network_mask = False
                elif explicit and not (tls_psk or secure_listener or use_group_masks):
                    use_network_mask = True
            if use_network_mask:
                if sub_cfg.get("listener_port"):
                    args["port"] = sub_cfg.get("listener_port")
                args["network-mask"] = (
                    sub_cfg.get("network_mask")
                    or sub_cfg.get("network-mask")
                    or get_network_mask(nvme_service.gateways)
                )
            elif use_group_masks and sub_cfg.get("listener_port"):
                args["port"] = sub_cfg.get("listener_port")

        try:
            gateway.subsystem.add(**{"args": args})
        except Exception as exc:
            msg = str(exc).lower()
            if "already" not in msg and "exist" not in msg:
                raise
            LOG.info("Subsystem %s already present, reusing it: %s", nqn, exc)

    if subsystem_config is None:
        subsystem_config = nvme_service.config.get("subsystems", [])
    for sub_cfg in subsystem_config:
        with parallel() as p:
            p.spawn(configure_subsystem, nvme_service, sub_cfg)

    # Validate subsystems
    validate_subsystems(nvme_service, subsystem_config)
    initiators = []
    for sub_cfg in subsystem_config:
        if sub_cfg.get("initiators", []):
            initiators.extend(sub_cfg["initiators"])
    return initiators


def validate_hosts(gateway, expected_hosts, nqn):
    """
    Validate that all the expected hosts are correctly configured in the gateway.
    Args:
        gateway: NVMeGateway instance
        expected_hosts: List of expected host NQNs to validate
    """
    args = {"base_cmd_args": {"format": "json"}, "args": {"subsystem": nqn}}
    out, _ = gateway.host.list(**args)
    allow_any_host = json.loads(out)["allow_any_host"]

    if isinstance(expected_hosts, bool):
        if expected_hosts != allow_any_host:
            raise ValueError("Open host access '*' not found in configured hosts")
    else:
        host_list = json.loads(out) if out else []
        configured_host_nqns = [host["nqn"] for host in host_list["hosts"]]
        for expected_host in expected_hosts:
            if expected_host not in configured_host_nqns:
                raise ValueError(
                    f"Expected host {expected_host} not found in configured hosts"
                )


def configure_hosts(gateway, config: dict, ceph_cluster=None, initiators=None):
    """
    Configure hosts for this specific gateway.
    This is called per gateway since each gateway needs its own hosts.
    Args:
        gateway: NVMeGateway instance
        config: Test configuration (can be full config or subsystem-specific config).
        ceph_cluster: Ceph cluster object
        initiators: Optional list to append initiators to. If None, a new list is created and returned.
    Returns:
        List of initiators created during host configuration
    """
    subsystem_config = config.get("subsystems", [])

    # Initialize initiators list if not provided
    if initiators is None:
        initiators = []

    for sub_cfg in subsystem_config:
        # Configure hosts if specified
        nqn = sub_cfg.get("nqn") or sub_cfg.get("subnqn")
        LOG.info(f"configure_hosts: Processing subsystem {nqn}")

        # Ensure subnqn is set in sub_cfg (needed for create_dhchap_key)
        if "subnqn" not in sub_cfg:
            sub_cfg["subnqn"] = nqn

        # Ensure auth_mode is set from config level if not already set in subsystem config
        if "auth_mode" not in sub_cfg and config.get("inband_auth_mode"):
            sub_cfg["auth_mode"] = config.get("inband_auth_mode")
            LOG.info(
                f"configure_hosts: Setting auth_mode={sub_cfg['auth_mode']} for subsystem {nqn}"
            )

        sub_args = {"subsystem": nqn}
        if sub_cfg.get("allow_host"):
            try:
                gateway.host.add(
                    **{"args": {**sub_args, **{"host": repr(sub_cfg["allow_host"])}}}
                )
            except Exception as exc:
                msg = str(exc).lower()
                if "already" not in msg and "exist" not in msg:
                    raise
                LOG.info("Host already present: %s", exc)
            if sub_cfg["allow_host"] == "*":
                validate_hosts(gateway, True, nqn)
            else:
                validate_hosts(gateway, [sub_cfg["allow_host"]], nqn)
        if sub_cfg.get("hosts"):
            hosts = sub_cfg["hosts"]
            if not isinstance(hosts, list):
                hosts = [hosts]
            LOG.info(f"configure_hosts: Found {len(hosts)} hosts for subsystem {nqn}")
            for host in hosts:
                node_id = host.get("node") if isinstance(host, dict) else host
                initiator_node = get_node_by_id(ceph_cluster, node_id)

                # Check if initiator already exists from configure_subsystems (for bidirectional auth)
                # Only check initiators from current group's list, not global dictionary
                initiator = None
                if initiators:
                    # Look for existing initiator with matching node and nqn
                    # This ensures we only reuse initiators from the current gateway group
                    for existing_init in initiators:
                        if (
                            existing_init.node.id == node_id
                            and existing_init.nqn == nqn
                        ):
                            initiator = existing_init
                            LOG.info(
                                f"configure_hosts: Reusing existing initiator from current \
                                    group for node={node_id}, nqn={nqn}"
                            )
                            break

                # Generate key for host NQN if inband_auth is enabled and key doesn't exist
                sub_cfg.pop("dhchap-key", None)
                if sub_cfg.get("inband_auth"):
                    if not initiator or not initiator.host_key:
                        # Key doesn't exist, generate it
                        # create_dhchap_key returns initiators with auth_mode set
                        # Create a config with just this host for create_dhchap_key
                        host_sub_cfg = sub_cfg.copy()
                        host_sub_cfg["hosts"] = [host]
                        # Pass only current group's initiators to avoid reusing initiators from other groups
                        # This ensures each gateway group gets its own initiators
                        host_initiators = create_dhchap_key(
                            host_sub_cfg,
                            ceph_cluster,
                            update_host_key=True,
                            initiators=initiators,  # Only pass current group's initiators
                        )
                        # create_dhchap_key returns a list, get the first (and only) initiator
                        if host_initiators:
                            initiator = host_initiators[0]
                        else:
                            # Fallback: create initiator if create_dhchap_key didn't return one
                            if not initiator:
                                initiator = NVMeInitiator(initiator_node)
                            # Set auth_mode manually
                            if "auth_mode" in host_sub_cfg:
                                initiator.auth_mode = host_sub_cfg["auth_mode"]
                    # Use existing host key if initiator already has one
                    if initiator.host_key:
                        host["dhchap-key"] = initiator.host_key
                    sub_cfg["dhchap-key"] = host.get("dhchap-key")
                    sub_args["dhchap-key"] = host.get("dhchap-key")
                else:
                    # No auth, create a basic initiator if not already exists
                    if not initiator:
                        initiator = NVMeInitiator(initiator_node)

                initiator_nqn = initiator.initiator_nqn()
                LOG.info(
                    f"configure_hosts: Adding host {initiator_nqn} to subsystem {nqn}"
                )
                gateway.host.add(**{"args": {**sub_args, "host": initiator_nqn}})
                # Only append if not already in the list (avoid duplicates)
                if initiator not in initiators:
                    initiators.append(initiator)

            validate_hosts(gateway, [initiator_nqn], nqn)
            LOG.info(
                f"configure_hosts: Successfully configured {len(hosts)} hosts for subsystem {nqn}"
            )
    return initiators


def validate_namespaces(gateway, expected_namespaces, nqn):
    """
    Validate that all the expected namespaces are correctly configured in the gateway.
    Args:
        gateway: NVMeGateway instance
        expected_namespaces: List of expected namespace names to validate
    """
    args = {"base_cmd_args": {"format": "json"}, "args": {"subsystem": nqn}}
    out, _ = gateway.namespace.list(**args)
    namespace_list = json.loads(out)["namespaces"] if out else []
    configured_ns_names = [ns["rbd_image_name"] for ns in namespace_list]

    for expected_ns in expected_namespaces:
        if expected_ns not in configured_ns_names:
            raise ValueError(
                f"Expected namespace {expected_ns} not found in configured namespaces"
            )


def configure_namespaces(gateway, config, opt_args={}, rbd_obj=None):
    """
    Configure namespaces for this specific gateway.
    This is called per gateway since each gateway needs its own namespaces.
    Args:
        gateway: NVMeGateway instance
        config: test config
        opt_args: Optional arguments to pass to namespace creation in key value form.
    """
    # Configure namespaces if specified
    subsystem_config = config.get("subsystems", [])
    for sub_cfg in subsystem_config:
        nqn = sub_cfg.get("nqn") or sub_cfg.get("subnqn")
        if not nqn:
            raise ValueError("Subsystem NQN not provided in subsystem_config")

        # Configure namespaces if specified
        sub_args = {"subsystem": nqn}
        if sub_cfg.get("bdevs"):
            bdev_configs = sub_cfg["bdevs"]
            if isinstance(bdev_configs, dict):
                bdev_configs = [bdev_configs]

            expected_namespaces = []
            for bdev_cfg in bdev_configs:
                name = generate_unique_id(length=4)

                namespace_args = {
                    **sub_args,
                    **{
                        "rbd-pool": config.get("rbd_pool", "rbd"),
                        **opt_args,
                    },
                }

                if bdev_cfg.get("pool"):
                    namespace_args.update({"rbd-pool": bdev_cfg["pool"]})

                data_pool = bdev_cfg.get("data_pool") or bdev_cfg.get("rbd-data-pool")
                if data_pool:
                    namespace_args.update({"rbd-data-pool": data_pool})

                rados_namespace = bdev_cfg.get(
                    "rados_namespace", sub_cfg.get("rados_namespace")
                )
                if rados_namespace:
                    namespace_args.update({"rados-namespace": rados_namespace})

                # BYOK LUKS encryption (9.2+) — all three keys are optional;
                # absent means plain namespace (zero impact on existing callers).
                if bdev_cfg.get("encryption-format"):
                    namespace_args["encryption-format"] = bdev_cfg["encryption-format"]
                if bdev_cfg.get("encryption-algorithm"):
                    namespace_args["encryption-algorithm"] = bdev_cfg[
                        "encryption-algorithm"
                    ]
                if bdev_cfg.get("key-id"):
                    namespace_args["key-id"] = bdev_cfg["key-id"]

                # consider adding option to create pool and image if it doesn't exist
                # and also ns_create_image is false
                if bdev_cfg.get("ns_create_image"):
                    # V1 podman CLI uses --size; V2 ceph-nvmeof CLI uses --rbd-image-size.
                    size_key = (
                        "size" if getattr(gateway, "v1", False) else "rbd-image-size"
                    )
                    namespace_args.update(
                        {
                            size_key: bdev_cfg.get("size", "1G"),
                            "rbd-create-image": bdev_cfg.get("ns_create_image", True),
                        }
                    )
                else:
                    with parallel() as p:
                        for num in range(bdev_cfg["count"]):
                            if rbd_obj:
                                pool = bdev_cfg.get(
                                    "pool", config.get("rbd_pool", "rbd")
                                )
                                image = f"{name}-image{num}"
                                size = bdev_cfg.get("size", "1G")
                                if data_pool:
                                    cmd = (
                                        f"rbd create {pool}/{image} --size {size} "
                                        f"--data-pool {data_pool}"
                                    )
                                    p.spawn(rbd_obj.exec_cmd, cmd=cmd)
                                else:
                                    p.spawn(
                                        rbd_obj.initial_rbd_config,
                                        pool=pool,
                                        image=image,
                                        size=size,
                                    )
                            else:
                                raise ValueError(
                                    "RBD object not provided for pre-creating RBD image"
                                )

                lb_groups = namespace_args.pop("lb_groups", None)
                ceph_cluster = namespace_args.pop("ceph_cluster", None)
                with parallel() as p:
                    for num in range(bdev_cfg["count"]):
                        ns_args = deepcopy(namespace_args)
                        rbd_image = f"{name}-image{num}"
                        ns_args["rbd-image"] = rbd_image
                        if lb_groups:
                            if isinstance(lb_groups, dict):
                                if bdev_cfg.get("lb_group"):
                                    lbgid = lb_groups[
                                        get_node_by_id(
                                            ceph_cluster,
                                            bdev_cfg["lb_group"],
                                        ).hostname
                                    ]
                                    ns_args["load-balancing-group"] = lbgid
                                    LOG.info(
                                        f"NS {rbd_image}: load-balancing-group={lbgid} "
                                        f"(lb_group={bdev_cfg['lb_group']})"
                                    )
                            elif (
                                lb_groups == "sequential"
                                or opt_args.get("lb_groups") == "sequential"
                            ):
                                # Sequential ANA groups are 1-based (GW ANA ids)
                                ns_args["load-balancing-group"] = num + 1
                                LOG.info(
                                    f"NS {rbd_image}: load-balancing-group={num + 1} "
                                    "(sequential)"
                                )
                        expected_namespaces.append(rbd_image)
                        p.spawn(gateway.namespace.add, **{"args": ns_args})
            validate_namespaces(gateway, expected_namespaces, nqn)


def _hostnames_match(actual, expected):
    """
    Compare listener hostnames allowing short vs FQDN forms.

    Baremetal cephci nodes often use ``hostname -s`` (e.g. tala010) while
    NVMeoF auto-listeners register the cluster host FQDN
    (e.g. tala010.ceph.tuc.ibm.com).
    """
    if actual == expected:
        return True
    if not actual or not expected:
        return False
    return str(actual).split(".")[0] == str(expected).split(".")[0]


def validate_listeners(gateway, expected_listeners, nqn):
    """
    Validate that all the expected listeners are correctly configured in the gateway.
    Args:
        gateway: NVMeGateway instance
        expected_listeners: List of expected listener configurations to validate
        nqn: The NQN of the subsystem being validated
    """
    args = {"base_cmd_args": {"format": "json"}, "args": {"subsystem": nqn}}
    out, _ = gateway.listener.list(**args)
    listener_list = json.loads(out)["listeners"] if out else []

    for expected_listener in expected_listeners:
        match_found = False
        for listener in listener_list:
            if (
                listener.get("traddr") == expected_listener.get("traddr")
                and str(listener.get("trsvcid"))
                == str(expected_listener.get("trsvcid"))
                and _hostnames_match(
                    listener.get("host_name"), expected_listener.get("host-name")
                )
            ):
                match_found = True
                break
        if not match_found:
            raise ValueError(
                f"Expected listener {expected_listener} not found in configured listeners"
            )


def configure_listeners(gateways, config: dict, listeners=None):
    """
    Configure listeners for this specific gateway.
    This is called per gateway since each gateway needs its own listeners.
    Args:
        gateway: NVMeGateway instance
        config: Test configuration.
    """
    # Configure listeners if specified
    subsystem_config = config.get("subsystems", [])

    for sub_cfg in subsystem_config:
        expected_listeners = []
        nqn = sub_cfg.get("nqn") or sub_cfg.get("subnqn")
        if not listeners:
            listeners = sub_cfg.get("listeners", [])
        if listeners:
            if not isinstance(listeners, list):
                listeners = [listeners]

            for listener in listeners:
                gateway = [
                    gateway for gateway in gateways if listener in gateway.node.hostname
                ][0]
                listener_config = {
                    "args": {
                        "subsystem": nqn,
                        "traddr": getattr(gateway.node, "ip_address", None),
                        "trsvcid": sub_cfg.get("listener_port", DEFAULT_LISTENER_PORT),
                        "host-name": getattr(
                            gateway.node, "hostname", str(gateway.node)
                        ),
                    }
                }
                try:
                    gateway.listener.add(**listener_config)
                except Exception as exc:
                    msg = str(exc).lower()
                    if "already" not in msg and "exist" not in msg:
                        raise
                    LOG.info("Listener already present: %s", exc)
                expected_listeners.append(listener_config["args"])
            validate_listeners(gateway, expected_listeners, nqn)

        else:
            for gateway in gateways:
                listener_config = {
                    "args": {
                        "subsystem": sub_cfg.get("nqn") or sub_cfg.get("subnqn"),
                        "traddr": getattr(gateway.node, "ip_address", None),
                        "trsvcid": sub_cfg.get("listener_port", DEFAULT_LISTENER_PORT),
                        "host-name": getattr(
                            gateway.node, "hostname", str(gateway.node)
                        ),
                    }
                }
                gateway.listener.add(**listener_config)
                validate_listeners(gateway, expected_listeners, nqn)


def _subsystems_request_lb_group(config):
    """True when any bdev requests an explicit lb_group (ANA group)."""
    for sub_cfg in config.get("subsystems", []) or []:
        bdevs = sub_cfg.get("bdevs") or []
        if isinstance(bdevs, dict):
            bdevs = [bdevs]
        for bdev in bdevs:
            if bdev.get("lb_group"):
                return True
    return False


def configure_gw_entities(nvme_service, rbd_obj=None, cluster=None):
    """
    Configure gateway entities for the NVMe service.
    This includes:
    - Configuring subsystems
    - Configuring hosts
    - Configuring namespaces
    - Configuring listeners
    Args:
        nvme_service: NvmeService instance
        exec_parallel: Whether to execute configuration in parallel
                       (default: False, sequential execution)
    """
    subsystem_config = nvme_service.config.get("subsystems", [])
    if subsystem_config:
        configure_subsystems(nvme_service, ceph_cluster=cluster)
        if LooseVersion(nvme_service.ceph_version) <= LooseVersion("20.2.1"):
            configure_listeners(nvme_service.gateways, nvme_service.config)
        configure_hosts(
            nvme_service.gateways[0], nvme_service.config, ceph_cluster=cluster
        )
        opt_args = {}
        if cluster and _subsystems_request_lb_group(nvme_service.config):
            # Import locally to avoid circular imports at module load
            from tests.nvmeof.workflows.nvme_utils import fetch_lb_groups

            listeners = list(nvme_service.config.get("gw_nodes") or [])
            for cfg in subsystem_config:
                listeners.extend(cfg.get("listeners") or [])
            listeners = list(dict.fromkeys(listeners))
            lb_groups = fetch_lb_groups(nvme_service.gateways, listeners)
            LOG.info(f"Applying namespace lb_groups from suite: {lb_groups}")
            opt_args = {"ceph_cluster": cluster, "lb_groups": lb_groups}
        configure_namespaces(
            nvme_service.gateways[0],
            nvme_service.config,
            opt_args=opt_args,
            rbd_obj=rbd_obj,
        )


def disconnect_initiators(nvme_service, node=None):
    """
    Disconnect all initiators from the NVMe service gateways.
    Args:
        nvme_service: NvmeService instance
    """
    # Collect connect→disconnect dmesg windows before nvme disconnect-all.
    # Uses the open-window registry (works even when callers use raw Initiator).
    if node:
        safe_collect_open_initiator_windows(nodes=[node])
        initiator = Initiator(node)
        initiator.disconnect_all()
        return
    nodes = []
    for initiator_cfg in nvme_service.config.get("initiators", []):
        nodes.append(get_node_by_id(nvme_service.ceph_cluster, initiator_cfg["node"]))
    if nodes:
        safe_collect_open_initiator_windows(nodes=nodes)
    for node in nodes:
        initiator = Initiator(node)
        initiator.disconnect_all()


def teardown(nvme_service, rbd_obj, cleanup_config=None):
    """
    Cleanup NVMeoF gateways, initiators, and pools for the given config.
    Handles both single and multiple gateway groups.
    Args:
        nvme_service: NvmeService instance
        rbd_obj: RBD object for pool cleanup
    """
    rc = 0
    # Disconnect initiators ("initiators" and legacy "disconnect_all" aliases).
    # Collects initiator connect-window logs first.
    cleanup = nvme_service.config.get("cleanup", [])
    if "initiators" in cleanup or "disconnect_all" in cleanup:
        disconnect_initiators(nvme_service)

    # Collect nvmeof service WARNING/ERROR journals before gateway/service cleanup.
    # Also drains any initiator windows when disconnect was skipped.
    safe_collect_nvmeof_service_journals(nvme_service=nvme_service)
    flush_nvmeof_log_comments(getattr(nvme_service, "config", None))

    # Delete the multiple subsystems across multiple gateways.
    # Wrapped in try/except so that a "No such subsystem" error (e.g. when the
    # test failed before the subsystem was ever created) does not abort teardown
    # and leave the gateway service running — which would block the next test
    # from deploying its own gateway on the same nodes.
    cleanup = (nvme_service.config or {}).get("cleanup") or []
    if "subsystems" in cleanup:
        config_sub_node = nvme_service.config.get("subsystems") or []
        if not isinstance(config_sub_node, list):
            config_sub_node = [config_sub_node]
        gateways = getattr(nvme_service, "gateways", None) or []
        if not gateways:
            LOG.warning(
                "Skipping subsystem teardown: NVMeService has no gateways "
                "(deploy likely failed before gateway init)"
            )
        for sub_cfg in config_sub_node:
            if not gateways:
                break
            gateway = gateways[0]
            try:
                out, err = gateway.subsystem.delete(
                    **{"args": {"subsystem": sub_cfg["nqn"], "force": True}}
                )
                if "success" not in out.lower():
                    LOG.warning(
                        f"Failed to delete subsystem {sub_cfg['nqn']}: {out} with error {err}"
                    )
                    rc = 1
            except Exception as exc:
                LOG.warning(
                    "Subsystem %s delete raised %s — skipping (subsystem may not exist yet)",
                    sub_cfg["nqn"],
                    exc,
                )

    # Delete gateways — always attempted even if subsystem cleanup above failed.
    if "gateway" in nvme_service.config.get("cleanup", []):
        gw_rc = nvme_service.delete_nvme_service()
        if gw_rc != 0:
            LOG.warning("Failed to delete NVMe gateways")
            rc = gw_rc

    # Delete the pool
    if "pool" in cleanup:
        subsystem_config = nvme_service.config.get("subsystems", [])
        pools_to_delete = set()
        for sub_cfg in subsystem_config:
            if sub_cfg.get("bdevs"):
                bdev_configs = sub_cfg["bdevs"]
                if isinstance(bdev_configs, dict):
                    bdev_configs = [bdev_configs]
                for bdev_cfg in bdev_configs:
                    if bdev_cfg.get("pool"):
                        pools_to_delete.add(bdev_cfg["pool"])
                    else:
                        pools_to_delete.add(nvme_service.rbd_pool)
        pools_to_delete.add(nvme_service.rbd_pool)
        if DEFAULT_NVME_METADATA_POOL == nvme_service.nvme_metadata_pool:
            pools_to_delete.add(nvme_service.nvme_metadata_pool)
        rbd_obj.clean_up(pools=list(pools_to_delete))
    return rc


def fetch_namespaces(gateway, failed_ana_grp_ids=[], get_list=False):
    """Fetch all namespaces for failed gateways.

    Args:
        gateway: Operational gateway
        failed_ana_grp_ids: Failed or to-be failed gateway ids
    Returns:
        list of namespaces
    """
    args = {"base_cmd_args": {"format": "json"}}
    subsystems, _ = gateway.subsystem.list(**args)
    subsystems = json.loads(subsystems)

    namespaces = []
    all_ns = []
    for subsystem in subsystems["subsystems"]:
        sub_name = subsystem["nqn"]
        cmd_args = {"args": {"subsystem": subsystem["nqn"]}}
        nspaces, _ = gateway.namespace.list(**{**args, **cmd_args})
        nspaces = json.loads(nspaces)["namespaces"]
        all_ns.extend(nspaces)

        if failed_ana_grp_ids:
            for ns in nspaces:
                if ns["load_balancing_group"] in failed_ana_grp_ids:
                    # <subsystem>|<nsid>|<pool_name>|<image> or <subsystem>|<nsid>|<pool_name>|<rados_namespace>/<image>
                    # Handle both {pool}/{image} and {pool}/{rados_namespace}/{image} formats
                    image_path = ns["rbd_image_name"]
                    if ns.get("rados_namespace_name"):
                        image_path = f"{ns['rados_namespace_name']}/{image_path}"
                    ns_info = f"nsid-{ns['nsid']}|{ns['rbd_pool_name']}|{image_path}"
                    if get_list:
                        namespaces.append({"list": ns, "info": f"{sub_name}|{ns_info}"})
                    else:
                        namespaces.append(f"{sub_name}|{ns_info}")
    if not failed_ana_grp_ids:
        LOG.info(f"All namespaces : {log_json_dump(all_ns)}")
        return all_ns

    LOG.info(
        f"Namespaces found for ANA-grp-id [{failed_ana_grp_ids}]: {log_json_dump(namespaces)}"
    )
    return namespaces
