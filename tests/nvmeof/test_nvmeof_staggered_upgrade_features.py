"""Cross-feature staggered NVMe-oF upgrade for IBMCEPH-15679.

Enables the comprehensive NVMe-oF feature matrix, upgrades daemon types one
at a time while FIO is running, then checks each feature again.
"""

import json
import time
from concurrent.futures import ThreadPoolExecutor

from ceph.ceph import Ceph
from ceph.ceph_admin.orch import Orch
from tests.nvmeof.test_ceph_nvmeof_comprehensive_upgrade import (
    UPGRADE_FIO_OUTPUT_DIR,
    _deploy_and_configure,
    _disconnect_initiator_nodes,
    _fetch_ns_data_for_subsystem,
    _finalize_upgrade_io,
    _perform_ha_operations,
    _prepare_initiator_clients,
    _prepare_upgrade,
    _run_pre_upgrade_features,
    _run_qos_validation,
    _start_continuous_io,
    _stop_background_io,
    _validate_fio_processes,
    _validate_post_upgrade_masking,
    _wait_for_upgrade_fio_ready,
)
from tests.nvmeof.test_ceph_nvmeof_ns_resize import (
    resize_rbd_image,
    verfiy_auto_resize,
    verfiy_namespace_size,
)
from tests.nvmeof.workflows.gateway_entities import (
    _hostnames_match,
    fetch_namespaces,
    teardown,
)
from tests.nvmeof.workflows.staggered_upgrade import (
    StaggeredNvmeofUpgradeError,
    assert_cluster_not_health_err,
    assert_nvmeof_upgrade_rejected,
    set_staggered_osd_flags,
    unset_staggered_osd_flags,
    upgrade_deployed_ceph_image_types,
    upgrade_nvmeof_daemons,
)
from tests.rbd.rbd_utils import initial_rbd_config
from utility.log import Log

LOG = Log(__name__)
NAMESPACE_SIZE_TIMEOUT = 120
NAMESPACE_SIZE_INTERVAL = 10


def run(ceph_cluster: Ceph, **kwargs) -> int:
    """Enable NVMe-oF features, stagger the upgrade, and recheck the features.

    Returns:
        0 on success, 1 on failure.
    """
    LOG.info("Starting cross-feature NVMe-oF staggered upgrade")
    config = kwargs["config"]
    ibm_build = config["manifest"].product == "ibm"
    rbd_obj = initial_rbd_config(**kwargs)["rbd_reppool"]
    orch = Orch(cluster=ceph_cluster, **config)

    overrides = kwargs.get("test_data", {}).get("custom_config_dict") or {}
    config["overrides"] = overrides
    if overrides.get("nvmeof_image"):
        config["nvmeof_image"] = overrides["nvmeof_image"]

    nvme_service = None
    executor = ThreadPoolExecutor()
    io_tasks = []
    initiator_objs = []
    fio_output_dir = UPGRADE_FIO_OUTPUT_DIR
    upgrade_io_finalized = False
    osd_flags_set = False

    try:
        if not config.get("install"):
            raise ValueError("install: true is required for the staggered upgrade")

        nvme_service = _deploy_and_configure(ceph_cluster, config, rbd_obj, kwargs)
        _run_pre_upgrade_features(ceph_cluster, config, nvme_service, rbd_obj, orch)
        lb_before = _load_balancing_snapshot(nvme_service.gateways[0])
        clients = _prepare_initiator_clients(ceph_cluster, config, nvme_service)
        _prepare_upgrade(ceph_cluster, config, orch, kwargs, ibm_build)

        set_staggered_osd_flags(ceph_cluster)
        osd_flags_set = True
        assert_nvmeof_upgrade_rejected(orch, config)

        io_tasks, initiator_objs, fio_output_dir = _start_continuous_io(
            config, clients, executor
        )
        upgrade_io_cfg = config.get("upgrade_io", {})
        _wait_for_upgrade_fio_ready(
            clients,
            io_tasks,
            timeout=upgrade_io_cfg.get("fio_ready_timeout", 300),
        )
        upgrade_deployed_ceph_image_types(orch, config)
        upgrade_nvmeof_daemons(orch, config)
        _validate_fio_processes(clients, min_processes_per_device=True)
        _finalize_upgrade_io(
            initiator_objs,
            executor,
            io_tasks,
            fio_output_dir,
            require_stats=upgrade_io_cfg.get("require_fio_stats", False),
        )
        upgrade_io_finalized = True
        io_tasks = []
        initiator_objs = []

        unset_staggered_osd_flags(ceph_cluster)
        osd_flags_set = False

        LOG.info("Re-initialize gateways after the nvmeof upgrade")
        nvme_service.init_gateways()
        nvme_service.wait_for_gateways_ready()

        _validate_post_upgrade_masking(ceph_cluster, config, nvme_service)
        _run_qos_validation(ceph_cluster, config, nvme_service)
        _recheck_namespace_resize(config, nvme_service, rbd_obj)
        _assert_listeners(nvme_service, config)
        _assert_load_balancing(nvme_service.gateways[0], lb_before)
        _disconnect_initiator_nodes(ceph_cluster, config)
        _prepare_initiator_clients(ceph_cluster, config, nvme_service)
        _assert_nvmeof_service_features(orch, nvme_service)
        _perform_ha_operations(ceph_cluster, config, nvme_service)
        assert_cluster_not_health_err(ceph_cluster)
        LOG.info("Cross-feature NVMe-oF staggered upgrade completed")
        return 0
    except Exception as err:
        LOG.error(
            "Cross-feature NVMe-oF staggered upgrade failed: %s",
            err,
            exc_info=True,
        )
        return 1
    finally:
        if osd_flags_set:
            try:
                unset_staggered_osd_flags(ceph_cluster)
            except StaggeredNvmeofUpgradeError:
                LOG.exception("Failed to unset OSD flags after staggered upgrade")
        if not upgrade_io_finalized:
            _stop_background_io(io_tasks, initiator_objs, executor)
        service_to_clean = nvme_service or config.get("nvme_service")
        if config.get("cleanup") and service_to_clean is not None:
            LOG.info("Running NVMe-oF teardown (cleanup=%s)", config.get("cleanup"))
            try:
                teardown(service_to_clean, rbd_obj)
            except Exception as teardown_err:
                LOG.error("Teardown failed: %s", teardown_err, exc_info=True)


def _load_balancing_snapshot(gateway):
    """Map namespace uuid to its load-balancing group."""
    snapshot = {}
    for namespace in fetch_namespaces(gateway):
        uuid = namespace.get("uuid")
        if not uuid:
            raise StaggeredNvmeofUpgradeError(
                f"Namespace list entry has no uuid: {namespace}"
            )
        snapshot[uuid] = namespace.get("load_balancing_group")
    if not snapshot:
        raise StaggeredNvmeofUpgradeError("No namespaces found to snapshot")
    LOG.info("Load-balancing snapshot: %s", snapshot)
    return snapshot


def _assert_load_balancing(gateway, before):
    """Require every namespace to keep the load-balancing group it had."""
    after = _load_balancing_snapshot(gateway)
    if after != before:
        raise StaggeredNvmeofUpgradeError(
            "Load-balancing groups changed across the staggered upgrade. "
            f"before={before} after={after}"
        )


def _assert_listeners(nvme_service, config):
    """Require every subsystem to still listen on each gateway node."""
    gateway = nvme_service.gateways[0]
    for subsystem in config.get("subsystems", []):
        nqn = subsystem.get("nqn") or subsystem.get("subnqn")
        out, _ = gateway.listener.list(
            **{
                "base_cmd_args": {"format": "json"},
                "args": {"subsystem": nqn},
            }
        )
        listeners = json.loads(out).get("listeners", []) if out else []
        for node in nvme_service.gw_nodes:
            if not any(
                _listener_matches_node(listener, node) for listener in listeners
            ):
                raise StaggeredNvmeofUpgradeError(
                    f"Subsystem {nqn} has no listener on {node.hostname} "
                    f"after upgrade: {listeners}"
                )
        LOG.info("Listeners for %s still cover all gateway nodes", nqn)


def _listener_matches_node(listener, node):
    hostname = listener.get("host_name")
    if _hostnames_match(hostname, node.hostname):
        return True
    shortname = getattr(node, "shortname", None)
    if shortname and _hostnames_match(hostname, shortname):
        return True
    return listener.get("traddr") == getattr(node, "ip_address", None)


def _recheck_namespace_resize(config, nvme_service, rbd_obj):
    """Require the pre-upgrade size, then grow the namespaces once more."""
    state = config.get("namespace_resize_state")
    if not state:
        raise StaggeredNvmeofUpgradeError(
            "namespace_resize_state was not recorded before the upgrade"
        )
    gateway = nvme_service.gateways[0]
    ns_data = _fetch_ns_data_for_subsystem(gateway, state["subsystem_nqn"])
    verfiy_namespace_size(ns_data, gateway, state["size"])
    disable_flag = "False" if state.get("auto_resize", True) else "True"
    verfiy_auto_resize(ns_data, gateway, disable_flag)
    LOG.info("Growing resized namespaces from %s to 6G", state["size"])
    resize_rbd_image(ns_data, rbd_obj, config["rbd_pool"], "6G")
    _wait_for_namespace_size(ns_data, gateway, "6G")


def _wait_for_namespace_size(ns_data, gateway, size, timeout=NAMESPACE_SIZE_TIMEOUT):
    """Poll until auto-resize reports ``size`` on every namespace."""
    deadline = time.time() + timeout
    last_error = None
    while time.time() < deadline:
        try:
            verfiy_namespace_size(ns_data, gateway, size)
            return
        except Exception as err:
            last_error = err
            time.sleep(NAMESPACE_SIZE_INTERVAL)
    raise StaggeredNvmeofUpgradeError(
        f"Namespaces did not reach {size} within {timeout}s: {last_error}"
    )


def _assert_nvmeof_service_features(orch, nvme_service):
    """Require the running service to keep mTLS auth and gateway encryption."""
    service_name = nvme_service.service_name
    if not service_name:
        raise StaggeredNvmeofUpgradeError("NVMe-oF service name was not discovered")
    out, err = orch.shell(
        args=["ceph", "orch", "ls", "--service_name", service_name, "--format", "json"]
    )
    if _service_text_has_features(out) or _json_has_features(out):
        LOG.info("NVMe-oF service %s still has mTLS auth and encryption", service_name)
        return
    exported, export_err = orch.shell(
        args=["ceph", "orch", "ls", "--service_name", service_name, "--export"]
    )
    if _service_text_has_features(exported):
        LOG.info(
            "NVMe-oF service %s export still has mTLS auth and encryption",
            service_name,
        )
        return
    raise StaggeredNvmeofUpgradeError(
        f"NVMe-oF service {service_name} is missing enable_auth or "
        f"enable_encryption after upgrade.\n{out}\n{err}\n{exported}\n{export_err}"
    )


def _json_has_features(out):
    try:
        parsed = json.loads(out) if isinstance(out, str) else out
    except (TypeError, json.JSONDecodeError):
        return False
    return _is_true(_find_values(parsed, "enable_auth")) and _is_true(
        _find_values(parsed, "enable_encryption")
    )


def _service_text_has_features(text):
    return _yaml_flag_enabled(text, "enable_auth") and _yaml_flag_enabled(
        text, "enable_encryption"
    )


def _yaml_flag_enabled(text, key):
    for line in str(text or "").splitlines():
        stripped = line.strip().lower()
        if not stripped.startswith(f"{key}:"):
            continue
        value = stripped.split(":", 1)[1].strip().strip("\"'")
        return value in {"true", "yes"}
    return False


def _find_values(obj, key):
    found = []
    if isinstance(obj, dict):
        for item_key, item_value in obj.items():
            if item_key == key:
                found.append(item_value)
            found.extend(_find_values(item_value, key))
    elif isinstance(obj, list):
        for item in obj:
            found.extend(_find_values(item, key))
    return found


def _is_true(values):
    for value in values:
        if value is True:
            return True
        if str(value).strip().lower() in {"true", "yes"}:
            return True
    return False
