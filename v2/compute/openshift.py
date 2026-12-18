"""OCP Virtualization (KubeVirt) provider implementation for CephVMNode."""

import base64
import ipaddress
import os
import re
import tempfile
from copy import deepcopy
from typing import Any, Dict, List, Optional

from kubernetes import client, config as kube_config

from v2.utils import WaitUntil
from v2.log import Log

from .exceptions import NodeDeleteFailure, NodeError

LOG = Log(__name__)

KUBEVIRT_GROUP = "kubevirt.io"
KUBEVIRT_VERSION = "v1"
CDI_GROUP = "cdi.kubevirt.io"
CDI_VERSION = "v1beta1"
KUBEVIRT_CLUSTER_INSTANCETYPE_KIND = "VirtualMachineClusterInstancetype"
INSTANCETYPE_GROUP = "instancetype.kubevirt.io"
INSTANCETYPE_VERSION = "v1beta1"
DEFAULT_OCPVIRT_PROFILE = "o1.large"
DEFAULT_OCPVIRT_ROOT_DISK_SIZE = "80Gi"
OCPVIRT_RESOURCE_CPU_BUMP = 1
OCPVIRT_RESOURCE_MEMORY_BUMP_GI = 2
DEFAULT_OCPVIRT_SECURE_BOOT = True

VM_POLL_INTERVAL = 10
# CSI attach (Trident/NFS) after CDI clone can exceed 20 minutes.
VM_POLL_TIMEOUT = 3600
IP_POLL_TIMEOUT = 600


def _sanitize_k8s_name(name: str) -> str:
    """Return a DNS-1123 compatible resource name (lowercase, hyphens)."""
    sanitized = name.lower().replace("_", "-").replace(".", "-")
    sanitized = re.sub(r"[^a-z0-9-]", "-", sanitized)
    sanitized = re.sub(r"-+", "-", sanitized).strip("-")
    return sanitized[:63].rstrip("-") or "ceph-vm"


def _disk_size_str(size_gib: Any, default: str = "40Gi") -> str:
    """Return a Kubernetes quantity string for disk size in GiB."""
    if size_gib is None or size_gib == "":
        return default
    if isinstance(size_gib, str) and size_gib.endswith(("Gi", "G", "Mi", "M", "Ti")):
        return size_gib
    try:
        return f"{int(size_gib)}Gi"
    except (TypeError, ValueError):
        return default


def _memory_gib(memory: str) -> int:
    """Parse a normalized ocpvirt_memory quantity to integer GiB."""
    match = re.fullmatch(r"(\d+)(Ti|Gi|Mi|T|G|M)", str(memory))
    if not match:
        raise NodeError(
            f"Invalid ocpvirt_memory {memory!r}; expected a Kubernetes quantity "
            "(e.g. 16Gi)"
        )
    amount = int(match.group(1))
    unit = match.group(2)
    if unit in ("Ti", "T"):
        return amount * 1024
    if unit in ("Mi", "M"):
        if amount % 1024:
            raise NodeError(
                f"Invalid ocpvirt_memory {memory!r}; Mi/M values must be a "
                "multiple of 1024 when converting to GiB"
            )
        return amount // 1024
    return amount


def _ocpvirt_domain_resources(cpu: int, memory: str) -> Dict[str, Any]:
    """
    Build domain.resources for custom CPU/memory VMs.

    Requests/limits use guest CPU/memory plus ``OCPVIRT_RESOURCE_CPU_BUMP`` /
    ``OCPVIRT_RESOURCE_MEMORY_BUMP_GI`` for KubeVirt launcher overhead.
    """
    cpu_req = int(cpu) + OCPVIRT_RESOURCE_CPU_BUMP
    mem_req = f"{_memory_gib(memory) + OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi"
    return {
        "requests": {"cpu": cpu_req, "memory": mem_req},
        "limits": {"cpu": cpu_req, "memory": mem_req},
    }


def _cpu_to_millicores(value) -> int:
    """Convert a Kubernetes CPU quantity to millicores."""
    text = str(value).strip()
    if text.endswith("m"):
        return int(text[:-1])
    return int(float(text) * 1000)


def _limitrange_item_max(item) -> Dict[str, str]:
    """Return cpu/memory max entries from a LimitRange item (object or dict)."""
    raw = getattr(item, "max", None)
    if raw is None and isinstance(item, dict):
        raw = item.get("max")
    if not raw:
        return {}
    if isinstance(raw, dict):
        data = raw
    else:
        data = dict(raw)
    out: Dict[str, str] = {}
    if data.get("cpu") is not None:
        out["cpu"] = str(data["cpu"])
    if data.get("memory") is not None:
        out["memory"] = str(data["memory"])
    return out


def get_namespace_resource_max(core_api, namespace: str) -> Dict[str, str]:
    """
    Return the tightest Container/Pod cpu and memory max from LimitRanges.

    Empty dict when the namespace has no usable max (validation is skipped).
    """
    try:
        response = core_api.list_namespaced_limit_range(namespace)
    except Exception as exc:
        raise NodeError(
            f"Failed to list LimitRanges in namespace {namespace!r}"
        ) from exc

    items = getattr(response, "items", None) or []
    container_max: Dict[str, str] = {}
    pod_max: Dict[str, str] = {}
    for lr in items:
        spec = getattr(lr, "spec", None) or {}
        limits = getattr(spec, "limits", None)
        if limits is None and isinstance(spec, dict):
            limits = spec.get("limits")
        for lim in limits or []:
            lim_type = getattr(lim, "type", None)
            if lim_type is None and isinstance(lim, dict):
                lim_type = lim.get("type")
            mx = _limitrange_item_max(lim)
            if not mx:
                continue
            if lim_type == "Container":
                container_max.update(mx)
            elif lim_type == "Pod":
                pod_max.update(mx)

    # Use the lower of Container and Pod max when both are present.
    result: Dict[str, str] = {}
    for key in ("cpu", "memory"):
        candidates = [v for v in (container_max.get(key), pod_max.get(key)) if v]
        if not candidates:
            continue
        if len(candidates) == 1:
            result[key] = candidates[0]
            continue
        if key == "cpu":
            result[key] = min(candidates, key=_cpu_to_millicores)
        else:
            result[key] = min(candidates, key=_memory_gib)
    return result


def validate_ocpvirt_resources_against_limitrange(
    core_api, namespace: str, cpu: int, memory: str
) -> None:
    """
    Fail early if guest cpu/memory plus bump exceed namespace LimitRange max.

    Raises:
        NodeError: when bumped requests/limits would exceed LimitRange max.
    """
    caps = get_namespace_resource_max(core_api, namespace)
    if not caps:
        LOG.warning(
            "No LimitRange max found in namespace %s; skipping custom resource check",
            namespace,
        )
        return

    requests = _ocpvirt_domain_resources(int(cpu), memory)["requests"]
    errors = []
    if "cpu" in caps and _cpu_to_millicores(requests["cpu"]) > _cpu_to_millicores(
        caps["cpu"]
    ):
        errors.append(
            f"cpu {cpu} (+{OCPVIRT_RESOURCE_CPU_BUMP} bump -> {requests['cpu']}) "
            f"exceeds LimitRange max {caps['cpu']}"
        )
    if "memory" in caps and _memory_gib(requests["memory"]) > _memory_gib(
        caps["memory"]
    ):
        errors.append(
            f"memory {memory} (+{OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi bump -> "
            f"{requests['memory']}) exceeds LimitRange max {caps['memory']}"
        )
    if errors:
        raise NodeError(
            "ocpvirt custom resources exceed namespace LimitRange max in "
            f"{namespace}: " + "; ".join(errors) + ". Lower ocpvirt_cpu/"
            "ocpvirt_memory or raise the LimitRange max"
        )


def _image_source(image_name: str) -> Dict[str, Any]:
    """
    Build a CDI DataVolume source from an inventory image-name.

    - datasource://<namespace>/<name> → sourceRef DataSource
    - http(s)://... → HTTP source
    - docker://... or registry path → registry source
    """
    if not image_name:
        raise NodeError("image-name is required for OCP Virt provisioning")

    image = image_name.strip()
    if image.startswith("datasource://"):
        rest = image[len("datasource://") :].strip("/")
        if not rest or "/" not in rest:
            raise NodeError(
                "datasource image-name must be datasource://<namespace>/<name>"
            )
        ns, name = rest.split("/", 1)
        if not ns or not name:
            raise NodeError(
                "datasource image-name must be datasource://<namespace>/<name>"
            )
        return {
            "_sourceRef": {
                "kind": "DataSource",
                "name": name,
                "namespace": ns,
            }
        }
    if image.startswith(("http://", "https://")):
        return {"http": {"url": image}}
    if image.startswith("docker://"):
        return {"registry": {"url": image}}
    # Bare image reference (e.g. quay.io/containerdisks/rhel:9)
    return {"registry": {"url": f"docker://{image}"}}


def get_k8s_clients(ocp_cred: dict):
    """
    Return (CustomObjectsApi, CoreV1Api) clients for the cluster.

    Authentication is either a kubeconfig file or a bearer token:

    - ``kubeconfig``: path to a kubeconfig file (with an optional ``context``
      name). The file carries the server, credentials, and CA, so
      ``token``/``server``/CA keys are ignored. TLS verification follows the
      kubeconfig's own settings.
    - ``token`` + ``server``: bearer token auth. TLS verification is always
      enabled; set ``certificate_authority_data`` (base64 CA) or
      ``ssl_ca_cert`` (path) when the API uses a custom CA.

    ``insecure_skip_tls_verify`` (optional) disables TLS verification for
    either auth path, overriding the defaults above.

    Raises:
        NodeError: if required credentials are missing or invalid.
    """
    if not ocp_cred:
        raise NodeError("ocpvirt-credentials are required for --cloud ocpvirt")

    kubeconfig = ocp_cred.get("kubeconfig")
    try:
        configuration = client.Configuration()
        if kubeconfig:
            kube_config.load_kube_config(
                config_file=os.path.expanduser(kubeconfig),
                context=ocp_cred.get("context"),
                client_configuration=configuration,
            )
        else:
            server = ocp_cred.get("server")
            token = ocp_cred.get("token")
            configuration.host = server.rstrip("/")
            configuration.api_key["authorization"] = token
            configuration.api_key_prefix["authorization"] = "Bearer"
            configuration.verify_ssl = True
            if ocp_cred.get("ssl_ca_cert"):
                configuration.ssl_ca_cert = os.path.expanduser(
                    ocp_cred["ssl_ca_cert"]
                )
            elif ocp_cred.get("certificate_authority_data"):
                ca_pem = base64.b64decode(ocp_cred["certificate_authority_data"])
                ca_file = tempfile.NamedTemporaryFile(
                    prefix="ocpvirt-ca-", suffix=".crt", delete=False
                )
                ca_file.write(ca_pem)
                ca_file.flush()
                ca_file.close()
                configuration.ssl_ca_cert = ca_file.name
        if ocp_cred.get("insecure_skip_tls_verify"):
            configuration.verify_ssl = False
        api_client = client.ApiClient(configuration)
        return (
            client.CustomObjectsApi(api_client),
            client.CoreV1Api(api_client),
        )
    except Exception as exc:
        raise NodeError(
            "Failed to authenticate to the OpenShift/Kubernetes API using "
            "kubeconfig or token+server from the provided credentials."
        ) from exc


def build_datavolume_spec(
    name: str,
    storage_class: str,
    size: str,
    source: Optional[Dict[str, Any]] = None,
    access_modes: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Build a DataVolume template/spec body (used in dataVolumeTemplates)."""
    spec: Dict[str, Any] = {
        "storage": {
            "accessModes": access_modes or ["ReadWriteOnce"],
            "resources": {"requests": {"storage": size}},
            "storageClassName": storage_class,
        }
    }
    if source:
        if "_sourceRef" in source:
            spec["sourceRef"] = source["_sourceRef"]
        else:
            spec["source"] = source
    else:
        spec["source"] = {"blank": {}}
    return {
        "metadata": {"name": name},
        "spec": spec,
    }


def _cloudinit_secret_name(vm_name: str) -> str:
    """Secret name for VM cloud-init userdata (must stay DNS-1123 / <=63 chars)."""
    return f"{vm_name}-cloudinit"[:63].rstrip("-")


def build_virtualmachine_cr(
    node_name: str,
    namespace: str,
    image_name: str,
    storage_class: str,
    network: str,
    root_disk_size: str,
    instancetype_name: str = "",
    cloud_data: str = "",
    access_modes: Optional[List[str]] = None,
    cloudinit_secret_name: Optional[str] = None,
    precreated_volume_names: Optional[List[str]] = None,
    cpu: Optional[int] = None,
    memory: Optional[str] = None,
    secure_boot: bool = DEFAULT_OCPVIRT_SECURE_BOOT,
    additional_networks: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    Build a simple KubeVirt VirtualMachine CR with embedded DataVolume templates.

    Compute sizing comes from either ``instancetype_name``
    (``VirtualMachineClusterInstancetype``) or explicit ``cpu`` + ``memory``
    (inline ``domain.cpu`` / ``domain.memory`` / ``domain.resources``). These
    modes are mutually exclusive. Non-root volumes must be pre-created;
    ``precreated_volume_names`` is required (use an empty list when the VM has
    no extra disks).

    Prefer ``cloudinit_secret_name`` (cloudInitNoCloud.secretRef). Inline
    ``userData`` is capped at 2048 bytes by the KubeVirt admission webhook.

    ``secure_boot`` maps to ``domain.firmware.bootloader.efi.secureBoot``
    (default True). Disable for unsigned/scratch kernels (e.g. kernel-update).

    ``network`` selects the primary network: ``default``/empty uses the pod
    network (masquerade); any other value is a Multus ``networkName``.
    ``additional_networks`` attaches further Multus networks as extra bridge
    interfaces (multi-NIC).
    """
    has_custom = cpu is not None or memory is not None
    if instancetype_name and has_custom:
        raise NodeError(
            "instancetype_name is mutually exclusive with cpu/memory; "
            "use ocpvirt_profile or ocpvirt_cpu+ocpvirt_memory, not both"
        )
    if not instancetype_name and not has_custom:
        raise NodeError(
            "Either instancetype_name or both cpu and memory are required; "
            "set --custom-config ocpvirt_profile=<name> or "
            "ocpvirt_cpu=<cores> and ocpvirt_memory=<quantity>"
        )
    if has_custom and (cpu is None or memory is None):
        raise NodeError(
            "Both cpu and memory are required for custom OCP Virt sizing; "
            "set --custom-config ocpvirt_cpu=<cores> and ocpvirt_memory=<quantity>"
        )
    precreated_volume_names = validate_precreated_volume_names(precreated_volume_names)

    vm_name = _sanitize_k8s_name(node_name)
    root_dv = f"{vm_name}-root"
    root_size = _disk_size_str(root_disk_size)
    modes = access_modes or ["ReadWriteOnce"]

    disks = [
        {"name": "rootdisk", "disk": {"bus": "virtio"}},
        {"name": "cloudinitdisk", "disk": {"bus": "virtio"}},
    ]
    if cloudinit_secret_name:
        # JSON field is secretRef (not userDataSecretRef) on this KubeVirt API.
        cloudinit_vol: Dict[str, Any] = {
            "name": "cloudinitdisk",
            "cloudInitNoCloud": {
                "secretRef": {"name": cloudinit_secret_name},
            },
        }
    else:
        cloudinit_vol = {
            "name": "cloudinitdisk",
            "cloudInitNoCloud": {"userData": cloud_data or "#cloud-config\n"},
        }
    volumes: List[Dict[str, Any]] = [
        {"name": "rootdisk", "dataVolume": {"name": root_dv}},
        cloudinit_vol,
    ]
    data_volume_templates = [
        build_datavolume_spec(
            name=root_dv,
            storage_class=storage_class,
            size=root_size,
            source=_image_source(image_name),
            access_modes=modes,
        )
    ]

    for idx, vol_name in enumerate(precreated_volume_names):
        disk_name = f"disk-{idx}"
        disks.append({"name": disk_name, "disk": {"bus": "virtio"}})
        volumes.append({"name": disk_name, "dataVolume": {"name": vol_name}})

    if not network or network == "default":
        interfaces = [{"name": "default", "masquerade": {}}]
        networks = [{"name": "default", "pod": {}}]
    else:
        interfaces = [{"name": "default", "bridge": {}}]
        networks = [{"name": "default", "multus": {"networkName": network}}]

    for idx, extra_network in enumerate(additional_networks or [], start=1):
        interfaces.append({"name": f"net{idx}", "bridge": {}})
        networks.append({"name": f"net{idx}", "multus": {"networkName": extra_network}})

    domain: Dict[str, Any] = {
        "devices": {
            "disks": disks,
            "interfaces": interfaces,
            "rng": {},
        },
        "features": {"smm": {"enabled": True}},
        "firmware": {
            "bootloader": {"efi": {"secureBoot": bool(secure_boot)}},
        },
    }
    if has_custom:
        domain["cpu"] = {"cores": int(cpu)}
        domain["memory"] = {"guest": memory}
        domain["resources"] = _ocpvirt_domain_resources(int(cpu), memory)

    vm_spec: Dict[str, Any] = {
        "running": True,
        "dataVolumeTemplates": data_volume_templates,
        "template": {
            "metadata": {
                "labels": {
                    "kubevirt.io/domain": vm_name,
                    "app": "cephci",
                }
            },
            "spec": {
                "domain": domain,
                "networks": networks,
                "volumes": volumes,
            },
        },
    }
    if instancetype_name:
        vm_spec["instancetype"] = {
            "kind": KUBEVIRT_CLUSTER_INSTANCETYPE_KIND,
            "name": instancetype_name,
        }

    return {
        "apiVersion": f"{KUBEVIRT_GROUP}/{KUBEVIRT_VERSION}",
        "kind": "VirtualMachine",
        "metadata": {
            "name": vm_name,
            "namespace": namespace,
            "labels": {
                "app": "cephci",
                "cephci/node-name": vm_name,
            },
        },
        "spec": vm_spec,
    }


def _quota_remaining_pvcs(status: dict) -> Optional[int]:
    """Return remaining PVC slots from a quota status, or None if not limited."""
    hard = (status or {}).get("hard") or {}
    used = (status or {}).get("used") or {}
    if "persistentvolumeclaims" not in hard:
        return None
    try:
        hard_n = int(hard["persistentvolumeclaims"])
        used_n = int(used.get("persistentvolumeclaims") or 0)
    except (TypeError, ValueError):
        return None
    return hard_n - used_n


def ensure_namespace_quota(
    namespace: str, pvc_needed: int, ocp_cred: Optional[dict] = None
) -> None:
    """
    Fail fast when namespace ResourceQuota / AppliedClusterResourceQuota cannot
    satisfy the estimated PVC requirement.

    Raises:
        NodeError: if remaining PVC quota is below pvc_needed.
    """
    if pvc_needed <= 0:
        return

    custom_api, core_api = get_k8s_clients(ocp_cred)
    remaining_values: List[tuple] = []

    try:
        for rq in core_api.list_namespaced_resource_quota(namespace).items:
            status = rq.status.to_dict() if rq.status else {}
            rem = _quota_remaining_pvcs(status)
            if rem is not None:
                remaining_values.append((f"ResourceQuota/{rq.metadata.name}", rem))
    except Exception as exc:
        LOG.warning(f"Unable to list ResourceQuota in {namespace}: {exc}")

    # OpenShift AppliedClusterResourceQuota (tenant PVC caps)
    try:
        resp = custom_api.list_namespaced_custom_object(
            group="quota.openshift.io",
            version="v1",
            namespace=namespace,
            plural="appliedclusterresourcequotas",
        )
        for item in resp.get("items") or []:
            name = (item.get("metadata") or {}).get("name", "unknown")
            total = (item.get("status") or {}).get("total") or {}
            rem = _quota_remaining_pvcs(total)
            if rem is not None:
                remaining_values.append((f"AppliedClusterResourceQuota/{name}", rem))
    except Exception as exc:
        LOG.debug(f"AppliedClusterResourceQuota not available or failed: {exc}")

    if not remaining_values:
        LOG.info(f"No PVC ResourceQuota found in {namespace}; skipping quota pre-check")
        return

    # Binding constraint is the tightest remaining allowance
    quota_name, remaining = min(remaining_values, key=lambda x: x[1])
    LOG.info(
        f"PVC quota check: need {pvc_needed}, remaining {remaining} ({quota_name})"
    )
    if remaining < pvc_needed:
        raise NodeError(
            f"Insufficient PVC quota in namespace {namespace}: "
            f"need {pvc_needed} PVCs (including CDI import headroom), "
            f"but only {remaining} remaining under {quota_name}. "
            f"Reduce node/volume count in --global-conf or free PVCs, then retry."
        )


def validate_precreated_volume_names(
    precreated_volume_names: Optional[List[str]],
) -> List[str]:
    """
    Validate pre-created non-root DataVolume names for VM attach.

    Args:
        precreated_volume_names: List of existing DataVolume names. Required;
            pass an empty list when the VM has no extra volumes.

    Returns:
        Normalized list copy.

    Raises:
        NodeError: if ``precreated_volume_names`` is missing or not a list.
    """
    if precreated_volume_names is None:
        raise NodeError(
            "precreated_volume_names is required for OCP Virt VM create "
            "(pass [] when no extra volumes are needed)"
        )
    if not isinstance(precreated_volume_names, list):
        raise NodeError("precreated_volume_names must be a list")
    return list(precreated_volume_names)


def _validate_datasource_url(url: str, label: str) -> None:
    url_text = str(url).strip()
    if not url_text.startswith("datasource://"):
        raise NodeError(f"{label} must start with datasource://")
    rest = url_text[len("datasource://") :].strip("/")
    if not rest or "/" not in rest:
        raise NodeError(f"{label} must be a full datasource://<namespace>/<name> URL")


def resolve_ocpvirt_image_name(image_name: str, ocp_cred: dict) -> str:
    """
    Resolve inventory image-name to a full datasource URL when needed.

    Short names like ``datasource://rhel9`` are expanded using the ``datasources``
    map in ``conf/ocpvirt/<name>.yaml``. Inventory may also use the full URL
    directly: ``datasource://<namespace>/<name>``.
    """
    image = str(image_name).strip()
    if not image.startswith("datasource://"):
        return image

    rest = image[len("datasource://") :].strip("/")
    if "/" in rest:
        _validate_datasource_url(image, "image-name")
        return image

    datasources = ocp_cred.get("datasources") or {}
    if not isinstance(datasources, dict):
        raise NodeError("datasources must be a mapping in conf/ocpvirt/<name>.yaml")

    full_url = datasources.get(rest)
    if not full_url:
        raise NodeError(
            f"inventory image-name {image_name!r} requires a full "
            f"datasource://<namespace>/<name> URL or datasources.{rest} in "
            "conf/ocpvirt/<name>.yaml"
        )

    full_url = str(full_url).strip()
    _validate_datasource_url(full_url, f"datasources.{rest}")
    return full_url


def list_cluster_instancetypes(custom_api) -> List[str]:
    """Return sorted names of VirtualMachineClusterInstancetypes on the cluster."""
    resp = custom_api.list_cluster_custom_object(
        group=INSTANCETYPE_GROUP,
        version=INSTANCETYPE_VERSION,
        plural="virtualmachineclusterinstancetypes",
    )
    items = resp.get("items") or []
    return sorted(
        name for item in items if (name := (item.get("metadata") or {}).get("name"))
    )


def resolve_ocpvirt_instancetype(custom_api, profile_name: str) -> str:
    """
    Validate ``ocpvirt_profile`` against cluster VirtualMachineClusterInstancetypes.

    Raises:
        NodeError: if the profile name does not exist on the cluster.
    """
    try:
        available = list_cluster_instancetypes(custom_api)
    except Exception as exc:
        raise NodeError(
            "Failed to list VirtualMachineClusterInstancetypes on cluster"
        ) from exc
    if profile_name not in available:
        raise NodeError(
            f"Unknown ocpvirt_profile {profile_name!r}; "
            f"available instance types: {', '.join(available) or '(none)'}"
        )
    return profile_name


def non_root_datavolume_names(node_name: str, no_of_volumes: int) -> List[str]:
    """Return blank DataVolume names for a VM's non-root disks."""
    vm_name = _sanitize_k8s_name(node_name)
    count = int(no_of_volumes or 0)
    return [f"{vm_name}-vol-{idx}" for idx in range(count)]


def _get_datavolume(custom_api, namespace: str, name: str) -> Optional[dict]:
    try:
        return custom_api.get_namespaced_custom_object(
            group=CDI_GROUP,
            version=CDI_VERSION,
            namespace=namespace,
            plural="datavolumes",
            name=name,
        )
    except Exception as exc:
        if getattr(exc, "status", None) == 404:
            return None
        raise


def wait_for_datavolume_succeeded(
    custom_api,
    namespace: str,
    name: str,
    timeout: int = VM_POLL_TIMEOUT,
) -> None:
    """Wait until a DataVolume reaches phase Succeeded."""
    for w in WaitUntil(timeout=timeout, interval=VM_POLL_INTERVAL):
        dv = _get_datavolume(custom_api, namespace, name)
        if not dv:
            if w._attempt == 1 or w._attempt % 6 == 0:
                LOG.info(f"Waiting for DataVolume {name}: not found yet")
            continue
        phase = (dv.get("status") or {}).get("phase", "")
        if phase == "Succeeded":
            LOG.info(f"DataVolume {name} is ready")
            return
        if phase in ("Failed", "Error"):
            raise NodeError(f"DataVolume {name} failed with phase {phase}")
        if w._attempt == 1 or w._attempt % 6 == 0:
            LOG.info(f"Waiting for DataVolume {name}: phase={phase or 'unknown'}")
    if w.expired:
        raise NodeError(f"DataVolume {name} not ready within {timeout}s")


def create_blank_datavolume(
    ocp_cred: dict,
    vol_name: str,
    size_of_disks: Any,
    storage_class: Optional[str] = None,
    access_modes: Optional[List[str]] = None,
) -> None:
    """Create a standalone blank DataVolume and wait until it is bound."""
    custom_api, _ = get_k8s_clients(ocp_cred)
    namespace = ocp_cred["namespace"]
    storage_class = storage_class or ocp_cred.get("storage_class")
    modes = access_modes or ocp_cred.get("access_modes") or ["ReadWriteOnce"]
    if isinstance(modes, str):
        modes = [modes]
    if not storage_class:
        raise NodeError("storage_class is required in ocpvirt-credentials")

    dv_body = {
        "apiVersion": f"{CDI_GROUP}/{CDI_VERSION}",
        "kind": "DataVolume",
        "metadata": {
            "name": vol_name,
            "namespace": namespace,
            "labels": {
                "app": "cephci",
                "cephci/precreated-volume": "true",
            },
        },
        "spec": build_datavolume_spec(
            name=vol_name,
            storage_class=storage_class,
            size=_disk_size_str(size_of_disks, default="15Gi"),
            source=None,
            access_modes=modes,
        )["spec"],
    }
    LOG.info(f"Creating blank DataVolume {vol_name} in namespace {namespace}")
    try:
        custom_api.create_namespaced_custom_object(
            group=CDI_GROUP,
            version=CDI_VERSION,
            namespace=namespace,
            plural="datavolumes",
            body=dv_body,
        )
    except Exception as exc:
        if getattr(exc, "status", None) != 409:
            raise NodeError(f"Failed to create DataVolume {vol_name}: {exc}") from exc
        LOG.warning(f"DataVolume {vol_name} already exists; waiting for readiness")
    wait_for_datavolume_succeeded(custom_api, namespace, vol_name)


def delete_datavolume(ocp_cred: dict, vol_name: str) -> None:
    """Best-effort delete of a standalone DataVolume."""
    custom_api, _ = get_k8s_clients(ocp_cred)
    namespace = ocp_cred["namespace"]
    try:
        custom_api.delete_namespaced_custom_object(
            group=CDI_GROUP,
            version=CDI_VERSION,
            namespace=namespace,
            plural="datavolumes",
            name=vol_name,
            body={},
        )
        LOG.info(f"Deleted DataVolume {vol_name}")
    except Exception as exc:
        if getattr(exc, "status", None) != 404:
            LOG.warning(f"delete DataVolume {vol_name} failed: {exc}")


def cleanup_precreated_datavolumes(ocp_cred: dict, volume_names: List[str]) -> None:
    """Delete pre-created non-root DataVolumes (best effort)."""
    for vol_name in volume_names or []:
        delete_datavolume(ocp_cred, vol_name)


def datavolume_names_from_vm(vm: dict) -> List[str]:
    """
    Return all DataVolume names referenced by a VirtualMachine spec.

    Includes root and non-root disks from ``dataVolumeTemplates`` and
    ``template.spec.volumes`` (pre-created volumes are only listed in volumes).
    """
    if not vm:
        return []
    names: List[str] = []
    seen = set()
    for template in vm.get("spec", {}).get("dataVolumeTemplates") or []:
        name = (template.get("metadata") or {}).get("name")
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    template_spec = (vm.get("spec", {}).get("template") or {}).get("spec") or {}
    for volume in template_spec.get("volumes") or []:
        name = (volume.get("dataVolume") or {}).get("name")
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return names


def cleanup_datavolumes_matching_pattern(ocp_cred: dict, pattern: str) -> None:
    """Delete standalone DataVolumes whose name contains ``pattern`` (best effort)."""
    if not pattern:
        return
    custom_api, _ = get_k8s_clients(ocp_cred)
    namespace = ocp_cred["namespace"]
    pat = pattern.lower()
    try:
        resp = custom_api.list_namespaced_custom_object(
            group=CDI_GROUP,
            version=CDI_VERSION,
            namespace=namespace,
            plural="datavolumes",
        )
    except Exception as exc:
        LOG.warning(f"Failed to list DataVolumes in {namespace}: {exc}")
        return
    for item in resp.get("items") or []:
        name = (item.get("metadata") or {}).get("name") or ""
        if pat in name.lower():
            delete_datavolume(ocp_cred, name)


class CephVMNodeOCP:
    """Represent the VM node required for cephci on OCP Virtualization."""

    def __init__(
        self,
        ocp_cred: dict,
        node: Optional[dict] = None,
        node_name: Optional[str] = None,
    ) -> None:
        """
        Initialize the instance.

        Args:
            ocp_cred: ocpvirt-credentials dict (namespace, storage_class, ...).
            node: Optional existing VirtualMachine object (for cleanup).
            node_name: Optional VM name to look up in the namespace.
        """
        self._ocp_cred = ocp_cred
        self.namespace = ocp_cred["namespace"]
        self._subnet: str = ""
        self._roles: list = list()
        self._volumes: list = list()
        self._precreated_volumes: list = list()
        self.node: Optional[dict] = None
        self.osd_scenario = None
        self.location = None
        self.id = None

        self.custom_api, self.core_api = get_k8s_clients(ocp_cred)

        if node:
            self.node = node
        elif node_name:
            self.node = self._get_vm(_sanitize_k8s_name(node_name))

    def __getstate__(self) -> dict:
        """Exclude non-picklable API clients."""
        state = self.__dict__.copy()
        state.pop("custom_api", None)
        state.pop("core_api", None)
        return state

    def __setstate__(self, state: dict) -> None:
        """Restore state and recreate API clients."""
        self.__dict__.update(state)
        self.custom_api, self.core_api = get_k8s_clients(self._ocp_cred)

    @property
    def ip_address(self) -> str:
        """Return the primary IP address of the VMI."""
        cached = getattr(self, "_cached_ip", None)
        if cached:
            return cached
        ip = self._get_vmi_ip() or ""
        if ip:
            self._cached_ip = ip
        return ip

    @property
    def hostname(self) -> str:
        """Return the VM name (used as hostname until SSH connect refreshes it)."""
        if not self.node:
            return ""
        return self.node.get("metadata", {}).get("name", "")

    @property
    def volumes(self) -> List:
        """Return list of extra (non-root) data volume names attached to the VM."""
        if self._volumes:
            return self._volumes
        if not self.node:
            return []
        templates = self.node.get("spec", {}).get("dataVolumeTemplates") or []
        root_name = f"{self.hostname}-root"
        self._volumes = [
            t.get("metadata", {}).get("name")
            for t in templates
            if t.get("metadata", {}).get("name")
            and t.get("metadata", {}).get("name") != root_name
        ]
        return self._volumes

    @property
    def subnet(self) -> str:
        """Return subnet CIDR if known; empty for pod network."""
        if self._subnet:
            return self._subnet
        ip = self.ip_address
        if ip:
            self._subnet = self._derive_subnet(ip)
        return self._subnet

    def _derive_subnet(self, ip: str) -> str:
        """Derive IPv4 CIDR for the guest address.

        Prefer an explicit ``subnet`` / ``network_cidr`` from ocpvirt-credentials.
        Otherwise assume /24, which matches Multus L2 bridge pools and what
        cephadm auto-detects for public_network.
        """
        for key in ("subnet", "network_cidr"):
            cidr = self._ocp_cred.get(key)
            if cidr:
                return str(cidr)
        if ":" in ip:
            return ""
        try:
            return str(ipaddress.ip_network(f"{ip}/24", strict=False))
        except ValueError:
            return ""

    @property
    def shortname(self) -> str:
        """Return the short form of the hostname."""
        return self.hostname.split(".")[0] if self.hostname else ""

    @property
    def no_of_volumes(self) -> int:
        """Return the number of extra volumes attached to the VM."""
        return len(self.volumes)

    @property
    def role(self) -> List:
        """Return the Ceph roles of the instance."""
        return self._roles

    @role.setter
    def role(self, roles: list) -> None:
        """Set the roles for the VM."""
        self._roles = deepcopy(roles)

    @property
    def node_type(self) -> str:
        """Return the provider type."""
        return "ocpvirt"

    def create(
        self,
        node_name: str,
        image_name: str,
        cloud_data: str = "",
        size_of_disks: int = 0,
        no_of_volumes: int = 0,
        storage_class: Optional[str] = None,
        network: Optional[str] = None,
        precreated_volume_names: Optional[List[str]] = None,
        instancetype: str = "",
        cpu: Optional[int] = None,
        memory: Optional[str] = None,
        secure_boot: bool = DEFAULT_OCPVIRT_SECURE_BOOT,
        additional_networks: Optional[List[str]] = None,
        root_disk_size: Optional[str] = None,
    ) -> None:
        """
        Create a VirtualMachine (and DataVolumes) on OCP Virtualization.

        Args:
            node_name: Desired VM name (sanitized for K8s).
            image_name: Container-disk / HTTP image URL from inventory.
            cloud_data: cloud-init userdata from inventory.
            size_of_disks: Size in GiB for each additional blank disk.
            no_of_volumes: Number of additional blank DataVolumes.
            storage_class / network:
                Optional overrides; defaults come from ocpvirt-credentials.
            precreated_volume_names:
                Required list of existing blank DataVolume names to attach.
                Pass an empty list when the VM has no extra volumes.
            instancetype:
                ``VirtualMachineClusterInstancetype`` name from
                ``--custom-config ocpvirt_profile=<name>``. Mutually exclusive
                with ``cpu`` / ``memory``.
            cpu:
                vCPU cores for inline ``domain.cpu`` (requires ``memory``).
            memory:
                Memory quantity for inline ``domain.memory.guest``
                (e.g. ``16Gi``; requires ``cpu``).
            secure_boot:
                EFI Secure Boot from ``--custom-config ocpvirt_secure_boot``.
                Default True; set false for unsigned/scratch kernels.
            additional_networks:
                Extra Multus networks (``<namespace>/<name>``) attached as
                bridge interfaces beyond the primary ``network``.
            root_disk_size:
                Root disk size override (e.g. ``100Gi``); defaults to
                ``root_disk_size`` in ocpvirt-credentials or the driver
                default.
        """
        if not instancetype and (cpu is None or memory is None):
            raise NodeError(
                "OCP Virt VM create requires either instancetype "
                "(--custom-config ocpvirt_profile=<name>) or both cpu and memory "
                "(--custom-config ocpvirt_cpu=<cores> "
                "--custom-config ocpvirt_memory=<quantity>)"
            )
        if instancetype and (cpu is not None or memory is not None):
            raise NodeError(
                "instancetype is mutually exclusive with cpu/memory for OCP Virt VM create"
            )
        precreated = validate_precreated_volume_names(precreated_volume_names)
        self._precreated_volumes = precreated

        cred = self._ocp_cred
        storage_class = storage_class or cred.get("storage_class")
        network = network if network is not None else cred.get("network", "default")
        root_disk_size = (
            root_disk_size or cred.get("root_disk_size") or DEFAULT_OCPVIRT_ROOT_DISK_SIZE
        )
        access_modes = cred.get("access_modes") or ["ReadWriteOnce"]
        if isinstance(access_modes, str):
            access_modes = [access_modes]

        if not storage_class:
            raise NodeError("storage_class is required in conf/ocpvirt/<name>.yaml")

        vm_name = _sanitize_k8s_name(node_name)
        secret_name = _cloudinit_secret_name(vm_name)
        self._ensure_cloudinit_secret(secret_name, cloud_data)

        resolved_image_name = resolve_ocpvirt_image_name(image_name, cred)
        vm_body = build_virtualmachine_cr(
            node_name=node_name,
            namespace=self.namespace,
            image_name=resolved_image_name,
            storage_class=storage_class,
            network=network,
            root_disk_size=root_disk_size,
            access_modes=access_modes,
            cloudinit_secret_name=secret_name,
            precreated_volume_names=precreated,
            instancetype_name=instancetype or "",
            cpu=cpu,
            memory=memory,
            secure_boot=secure_boot,
            additional_networks=additional_networks,
        )
        LOG.info(f"Creating VirtualMachine {vm_name} in namespace {self.namespace}")

        try:
            try:
                self.custom_api.create_namespaced_custom_object(
                    group=KUBEVIRT_GROUP,
                    version=KUBEVIRT_VERSION,
                    namespace=self.namespace,
                    plural="virtualmachines",
                    body=vm_body,
                )
            except Exception as exc:
                if getattr(exc, "status", None) != 409:
                    raise
                # Retry/racer: VM is already in the API. Keep the Secret and wait.
                LOG.warning(
                    f"VirtualMachine {vm_name} already exists; "
                    "waiting for it to become ready"
                )
            # Bind node early so delete() on retry actually removes the VM.
            self.node = self._get_vm(vm_name)
            self._wait_until_vm_ready(vm_name)
            self._wait_until_ip_known(vm_name)
            self.node = self._get_vm(vm_name)
            if not self.node:
                raise NodeError(
                    f"Failed to fetch VirtualMachine {vm_name} after create"
                )
            ip = self.ip_address
            if ip:
                self._cached_ip = ip
                self._subnet = self._derive_subnet(ip)
            if precreated:
                self._volumes = list(precreated)
            LOG.info(
                f"Created VirtualMachine {vm_name} with IP {ip}"
                + (f" subnet {self._subnet}" if self._subnet else "")
            )
        except NodeError:
            # virt-launcher mounts the cloud-init Secret; drop it only if the VM
            # is gone. delete() removes the Secret after the VM is deleted.
            if not self._get_vm(vm_name):
                self._delete_cloudinit_secret(secret_name)
            else:
                self.node = self.node or self._get_vm(vm_name)
                LOG.warning(
                    f"Leaving VirtualMachine {vm_name} and cloud-init Secret "
                    f"{secret_name} in place after create wait failure"
                )
            raise
        except Exception as exc:
            LOG.error(exc, exc_info=True)
            if not self._get_vm(vm_name):
                self._delete_cloudinit_secret(secret_name)
            else:
                self.node = self.node or self._get_vm(vm_name)
            raise NodeError(f"Failed to create VM {vm_name}: {exc}") from exc

    def _ensure_cloudinit_secret(self, secret_name: str, cloud_data: str) -> None:
        """Create/replace Secret holding cloud-init userdata (avoids 2048-byte inline cap)."""
        body = client.V1Secret(
            api_version="v1",
            kind="Secret",
            metadata=client.V1ObjectMeta(
                name=secret_name,
                namespace=self.namespace,
                labels={"app": "cephci", "cephci/cloudinit": "true"},
            ),
            type="Opaque",
            string_data={"userdata": cloud_data or "#cloud-config\n"},
        )
        try:
            self.core_api.create_namespaced_secret(self.namespace, body)
            LOG.info(f"Created cloud-init Secret {secret_name}")
        except Exception as exc:
            if getattr(exc, "status", None) == 409:
                self.core_api.replace_namespaced_secret(
                    secret_name, self.namespace, body
                )
                LOG.info(f"Replaced cloud-init Secret {secret_name}")
            else:
                raise NodeError(
                    f"Failed to create cloud-init Secret {secret_name}: {exc}"
                ) from exc

    def _delete_cloudinit_secret(self, secret_name: str) -> None:
        """Best-effort delete of the VM cloud-init Secret."""
        try:
            self.core_api.delete_namespaced_secret(secret_name, self.namespace)
            LOG.info(f"Deleted cloud-init Secret {secret_name}")
        except Exception as exc:
            if getattr(exc, "status", None) != 404:
                LOG.warning(f"delete cloud-init Secret {secret_name} failed: {exc}")

    def delete(self) -> None:
        """Delete the VirtualMachine (DataVolumes owned via templates are cleaned up)."""
        if not self.node:
            return

        vm_name = self.node.get("metadata", {}).get("name")
        if not vm_name:
            self.node = None
            return

        datavolume_names = list(
            dict.fromkeys(
                (self._precreated_volumes or []) + datavolume_names_from_vm(self.node)
            )
        )

        LOG.info(f"Deleting VirtualMachine {vm_name} in {self.namespace}")
        try:
            self.custom_api.delete_namespaced_custom_object(
                group=KUBEVIRT_GROUP,
                version=KUBEVIRT_VERSION,
                namespace=self.namespace,
                plural="virtualmachines",
                name=vm_name,
                body={},
            )
        except Exception as exc:
            # 404 is fine (already gone)
            status = getattr(exc, "status", None)
            if status == 404:
                LOG.info(f"VirtualMachine {vm_name} already deleted")
            else:
                LOG.warning(f"delete VirtualMachine failed: {exc}")
                raise NodeDeleteFailure(f"Failed to delete {vm_name}: {exc}") from exc

        self._wait_until_vm_deleted(vm_name)
        cleanup_precreated_datavolumes(self._ocp_cred, datavolume_names)
        self._precreated_volumes = []
        # Prefer secret name referenced by the VM; fall back to naming convention.
        secret_name = _cloudinit_secret_name(vm_name)
        try:
            for vol in (
                self.node.get("spec", {})
                .get("template", {})
                .get("spec", {})
                .get("volumes")
                or []
            ):
                ref = (vol.get("cloudInitNoCloud") or {}).get("secretRef") or {}
                if ref.get("name"):
                    secret_name = ref["name"]
                    break
        except Exception:
            pass
        self._delete_cloudinit_secret(secret_name)
        self.node = None
        LOG.info(f"Successfully removed {vm_name}")

    def shutdown(self, wait: bool = False) -> None:
        """Stop the VirtualMachine by setting spec.running=False."""
        if not self.node:
            return
        vm_name = self.hostname
        LOG.info(f"Shutting down VirtualMachine {vm_name}")
        self._patch_running(vm_name, False)
        if wait:
            self._wait_until_vmi_phase(vm_name, "Succeeded", allow_missing=True)

    def power_on(self) -> None:
        """Start the VirtualMachine by setting spec.running=True."""
        if not self.node:
            return
        vm_name = self.hostname
        LOG.info(f"Powering on VirtualMachine {vm_name}")
        self._patch_running(vm_name, True)
        self._wait_until_vm_ready(vm_name)
        self.node = self._get_vm(vm_name)

    def get_private_ip(self) -> str:
        """Return the private IP address of the VM (alias for ip_address)."""
        return self.ip_address

    # --- private helpers ---

    def _patch_running(self, vm_name: str, running: bool) -> None:
        body = {"spec": {"running": running}}
        self.custom_api.patch_namespaced_custom_object(
            group=KUBEVIRT_GROUP,
            version=KUBEVIRT_VERSION,
            namespace=self.namespace,
            plural="virtualmachines",
            name=vm_name,
            body=body,
        )

    def _get_vm(self, vm_name: str) -> Optional[dict]:
        try:
            return self.custom_api.get_namespaced_custom_object(
                group=KUBEVIRT_GROUP,
                version=KUBEVIRT_VERSION,
                namespace=self.namespace,
                plural="virtualmachines",
                name=vm_name,
            )
        except Exception as exc:
            status = getattr(exc, "status", None)
            if status == 404:
                return None
            LOG.warning(f"get VirtualMachine {vm_name} failed: {exc}")
            return None

    def _get_vmi(self, vm_name: str) -> Optional[dict]:
        try:
            return self.custom_api.get_namespaced_custom_object(
                group=KUBEVIRT_GROUP,
                version=KUBEVIRT_VERSION,
                namespace=self.namespace,
                plural="virtualmachineinstances",
                name=vm_name,
            )
        except Exception as exc:
            status = getattr(exc, "status", None)
            if status == 404:
                return None
            LOG.warning(f"get VMI {vm_name} failed: {exc}")
            return None

    def _get_vmi_ip(self) -> Optional[str]:
        if not self.node:
            return None
        vm_name = self.node.get("metadata", {}).get("name")
        if not vm_name:
            return None
        vmi = self._get_vmi(vm_name)
        if not vmi:
            return None
        interfaces = (vmi.get("status") or {}).get("interfaces") or []
        ipv4s: List[str] = []
        ipv6s: List[str] = []
        for iface in interfaces:
            candidates = []
            if iface.get("ipAddress"):
                candidates.append(iface["ipAddress"])
            candidates.extend(iface.get("ipAddresses") or [])
            for ip in candidates:
                if not ip:
                    continue
                if ":" in ip:
                    ipv6s.append(ip)
                else:
                    ipv4s.append(ip)
        # Prefer IPv4: jump hosts / TenantEgress paths are often IPv4-only.
        if ipv4s:
            return ipv4s[0]
        if ipv6s:
            return ipv6s[0]
        return None

    def _wait_until_vm_ready(
        self, vm_name: str, timeout: int = VM_POLL_TIMEOUT
    ) -> None:
        """Wait until VM printableStatus/Ready condition is True."""
        for w in WaitUntil(timeout=timeout, interval=VM_POLL_INTERVAL):
            vm = self._get_vm(vm_name)
            if not vm:
                if w._attempt == 1 or w._attempt % 6 == 0:
                    LOG.info(f"Waiting for VirtualMachine {vm_name}: not found yet")
                continue
            status = vm.get("status") or {}
            printable = status.get("printableStatus", "")
            ready = False
            for cond in status.get("conditions") or []:
                if cond.get("type") == "Ready" and cond.get("status") == "True":
                    ready = True
                    break
            if ready or printable == "Running":
                LOG.info(f"VirtualMachine {vm_name} is ready ({printable})")
                return
            if printable in ("ErrImagePull", "ImagePullBackOff"):
                raise NodeError(f"VirtualMachine {vm_name} failed: {printable}")
            if printable == "ErrorUnschedulable" and w.expired:
                raise NodeError(f"VirtualMachine {vm_name} failed: {printable}")
            if w._attempt == 1 or w._attempt % 6 == 0:
                LOG.info(
                    f"Waiting for VirtualMachine {vm_name}: status={printable or 'unknown'}"
                )
        if w.expired:
            raise NodeError(f"VirtualMachine {vm_name} not ready within {timeout}s")

    def _wait_until_ip_known(
        self, vm_name: str, timeout: int = IP_POLL_TIMEOUT
    ) -> None:
        """Poll VMI until an IPv4 address is assigned (fall back to any IP late)."""
        for w in WaitUntil(timeout=timeout, interval=VM_POLL_INTERVAL):
            # Refresh node so ip_address can read VMI
            self.node = self._get_vm(vm_name) or self.node
            ip = self._get_vmi_ip()
            if ip and ":" not in ip:
                LOG.info(f"VirtualMachine {vm_name} has IP {ip}")
                return
            # Keep waiting while only IPv6 is visible — DHCP IPv4 often arrives later.
            if ip:
                LOG.debug(f"VirtualMachine {vm_name} has IPv6 {ip}; waiting for IPv4")
        if w.expired:
            # Last chance: accept whatever IP is present
            self.node = self._get_vm(vm_name) or self.node
            ip = self._get_vmi_ip()
            if ip:
                LOG.warning(
                    f"VirtualMachine {vm_name} timed out waiting for IPv4; using {ip}"
                )
                return
            raise NodeError(f"VirtualMachine {vm_name} has no IP within {timeout}s")

    def _wait_until_vm_deleted(
        self, vm_name: str, timeout: int = VM_POLL_TIMEOUT
    ) -> None:
        for w in WaitUntil(timeout=timeout, interval=VM_POLL_INTERVAL):
            if self._get_vm(vm_name) is None:
                return
        if w.expired:
            raise NodeDeleteFailure(
                f"VirtualMachine {vm_name} still present after delete"
            )

    def _wait_until_vmi_phase(
        self,
        vm_name: str,
        phase: str,
        timeout: int = VM_POLL_TIMEOUT,
        allow_missing: bool = False,
    ) -> None:
        for w in WaitUntil(timeout=timeout, interval=VM_POLL_INTERVAL):
            vmi = self._get_vmi(vm_name)
            if vmi is None:
                if allow_missing:
                    return
                continue
            current = (vmi.get("status") or {}).get("phase")
            if current == phase:
                return
        if w.expired:
            raise NodeError(
                f"VMI {vm_name} did not reach phase {phase} within {timeout}s"
            )


from v2.compute import VMRecord, VMSpec
from v2.exceptions import ConfigError


class OpenShiftDriver:
    """ComputeDriver implementation for OpenShift Virtualization."""

    provider = "openshift-rh"

    def __init__(self, secrets: dict, profile: dict) -> None:
        try:
            prov = secrets["compute"]["providers"]["openshift-rh"]
        except (KeyError, TypeError) as exc:
            raise ConfigError(
                f"secrets file is missing openshift-rh credentials: {exc}"
            ) from exc

        # Auth from the secrets file: a kubeconfig path (with optional
        # context) replaces token+server; CA keys apply to token auth only
        cred = {"token": prov.get("token"), "server": prov.get("server")}
        for src, dst in (
            ("kubeconfig", "kubeconfig"),
            ("context", "context"),
            ("ssl-ca-cert", "ssl_ca_cert"),
            ("certificate-authority-data", "certificate_authority_data"),
        ):
            if prov.get(src) is not None:
                cred[dst] = prov[src]

        if not cred.get("kubeconfig"):
            missing = [k for k in ("token", "server") if not cred.get(k)]
            if missing:
                raise ConfigError(
                    "secrets: openshift-rh requires kubeconfig or token+server "
                    f"(missing: {', '.join(missing)})"
                )

        # Lab topology from the provider profile — not credentials, so it
        # does not belong in the secrets file
        cred["namespace"] = profile.get("namespace")
        cred["storage_class"] = profile.get("storage-class")
        for src, dst in (
            ("access-modes", "access_modes"),
            ("network-cidr", "network_cidr"),
            ("root-disk-size", "root_disk_size"),
            ("insecure-skip-tls-verify", "insecure_skip_tls_verify"),
        ):
            if profile.get(src) is not None:
                cred[dst] = profile[src]

        missing = [
            key
            for key, value in (
                ("namespace", cred["namespace"]),
                ("storage-class", cred["storage_class"]),
            )
            if not value
        ]
        if missing:
            raise ConfigError(
                f"profile is missing required openshift-rh keys: "
                f"{', '.join(missing)}"
            )

        self.cred = cred

    def create_vm(self, spec: VMSpec) -> VMRecord:
        """Create a single VM per the spec and return its record."""
        if not spec.flavor.name and not (spec.flavor.cpu and spec.flavor.ram):
            raise ConfigError(
                f"{spec.name}: openshift-rh requires an instancetype name or "
                f"both cpu and ram"
            )
        if spec.storage.data_count and not spec.storage.data_size:
            raise ConfigError(f"{spec.name}: data volume size is required")

        vol_names: list = []
        if spec.storage.data_count:
            vol_names = non_root_datavolume_names(spec.name, spec.storage.data_count)
            for vol_name in vol_names:
                create_blank_datavolume(self.cred, vol_name, spec.storage.data_size)

        vm = CephVMNodeOCP(ocp_cred=self.cred)
        try:
            vm.create(
                node_name=spec.name,
                image_name=spec.image,
                cloud_data=spec.userdata,
                network=spec.networks[0] if spec.networks else "default",
                additional_networks=spec.networks[1:] or None,
                root_disk_size=spec.storage.boot_size,
                precreated_volume_names=vol_names,
                instancetype=spec.flavor.name or "",
                cpu=spec.flavor.cpu,
                memory=spec.flavor.ram,
            )
        except Exception:
            if vol_names:
                cleanup_precreated_datavolumes(self.cred, vol_names)
            raise
        vm.role = list(spec.roles)
        return self._to_record(spec, vm)

    def delete_vm(self, record: VMRecord) -> None:
        """Delete a VM recorded in the inventory."""
        vm = CephVMNodeOCP(ocp_cred=self.cred, node_name=record.name)
        vm.delete()

    def delete_by_pattern(self, run_id: str) -> None:
        """Fallback cleanup: delete VMs whose name starts with run_id."""
        custom_api, _ = get_k8s_clients(self.cred)
        namespace = self.cred["namespace"]
        resp = custom_api.list_namespaced_custom_object(
            group=KUBEVIRT_GROUP,
            version=KUBEVIRT_VERSION,
            namespace=namespace,
            plural="virtualmachines",
        )
        matched = [
            vm
            for vm in resp.get("items") or []
            if (vm.get("metadata", {}).get("name") or "").startswith(run_id)
        ]
        LOG.info(
            f"Pattern cleanup: {len(matched)} VMs matching '{run_id}-*' "
            f"in namespace {namespace}"
        )
        for vm_dict in matched:
            vm = CephVMNodeOCP(ocp_cred=self.cred, node=vm_dict)
            vm.delete()
        # Sweep leftover standalone DataVolumes and PVCs
        cleanup_datavolumes_matching_pattern(self.cred, run_id)

    def _to_record(self, spec: VMSpec, vm: CephVMNodeOCP) -> VMRecord:
        metadata = (vm.node or {}).get("metadata", {})
        volumes = [
            {"id": None, "name": name, "size": None, "type": "data"}
            for name in (vm.volumes or [])
        ]
        return VMRecord(
            name=metadata.get("name") or spec.name,
            id=metadata.get("uid") or "",
            group=spec.node_group,
            cluster=spec.cluster,
            roles=list(spec.roles),
            zone=spec.zone,
            hostname=vm.hostname,
            ip=vm.ip_address,
            public_ip=None,
            image=spec.image,
            networks=list(spec.networks),
            volumes=volumes,
        )
