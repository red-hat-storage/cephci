"""OCP Virtualization (KubeVirt) provider implementation for CephVMNode."""

import base64
import ipaddress
import os
import re
import tempfile
from copy import deepcopy
from pathlib import Path
from time import sleep
from typing import Any, Dict, List, Optional

import yaml
from kubernetes import client
from kubernetes.utils.quantity import parse_quantity

from ceph.parallel import parallel
from ceph.waiter import WaitUntil
from utility.log import Log

from .exceptions import NodeDeleteFailure, NodeError

LOG = Log(__name__)
REPO_ROOT = Path(__file__).resolve().parent.parent

KUBEVIRT_GROUP = "kubevirt.io"
KUBEVIRT_VERSION = "v1"
CDI_GROUP = "cdi.kubevirt.io"
CDI_VERSION = "v1beta1"
KUBEVIRT_CLUSTER_INSTANCETYPE_KIND = "VirtualMachineClusterInstancetype"
INSTANCETYPE_GROUP = "instancetype.kubevirt.io"
INSTANCETYPE_VERSION = "v1beta1"
DEFAULT_OCPVIRT_PROFILE = "u1.2xmedium"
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


def _limitrange_quantity_map(item, field: str) -> Dict[str, str]:
    """Return cpu/memory entries from a LimitRange item field (object or dict)."""
    raw = getattr(item, field, None)
    if raw is None and isinstance(item, dict):
        raw = item.get(field)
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


def _limitrange_item_max(item) -> Dict[str, str]:
    """Return cpu/memory max entries from a LimitRange item (object or dict)."""
    return _limitrange_quantity_map(item, "max")


def _iter_limitrange_items(core_api, namespace: str):
    """Yield LimitRange limit entries for ``namespace``."""
    try:
        response = core_api.list_namespaced_limit_range(namespace)
    except Exception as exc:
        raise NodeError(
            f"Failed to list LimitRanges in namespace {namespace!r}"
        ) from exc

    items = getattr(response, "items", None) or []
    for lr in items:
        spec = getattr(lr, "spec", None) or {}
        limits = getattr(spec, "limits", None)
        if limits is None and isinstance(spec, dict):
            limits = spec.get("limits")
        for lim in limits or []:
            yield lim


def get_namespace_resource_max(core_api, namespace: str) -> Dict[str, str]:
    """
    Return the tightest Container/Pod cpu and memory max from LimitRanges.

    Empty dict when the namespace has no usable max (validation is skipped).
    """
    container_max: Dict[str, str] = {}
    pod_max: Dict[str, str] = {}
    for lim in _iter_limitrange_items(core_api, namespace):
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


def get_namespace_container_default_memory(core_api, namespace: str) -> Optional[str]:
    """
    Return Container LimitRange default memory, if any.

    Overcommitted instance types often omit compute memory limits; the
    namespace LimitRange default is then applied and charged against
    ``limits.memory`` quota (e.g. 16Gi on RDU3 tenants).
    """
    default_memory: Optional[str] = None
    for lim in _iter_limitrange_items(core_api, namespace):
        lim_type = getattr(lim, "type", None)
        if lim_type is None and isinstance(lim, dict):
            lim_type = lim.get("type")
        if lim_type != "Container":
            continue
        defaults = _limitrange_quantity_map(lim, "default")
        memory = defaults.get("memory")
        if not memory:
            continue
        if default_memory is None or _quantity_to_bytes(memory) > _quantity_to_bytes(
            default_memory
        ):
            default_memory = memory
    return default_memory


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
    Return (CustomObjectsApi, CoreV1Api) using bearer token auth from osp-cred.

    Required keys: ``server`` (from conf/ocpvirt) and ``token`` (from osp-cred).
    TLS verification is always enabled; set ``certificate_authority_data`` (base64
    CA from kubeconfig) or ``ssl_ca_cert`` (path) when the API uses a custom CA.

    Raises:
        NodeError: if required credentials are missing or invalid.
    """
    if not ocp_cred:
        raise NodeError("ocpvirt-credentials are required for --cloud ocpvirt")

    server = ocp_cred.get("server")
    token = ocp_cred.get("token")
    try:
        configuration = client.Configuration()
        configuration.host = server.rstrip("/")
        configuration.api_key["authorization"] = token
        configuration.api_key_prefix["authorization"] = "Bearer"
        configuration.verify_ssl = True
        if ocp_cred.get("ssl_ca_cert"):
            configuration.ssl_ca_cert = os.path.expanduser(ocp_cred["ssl_ca_cert"])
        elif ocp_cred.get("certificate_authority_data"):
            ca_pem = base64.b64decode(ocp_cred["certificate_authority_data"])
            ca_file = tempfile.NamedTemporaryFile(
                prefix="ocpvirt-ca-", suffix=".crt", delete=False
            )
            ca_file.write(ca_pem)
            ca_file.flush()
            ca_file.close()
            configuration.ssl_ca_cert = ca_file.name
        api_client = client.ApiClient(configuration)
        return (
            client.CustomObjectsApi(api_client),
            client.CoreV1Api(api_client),
        )
    except Exception as exc:
        raise NodeError(
            "Failed to authenticate to the OpenShift/Kubernetes API using "
            "token from osp-cred and server from conf/ocpvirt."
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


def _iter_cluster_nodes(ceph_cluster: dict):
    """Yield (node_key, node_dict) for consecutive node1..nodeN entries."""
    for idx in range(1, 100):
        node_key = f"node{idx}"
        node = ceph_cluster.get(node_key)
        if not node:
            break
        yield node_key, node


def count_cluster_nodes(ceph_cluster: dict) -> int:
    """Return the number of consecutive nodeN entries in a ceph-cluster layout."""
    return sum(1 for _ in _iter_cluster_nodes(ceph_cluster))


def estimate_pvc_requirement(ceph_cluster: dict) -> int:
    """
    Estimate PersistentVolumeClaims needed for the cluster layout.

    Each node needs 1 root DataVolume PVC plus one PVC per extra volume.
    CDI import may temporarily create prime/scratch PVCs (~1 extra per DV),
    so the peak requirement is about 2x the final PVC count.
    """
    final = 0
    for _, node in _iter_cluster_nodes(ceph_cluster):
        final += 1 + int(node.get("no-of-volumes") or 0)
    # Peak during CDI import (DV PVC + temporary prime/scratch)
    return final * 2


def _quantity_to_bytes(value: Any) -> int:
    """Parse a Kubernetes quantity (or raw byte count) to integer bytes."""
    try:
        return int(parse_quantity(str(value)))
    except Exception as exc:
        raise NodeError(f"Unable to parse quota quantity {value!r}") from exc


def _quantity_to_millicores(value: Any) -> int:
    """Parse a Kubernetes CPU quantity to integer millicores."""
    try:
        return _cpu_to_millicores(value)
    except Exception as exc:
        raise NodeError(f"Unable to parse CPU quota quantity {value!r}") from exc


def _format_bytes_gib(num_bytes: int) -> str:
    """Format byte counts for quota error messages."""
    gib = num_bytes / float(1024**3)
    if abs(gib - round(gib)) < 1e-9:
        return f"{int(round(gib))}Gi"
    return f"{gib:.2f}Gi"


def _format_cpu_millicores(millicores: int) -> str:
    """Format millicores as cores for quota logs (e.g. 3, 1015.09)."""
    if millicores % 1000 == 0:
        return str(millicores // 1000)
    return f"{millicores / 1000.0:.3f}".rstrip("0").rstrip(".")


def estimate_storage_requirement_bytes(
    ceph_cluster: dict, root_disk_size: Any = None
) -> int:
    """
    Estimate peak storage bytes charged against StorageClass quota.

    Root disks may temporarily need a CDI clone/scratch copy (2x). Blank
    non-root DataVolumes do not, so they are charged once.
    """
    root_bytes = _quantity_to_bytes(
        _disk_size_str(root_disk_size, DEFAULT_OCPVIRT_ROOT_DISK_SIZE)
    )
    total = 0
    for _, node in _iter_cluster_nodes(ceph_cluster):
        total += 2 * root_bytes
        n_vols = int(node.get("no-of-volumes") or 0)
        if n_vols <= 0:
            continue
        disk_size = node.get("disk-size")
        if disk_size is None or disk_size == "" or disk_size == 0:
            disk_size = 15
        total += n_vols * _quantity_to_bytes(_disk_size_str(disk_size, "15Gi"))
    return total


def get_cluster_instancetype(custom_api, profile_name: str) -> dict:
    """Fetch a VirtualMachineClusterInstancetype object by name."""
    try:
        return custom_api.get_cluster_custom_object(
            group=INSTANCETYPE_GROUP,
            version=INSTANCETYPE_VERSION,
            plural="virtualmachineclusterinstancetypes",
            name=profile_name,
        )
    except Exception as exc:
        raise NodeError(
            f"Failed to get VirtualMachineClusterInstancetype {profile_name!r}"
        ) from exc


def _estimate_instancetype_memory_limits_bytes(
    guest_mem: Any,
    *,
    limitrange_default_memory: Optional[str] = None,
) -> int:
    """
    Estimate virt-launcher ``limits.memory`` bytes for one profile VM.

    Overcommitted instance types often omit compute memory limits, so the
    Container LimitRange default (when present) is what ResourceQuota charges.
    Use ``max(guest + launcher bump, LimitRange default)``.
    """
    guest_bytes = _quantity_to_bytes(guest_mem)
    bump_bytes = _quantity_to_bytes(f"{OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi")
    default_bytes = (
        _quantity_to_bytes(limitrange_default_memory)
        if limitrange_default_memory
        else 0
    )
    return max(guest_bytes + bump_bytes, default_bytes)


def _estimate_instancetype_memory_requests_bytes(
    guest_mem: Any,
    *,
    overcommit_percent: int = 0,
) -> int:
    """
    Estimate virt-launcher ``requests.memory`` bytes for one profile VM.

    With ``overcommitPercent``, KubeVirt reduces the compute request below
    guest size (approximately ``guest * (100 - percent) / 100``). Without
    overcommit, charge guest + launcher bump.
    """
    guest_bytes = _quantity_to_bytes(guest_mem)
    bump_bytes = _quantity_to_bytes(f"{OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi")
    pct = max(0, min(99, int(overcommit_percent or 0)))
    if pct:
        return guest_bytes * (100 - pct) // 100
    return guest_bytes + bump_bytes


# Backward-compatible alias used by unit tests / callers expecting limits.
_estimate_instancetype_memory_bytes = _estimate_instancetype_memory_limits_bytes


def estimate_compute_requirement(
    ceph_cluster: dict,
    *,
    cpu: Optional[int] = None,
    memory: Optional[str] = None,
    instancetype_name: Optional[str] = None,
    ocp_cred: Optional[dict] = None,
    custom_api=None,
    core_api=None,
) -> Dict[str, int]:
    """
    Estimate virt-launcher CPU (millicores) and memory (bytes) for all nodes.

    Custom sizing charges guest + launcher bump (same as
    ``_ocpvirt_domain_resources`` / ``domain.resources``): CPU +1, memory +2Gi
    for both requests and limits.

    Instance types split memory estimates:
    - ``memory_limits_bytes``: ``max(guest + bump, LimitRange Container
      default)`` (overcommit often omits limits; namespace default e.g. 16Gi
      is what quota charges).
    - ``memory_requests_bytes``: overcommit-reduced guest, or guest + bump
      when not overcommitted.

    ``memory_bytes`` is an alias of ``memory_limits_bytes`` for callers that
    still expect a single memory figure.

    Raises:
        NodeError: when instance-type guest fields are missing, or when
            ``ocp_cred.namespace`` is set but LimitRanges cannot be listed
            (fail closed — falling back would under-count limits.memory).
    """
    n_nodes = count_cluster_nodes(ceph_cluster)
    if n_nodes <= 0:
        return {
            "cpu_millicores": 0,
            "memory_bytes": 0,
            "memory_requests_bytes": 0,
            "memory_limits_bytes": 0,
        }

    if cpu is not None and memory is not None:
        requests = _ocpvirt_domain_resources(int(cpu), str(memory))["requests"]
        per_cpu = _quantity_to_millicores(requests["cpu"])
        per_req = _quantity_to_bytes(requests["memory"])
        per_lim = per_req
    elif instancetype_name:
        api = custom_api
        core = core_api
        if api is None:
            api, core_from_cred = get_k8s_clients(ocp_cred)
            if core is None:
                core = core_from_cred
        inst = get_cluster_instancetype(api, instancetype_name)
        spec = inst.get("spec") or {}
        mem_spec = spec.get("memory") or {}
        guest_cpu = (spec.get("cpu") or {}).get("guest")
        guest_mem = mem_spec.get("guest")
        if guest_cpu is None or guest_mem is None:
            raise NodeError(
                f"VirtualMachineClusterInstancetype {instancetype_name!r} is "
                "missing spec.cpu.guest or spec.memory.guest; cannot estimate "
                "CPU/memory quota"
            )
        per_cpu = _quantity_to_millicores(guest_cpu)
        overcommit = int(mem_spec.get("overcommitPercent") or 0)

        default_memory = None
        namespace = (ocp_cred or {}).get("namespace")
        if namespace:
            if core is None:
                _, core = get_k8s_clients(ocp_cred)
            # Fail closed: soft fallback under-counts limits.memory again.
            default_memory = get_namespace_container_default_memory(core, namespace)
        per_lim = _estimate_instancetype_memory_limits_bytes(
            guest_mem, limitrange_default_memory=default_memory
        )
        per_req = _estimate_instancetype_memory_requests_bytes(
            guest_mem, overcommit_percent=overcommit
        )
        if default_memory:
            LOG.info(
                "Instance-type memory quota estimate: requests=%s "
                "(overcommitPercent=%s) limits=%s "
                "(max(guest=%s + %sGi, LimitRange default=%s)) per VM",
                _format_bytes_gib(per_req),
                overcommit,
                _format_bytes_gib(per_lim),
                guest_mem,
                OCPVIRT_RESOURCE_MEMORY_BUMP_GI,
                default_memory,
            )
    else:
        raise NodeError(
            "estimate_compute_requirement requires either cpu+memory or "
            "instancetype_name"
        )

    return {
        "cpu_millicores": per_cpu * n_nodes,
        "memory_requests_bytes": per_req * n_nodes,
        "memory_limits_bytes": per_lim * n_nodes,
        "memory_bytes": per_lim * n_nodes,
    }


def _storage_class_quota_key(storage_class: str) -> str:
    """Return the scoped requests.storage key for a StorageClass."""
    return f"{storage_class}.storageclass.storage.k8s.io/requests.storage"


def _quota_remaining_for_key(status: dict, key: str, *, kind: str) -> Optional[int]:
    """
    Return remaining quota for ``key``, or None if the key is not limited.

    ``kind`` is ``count``, ``bytes``, or ``cpu``. Raises NodeError when the
    key is present but the hard/used quantity cannot be parsed.
    """
    hard = (status or {}).get("hard") or {}
    used = (status or {}).get("used") or {}
    if key not in hard:
        return None
    hard_v = hard[key]
    used_v = used.get(key) or 0
    if kind == "count":
        try:
            return int(hard_v) - int(used_v)
        except (TypeError, ValueError) as exc:
            raise NodeError(
                f"Unable to parse quota count for {key}: hard={hard_v!r} "
                f"used={used_v!r}"
            ) from exc
    if kind == "cpu":
        return _quantity_to_millicores(hard_v) - _quantity_to_millicores(used_v)
    return _quantity_to_bytes(hard_v) - _quantity_to_bytes(used_v)


def _quota_scopes_from_object(obj: Any) -> List[str]:
    """
    Return ResourceQuota scope names from a core RQ object or ACRQ dict.

    Core ``ResourceQuota`` exposes ``spec.scopes``; OpenShift
    ``AppliedClusterResourceQuota`` nests them under ``spec.quota.scopes``.
    """
    if isinstance(obj, dict):
        quota_spec = (obj.get("spec") or {}).get("quota") or {}
        scopes = quota_spec.get("scopes") or (obj.get("spec") or {}).get("scopes") or []
        return [str(s) for s in scopes if s is not None]

    spec = getattr(obj, "spec", None)
    scopes = getattr(spec, "scopes", None) or []
    return [str(getattr(s, "value", s)) for s in scopes if s is not None]


def _is_terminating_only_quota(scopes: List[str]) -> bool:
    """
    True when the quota only matches Terminating pods.

    Virt-launcher pods are NotTerminating, so Terminating-scoped tenant
    ACRQs (e.g. ``ceph-jenkins--terminating``) must not gate VM create.
    Unscoped / NotTerminating / mixed scopes are kept.
    """
    normalized = {str(s).split(".")[-1] for s in scopes}
    return bool(normalized) and normalized == {"Terminating"}


def _collect_quota_statuses(namespace: str, ocp_cred: Optional[dict]) -> List[tuple]:
    """Return [(quota_label, status_dict), ...] from RQ and ACRQ sources."""
    custom_api, core_api = get_k8s_clients(ocp_cred)
    statuses: List[tuple] = []

    try:
        for rq in core_api.list_namespaced_resource_quota(namespace).items:
            label = f"ResourceQuota/{rq.metadata.name}"
            scopes = _quota_scopes_from_object(rq)
            if _is_terminating_only_quota(scopes):
                LOG.info(
                    "Skipping %s for quota pre-check (Terminating scope only)",
                    label,
                )
                continue
            status = rq.status.to_dict() if rq.status else {}
            statuses.append((label, status))
    except Exception as exc:
        LOG.warning("Unable to list ResourceQuota in %s: %s", namespace, exc)

    try:
        resp = custom_api.list_namespaced_custom_object(
            group="quota.openshift.io",
            version="v1",
            namespace=namespace,
            plural="appliedclusterresourcequotas",
        )
        for item in resp.get("items") or []:
            name = (item.get("metadata") or {}).get("name", "unknown")
            label = f"AppliedClusterResourceQuota/{name}"
            scopes = _quota_scopes_from_object(item)
            if _is_terminating_only_quota(scopes):
                LOG.info(
                    "Skipping %s for quota pre-check (Terminating scope only)",
                    label,
                )
                continue
            total = (item.get("status") or {}).get("total") or {}
            statuses.append((label, total))
    except Exception as exc:
        LOG.debug("AppliedClusterResourceQuota not available or failed: %s", exc)

    return statuses


def ensure_namespace_quota(
    namespace: str,
    pvc_needed: int = 0,
    ocp_cred: Optional[dict] = None,
    storage_needed_bytes: int = 0,
    cpu_needed_millicores: int = 0,
    memory_needed_bytes: int = 0,
    memory_requests_needed_bytes: int = 0,
    memory_limits_needed_bytes: int = 0,
) -> None:
    """
    Fail fast when ResourceQuota / AppliedClusterResourceQuota cannot satisfy
    estimated PVC count, storage, CPU, or memory needs.

    Storage is checked against
    ``<storage_class>.storageclass.storage.k8s.io/requests.storage`` and, when
    present, unscoped ``requests.storage``. CPU/memory are checked against
    requests and limits keys when those keys exist. Keys that are absent are
    skipped. Only these explicit keys are evaluated (other hard entries such as
    ``limits.ephemeral-storage: 0`` are ignored).

    Memory may be split: ``memory_requests_needed_bytes`` /
    ``memory_limits_needed_bytes``. Legacy ``memory_needed_bytes`` applies to
    both keys when the split values are unset (0).

    Quotas scoped only to ``Terminating`` pods are ignored: virt-launcher
    pods are ``NotTerminating``, so tenant ACRQs like
    ``*-terminating`` must not block create when ``*-notterminating`` /
    unscoped quotas still have headroom.

    Raises:
        NodeError: if any checked remaining quota is below the estimated need.
    """
    if memory_requests_needed_bytes <= 0 and memory_limits_needed_bytes <= 0:
        memory_requests_needed_bytes = memory_needed_bytes
        memory_limits_needed_bytes = memory_needed_bytes

    if (
        pvc_needed <= 0
        and storage_needed_bytes <= 0
        and cpu_needed_millicores <= 0
        and memory_requests_needed_bytes <= 0
        and memory_limits_needed_bytes <= 0
    ):
        return

    storage_class = (ocp_cred or {}).get("storage_class") or ""
    checks: List[Dict[str, Any]] = []
    if pvc_needed > 0:
        checks.append(
            {
                "label": "PVC count",
                "keys": ["persistentvolumeclaims"],
                "kind": "count",
                "needed": pvc_needed,
                "format": lambda n: f"{n} PVCs",
            }
        )
    if storage_needed_bytes > 0:
        storage_keys = []
        if storage_class:
            storage_keys.append(_storage_class_quota_key(storage_class))
        storage_keys.append("requests.storage")
        checks.append(
            {
                "label": "storage",
                "keys": storage_keys,
                "kind": "bytes",
                "needed": storage_needed_bytes,
                "format": _format_bytes_gib,
            }
        )
    if cpu_needed_millicores > 0:
        for key in ("requests.cpu", "limits.cpu"):
            checks.append(
                {
                    "label": key,
                    "keys": [key],
                    "kind": "cpu",
                    "needed": cpu_needed_millicores,
                    "format": _format_cpu_millicores,
                }
            )
    if memory_requests_needed_bytes > 0:
        checks.append(
            {
                "label": "requests.memory",
                "keys": ["requests.memory"],
                "kind": "bytes",
                "needed": memory_requests_needed_bytes,
                "format": _format_bytes_gib,
            }
        )
    if memory_limits_needed_bytes > 0:
        checks.append(
            {
                "label": "limits.memory",
                "keys": ["limits.memory"],
                "kind": "bytes",
                "needed": memory_limits_needed_bytes,
                "format": _format_bytes_gib,
            }
        )

    statuses = _collect_quota_statuses(namespace, ocp_cred)
    if not statuses:
        LOG.info(
            "No ResourceQuota / AppliedClusterResourceQuota found in %s; "
            "skipping quota pre-check",
            namespace,
        )
        return

    shortfalls: List[str] = []
    for check in checks:
        remaining_values: List[tuple] = []
        for quota_name, status in statuses:
            for key in check["keys"]:
                rem = _quota_remaining_for_key(status, key, kind=check["kind"])
                if rem is not None:
                    remaining_values.append((quota_name, key, rem))

        if not remaining_values:
            LOG.info(
                "No %s quota found in %s; skipping that pre-check",
                check["label"],
                namespace,
            )
            continue

        quota_name, key, remaining = min(remaining_values, key=lambda x: x[2])
        needed = check["needed"]
        fmt = check["format"]
        LOG.info(
            "%s quota check (%s): need %s, remaining %s (%s)",
            check["label"],
            key,
            fmt(needed),
            fmt(remaining),
            quota_name,
        )
        if remaining < needed:
            shortfalls.append(
                f"{check['label']} ({key}): need {fmt(needed)}, "
                f"only {fmt(remaining)} remaining under {quota_name}"
            )

    if shortfalls:
        raise NodeError(
            f"Insufficient quota in namespace {namespace}: "
            + "; ".join(shortfalls)
            + ". Reduce node/volume count or sizing in --global-conf / "
            "--custom-config, or free resources, then retry."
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


def validate_ocpvirt_credentials(osp_cred: dict) -> dict:
    """
    Validate auth-only ``--osp-cred`` file contents for ``--cloud ocpvirt``.

    Namespace, storage, and network settings belong in ``conf/ocpvirt/<name>.yaml``
    and are selected via ``--custom-config ocpvirt_namespace=<name>``.

    Args:
        osp_cred: Parsed osp-cred YAML (must contain globals.ocpvirt-credentials).

    Returns:
        The validated auth section from ``ocpvirt-credentials``.

    Raises:
        NodeError: if required sections or keys are missing.
    """
    if not osp_cred:
        raise NodeError("ocpvirt-credentials file is required for --cloud ocpvirt")

    glbs = osp_cred.get("globals")
    if not glbs:
        raise NodeError("Missing 'globals' section in OCP Virt credentials file")

    ocp_cfg = glbs.get("ocpvirt-credentials")
    if not ocp_cfg:
        raise NodeError("Missing 'ocpvirt-credentials' section in globals")

    if not ocp_cfg.get("token"):
        raise NodeError("Missing 'token' in ocpvirt-credentials")

    return ocp_cfg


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


def validate_ocpvirt_namespace_config(namespace_config: dict) -> dict:
    """
    Validate namespace template loaded from ``conf/ocpvirt/<name>.yaml``.

    Raises:
        NodeError: if required keys are missing.
    """
    if not namespace_config:
        raise NodeError("OCP Virt namespace config file is empty")

    if not namespace_config.get("namespace"):
        raise NodeError("namespace is required in conf/ocpvirt/<name>.yaml")

    if not namespace_config.get("server"):
        raise NodeError("server is required in conf/ocpvirt/<name>.yaml")

    if not namespace_config.get("storage_class"):
        raise NodeError("storage_class is required in conf/ocpvirt/<name>.yaml")

    datasources = namespace_config.get("datasources") or {}
    if datasources and not isinstance(datasources, dict):
        raise NodeError("datasources must be a mapping in conf/ocpvirt/<name>.yaml")
    for key, url in datasources.items():
        _validate_datasource_url(url, f"datasources.{key}")

    return namespace_config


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


def apply_ocpvirt_vm_profile(params: dict, ocp_cred: dict, custom_config=None) -> dict:
    """
    Apply OCP Virt compute sizing and firmware flags from ``--custom-config``.

    Prefer explicit ``ocpvirt_cpu`` + ``ocpvirt_memory`` when both are set.
    Otherwise resolve ``ocpvirt_profile`` against cluster instance types
    (default ``u1.2xmedium``). Always sets ``secure_boot`` from
    ``ocpvirt_secure_boot`` (default True).
    """
    cfg = process_ocpvirt_custom_config(custom_config)
    updated = dict(params)
    updated["secure_boot"] = cfg["ocpvirt_secure_boot"]
    cpu = cfg.get("ocpvirt_cpu")
    memory = cfg.get("ocpvirt_memory")
    if cpu is not None and memory is not None:
        updated["cpu"] = cpu
        updated["memory"] = memory
        updated.pop("instancetype", None)
        pod_resources = _ocpvirt_domain_resources(int(cpu), memory)
        namespace = ocp_cred.get("namespace")
        if not namespace:
            raise NodeError(
                "namespace is required in conf/ocpvirt/<name>.yaml for custom "
                "ocpvirt_cpu/ocpvirt_memory LimitRange validation"
            )
        _, core_api = get_k8s_clients(ocp_cred)
        validate_ocpvirt_resources_against_limitrange(
            core_api, namespace, int(cpu), memory
        )
        LOG.info(
            "Using OCP Virt custom resources: guest cpu=%s cores memory=%s; "
            "pod requests/limits=%s (within LimitRange max in %s); "
            "secure_boot=%s",
            cpu,
            memory,
            pod_resources["requests"],
            namespace,
            updated["secure_boot"],
        )
        return updated

    profile_name = cfg["ocpvirt_profile"]
    custom_api, _ = get_k8s_clients(ocp_cred)
    instancetype_name = resolve_ocpvirt_instancetype(custom_api, profile_name)
    updated["instancetype"] = instancetype_name
    updated.pop("cpu", None)
    updated.pop("memory", None)
    LOG.info(
        "Using OCP Virt cluster instance type %s "
        "(VirtualMachineClusterInstancetype), secure_boot=%s",
        instancetype_name,
        updated["secure_boot"],
    )
    return updated


def load_ocpvirt_namespace_config(custom_config) -> dict:
    """
    Load OCP Virt namespace settings from ``conf/ocpvirt/<name>.yaml``.

    The template name comes from ``--custom-config ocpvirt_namespace=<name>``.

    Raises:
        NodeError: if ``ocpvirt_namespace`` is missing or the file is not found.
    """
    from utility.utils import parse_custom_config_list

    overrides = parse_custom_config_list(custom_config)
    namespace_name = overrides.get("ocpvirt_namespace")
    if not namespace_name:
        raise NodeError(
            "ocpvirt_namespace is required in --custom-config "
            "(e.g. --custom-config ocpvirt_namespace=rdu3_ceph_jenkins)"
        )

    platform_conf = REPO_ROOT.joinpath(f"conf/ocpvirt/{namespace_name}.yaml")
    if not platform_conf.is_file():
        raise NodeError(
            f"OCP Virt namespace config not found: {platform_conf}. "
            f"Expected conf/ocpvirt/{namespace_name}.yaml"
        )

    with platform_conf.open() as fh:
        namespace_config = yaml.safe_load(fh) or {}

    return validate_ocpvirt_namespace_config(namespace_config)


def merge_ocpvirt_credentials(auth_cred: dict, namespace_config: dict) -> dict:
    """Merge auth-only osp-cred with a ``conf/ocpvirt`` namespace template."""
    merged = dict(namespace_config)
    merged.update(auth_cred)
    return merged


def resolve_ocpvirt_credentials(osp_cred: dict, custom_config=None) -> dict:
    """
    Resolve full OCP Virt credentials for API calls and provisioning.

    Combines auth from ``--osp-cred`` with namespace settings from
    ``conf/ocpvirt/<ocpvirt_namespace>.yaml``.
    """
    auth_cred = validate_ocpvirt_credentials(osp_cred)
    namespace_config = load_ocpvirt_namespace_config(custom_config)
    return merge_ocpvirt_credentials(auth_cred, namespace_config)


def validate_ocpvirt_inventory(
    inventory: dict, ceph_cluster: dict, ocp_cred: dict
) -> dict:
    """
    Validate inventory and cluster layout for OCP Virt provisioning.

    Args:
        inventory: Parsed inventory YAML from ``--inventory``.
        ceph_cluster: ``ceph-cluster`` section from ``--global-conf``.
        ocp_cred: Validated ``ocpvirt-credentials`` dict.

    Returns:
        Shared create parameters derived from inventory / cluster conf.

    Raises:
        NodeError: if required inventory keys are missing or invalid.
    """
    if not inventory:
        raise NodeError("inventory file is required for OCP Virt provisioning")

    instance = inventory.get("instance") or {}
    inv_create = instance.get("create") or {}

    image_name = ceph_cluster.get("image-name") or inv_create.get("image-name")
    if not image_name:
        raise NodeError(
            "OCP Virt create: image-name is required in inventory or cluster conf"
        )

    image_name = resolve_ocpvirt_image_name(image_name, ocp_cred)

    params = {
        "cloud-data": instance.get("setup", ""),
        "image-name": image_name,
    }

    return params


def validate_ocpvirt_node_params(params: dict) -> None:
    """
    Validate per-node provisioning params before OCP Virt VM create.

    Raises:
        NodeError: if required keys are missing or invalid.
    """
    validate_precreated_volume_names(params.get("precreated_volume_names"))

    for key in ("node-name", "image-name", "ocp-cred"):
        if not params.get(key):
            raise NodeError(f"{key} is required for OCP Virt node setup")


def _ocpvirt_custom_config_get(overrides: dict, *keys):
    """Return the first non-empty value among *keys* from a custom-config dict."""
    for key in keys:
        value = overrides.get(key)
        if value is not None and value != "":
            return value
    return None


def _normalize_ocpvirt_cpu(value) -> int:
    """Validate and return OCP Virt CPU cores as a positive int."""
    try:
        cores = int(value)
    except (TypeError, ValueError) as exc:
        raise NodeError(
            f"Invalid ocpvirt_cpu {value!r}; expected a positive integer (vCPU cores)"
        ) from exc
    if cores < 1:
        raise NodeError(
            f"Invalid ocpvirt_cpu {value!r}; expected a positive integer (vCPU cores)"
        )
    return cores


def _normalize_ocpvirt_memory(value) -> str:
    """Validate and return OCP Virt memory as a Kubernetes quantity string."""
    if value is None or value == "":
        raise NodeError(
            "Invalid ocpvirt_memory; expected a Kubernetes quantity "
            "(e.g. 16Gi) or an integer GiB value"
        )
    if isinstance(value, str) and value.endswith(("Gi", "G", "Mi", "M", "Ti", "T")):
        return value
    try:
        return f"{int(value)}Gi"
    except (TypeError, ValueError) as exc:
        raise NodeError(
            f"Invalid ocpvirt_memory {value!r}; expected a Kubernetes quantity "
            "(e.g. 16Gi) or an integer GiB value"
        ) from exc


def _normalize_ocpvirt_secure_boot(value) -> bool:
    """Validate and return OCP Virt Secure Boot as a bool (default True)."""
    if value is None or value == "":
        return DEFAULT_OCPVIRT_SECURE_BOOT
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off"):
        return False
    raise NodeError(
        f"Invalid ocpvirt_secure_boot {value!r}; expected true/false "
        "(e.g. --custom-config ocpvirt_secure_boot=false)"
    )


def process_ocpvirt_custom_config(custom_config):
    """
    Parse OCP Virt batch and sizing settings from --custom-config.

    Supported keys:
        ocpvirt_namespace: Name of conf/ocpvirt/<name>.yaml (required for create/cleanup).
        ocpvirt_profile: VirtualMachineClusterInstancetype name (default u1.2xmedium).
        ocpvirt_cpu / ocpvirt-cpu: vCPU cores for inline domain sizing.
        ocpvirt_memory / ocpvirt-memory: Memory quantity (e.g. 16Gi) for inline sizing.
        ocpvirt_secure_boot / ocpvirt-secure-boot: EFI Secure Boot (default true).
        pvc_batch_size (default 3): non-root DataVolumes created per batch.
        vm_batch_size (default 1): VirtualMachines created per batch.

    ``ocpvirt_profile`` is mutually exclusive with ``ocpvirt_cpu`` +
    ``ocpvirt_memory``. When custom CPU/memory are set, both are required and
    no default profile is applied.
    """
    from utility.utils import parse_custom_config_list

    overrides = parse_custom_config_list(custom_config)
    try:
        pvc_batch_size = int(overrides.get("pvc_batch_size", 3))
    except (TypeError, ValueError):
        pvc_batch_size = 3
    try:
        vm_batch_size = int(overrides.get("vm_batch_size", 1))
    except (TypeError, ValueError):
        vm_batch_size = 1

    profile = _ocpvirt_custom_config_get(
        overrides, "ocpvirt_profile", "ocpvirt-profile"
    )
    cpu_raw = _ocpvirt_custom_config_get(overrides, "ocpvirt_cpu", "ocpvirt-cpu")
    memory_raw = _ocpvirt_custom_config_get(
        overrides, "ocpvirt_memory", "ocpvirt-memory"
    )
    secure_boot_raw = _ocpvirt_custom_config_get(
        overrides, "ocpvirt_secure_boot", "ocpvirt-secure-boot"
    )
    secure_boot = _normalize_ocpvirt_secure_boot(secure_boot_raw)

    if (cpu_raw is None) ^ (memory_raw is None):
        raise NodeError(
            "ocpvirt_cpu and ocpvirt_memory must both be set for custom sizing "
            "(e.g. --custom-config ocpvirt_cpu=4 --custom-config ocpvirt_memory=16Gi)"
        )

    if cpu_raw is not None:
        if profile:
            raise NodeError(
                "ocpvirt_profile is mutually exclusive with ocpvirt_cpu/"
                "ocpvirt_memory; omit the profile when using custom resources"
            )
        return {
            "pvc_batch_size": max(1, pvc_batch_size),
            "vm_batch_size": max(1, vm_batch_size),
            "ocpvirt_profile": None,
            "ocpvirt_cpu": _normalize_ocpvirt_cpu(cpu_raw),
            "ocpvirt_memory": _normalize_ocpvirt_memory(memory_raw),
            "ocpvirt_secure_boot": secure_boot,
        }

    return {
        "pvc_batch_size": max(1, pvc_batch_size),
        "vm_batch_size": max(1, vm_batch_size),
        "ocpvirt_profile": profile or DEFAULT_OCPVIRT_PROFILE,
        "ocpvirt_cpu": None,
        "ocpvirt_memory": None,
        "ocpvirt_secure_boot": secure_boot,
    }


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


def cleanup_ocpvirt_ceph_nodes(osp_cred, pattern, custom_config=None):
    """
    Delete VirtualMachines (and their cloud-init Secrets) whose name contains pattern.

    Also removes orphaned ``*-cloudinit`` Secrets matching the pattern (e.g. when
    Secret create succeeded but VM create failed) and standalone DataVolumes /
    PVCs left from pre-created non-root disks.

    Args:
        osp_cred: Auth-only credential file with globals["ocpvirt-credentials"].
        pattern: Substring matched against VM, Secret, and DataVolume names.
            Normalized with ``_sanitize_k8s_name`` (same as create) so cleanup
            patterns that contain underscores or other non-DNS-1123 characters
            still match the sanitized resource names.
        custom_config: CLI options; must include ocpvirt_namespace=<name>.
    """
    # VM / Secret / DataVolume names are DNS-1123 (underscores -> hyphens).
    # Sanitize the cleanup pattern so --instances-name / --cleanup with "_"
    # finds the same resources that were created from that name.
    if pattern:
        pattern = _sanitize_k8s_name(pattern)

    LOG.info(f"Destroying existing OCP Virt VMs matching pattern {pattern}")
    ocp_cfg = resolve_ocpvirt_credentials(osp_cred, custom_config)
    namespace = ocp_cfg["namespace"]

    custom_api, core_api = get_k8s_clients(ocp_cfg)
    try:
        resp = custom_api.list_namespaced_custom_object(
            group=KUBEVIRT_GROUP,
            version=KUBEVIRT_VERSION,
            namespace=namespace,
            plural="virtualmachines",
        )
    except Exception as exc:
        LOG.warning(f"Failed to list VirtualMachines in {namespace}: {exc}")
        return

    items = resp.get("items") or []
    matched = [
        vm
        for vm in items
        if pattern
        and pattern.lower() in (vm.get("metadata", {}).get("name") or "").lower()
    ]
    LOG.info(
        f"Found {len(matched)} VMs matching pattern '{pattern}' in namespace {namespace}"
    )

    counter = 0
    with parallel() as p:
        for vm in matched:
            sleep(counter * 2)
            name = vm["metadata"]["name"]
            node = CephVMNodeOCP(ocp_cred=ocp_cfg, node=vm)
            p.spawn(node.delete)
            LOG.info(f"Scheduled delete for VM {name}")
            counter += 1

    # Sweep orphan / leftover cloud-init Secrets (VM may never have been created).
    if pattern:
        pat = pattern.lower()
        try:
            secrets = core_api.list_namespaced_secret(namespace).items
        except Exception as exc:
            LOG.warning(f"Failed to list Secrets in {namespace}: {exc}")
            secrets = []
        for sec in secrets:
            name = sec.metadata.name or ""
            labels = sec.metadata.labels or {}
            is_cephci_cloudinit = labels.get("cephci/cloudinit") == "true" or (
                name.endswith("-cloudinit") and name.startswith("ceph-")
            )
            if is_cephci_cloudinit and pat in name.lower():
                try:
                    core_api.delete_namespaced_secret(name, namespace)
                    LOG.info(f"Deleted cloud-init Secret {name}")
                except Exception as exc:
                    if getattr(exc, "status", None) != 404:
                        LOG.warning(f"delete cloud-init Secret {name} failed: {exc}")

    cleanup_datavolumes_matching_pattern(ocp_cfg, pattern)

    LOG.info(f"Done cleaning up OCP Virt nodes with pattern {pattern}")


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
        root_disk_size = cred.get("root_disk_size") or DEFAULT_OCPVIRT_ROOT_DISK_SIZE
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
