from unittest.mock import MagicMock, patch

import pytest

from compute.exceptions import NodeError
from compute.openshift import (
    DEFAULT_OCPVIRT_PROFILE,
    KUBEVIRT_CLUSTER_INSTANCETYPE_KIND,
    OCPVIRT_RESOURCE_CPU_BUMP,
    OCPVIRT_RESOURCE_MEMORY_BUMP_GI,
    _estimate_instancetype_memory_bytes,
    _estimate_instancetype_memory_limits_bytes,
    _estimate_instancetype_memory_requests_bytes,
    _format_cpu_millicores,
    _memory_gib,
    _ocpvirt_domain_resources,
    _quantity_to_bytes,
    apply_ocpvirt_vm_profile,
    build_virtualmachine_cr,
    datavolume_names_from_vm,
    ensure_namespace_quota,
    estimate_compute_requirement,
    estimate_pvc_requirement,
    estimate_storage_requirement_bytes,
    get_namespace_container_default_memory,
    get_namespace_resource_max,
    load_ocpvirt_namespace_config,
    process_ocpvirt_custom_config,
    resolve_ocpvirt_credentials,
    resolve_ocpvirt_image_name,
    resolve_ocpvirt_instancetype,
    validate_ocpvirt_credentials,
    validate_ocpvirt_inventory,
    validate_ocpvirt_namespace_config,
    validate_ocpvirt_resources_against_limitrange,
    validate_precreated_volume_names,
)

AUTH_OSP_CRED = {
    "globals": {
        "ocpvirt-credentials": {
            "token": "secret",
            "private_key_path": "/home/jenkins/.ssh/id_ed25519",
        }
    }
}

OCP_CRED = {
    "server": "https://api.example:6443",
    "token": "secret",
    "namespace": "ceph-jenkins--runtime-int",
    "storage_class": "rh-restricted-nfs",
    "network": "bridge-504",
    "datasources": {
        "rhel9": "datasource://openshift-virtualization-os-images/rhel9",
        "rhel10": "datasource://openshift-virtualization-os-images/rhel10",
    },
}

CLUSTER_INSTANCE_TYPES = [
    "u1.2xmedium",
    "o1.large",
    "cx1.large",
    "cx1.2xlarge",
    "cx1.4xlarge",
]


def _mock_custom_api():
    api = MagicMock()
    api.list_cluster_custom_object.return_value = {
        "items": [{"metadata": {"name": name}} for name in CLUSTER_INSTANCE_TYPES]
    }
    return api


def test_process_ocpvirt_custom_config_defaults():
    cfg = process_ocpvirt_custom_config(None)
    assert cfg == {
        "pvc_batch_size": 3,
        "vm_batch_size": 1,
        "ocpvirt_profile": DEFAULT_OCPVIRT_PROFILE,
        "ocpvirt_cpu": None,
        "ocpvirt_memory": None,
        "ocpvirt_secure_boot": True,
    }
    assert DEFAULT_OCPVIRT_PROFILE == "u1.2xmedium"


def test_process_ocpvirt_custom_config_overrides():
    cfg = process_ocpvirt_custom_config(
        [
            "pvc_batch_size=5",
            "vm_batch_size=2",
            "ocpvirt_namespace=rdu3_ceph_jenkins",
            "ocpvirt_profile=cx1.2xlarge",
            "ibm-build=True",
        ]
    )
    assert cfg == {
        "pvc_batch_size": 5,
        "vm_batch_size": 2,
        "ocpvirt_profile": "cx1.2xlarge",
        "ocpvirt_cpu": None,
        "ocpvirt_memory": None,
        "ocpvirt_secure_boot": True,
    }


def test_process_ocpvirt_custom_config_custom_resources():
    cfg = process_ocpvirt_custom_config(
        ["ocpvirt_cpu=4", "ocpvirt_memory=16Gi", "pvc_batch_size=2"]
    )
    assert cfg == {
        "pvc_batch_size": 2,
        "vm_batch_size": 1,
        "ocpvirt_profile": None,
        "ocpvirt_cpu": 4,
        "ocpvirt_memory": "16Gi",
        "ocpvirt_secure_boot": True,
    }


def test_process_ocpvirt_custom_config_secure_boot_false():
    cfg = process_ocpvirt_custom_config(
        ["ocpvirt_secure_boot=false", "ocpvirt_profile=o1.large"]
    )
    assert cfg["ocpvirt_secure_boot"] is False


def test_process_ocpvirt_custom_config_secure_boot_hyphen_alias():
    cfg = process_ocpvirt_custom_config(["ocpvirt-secure-boot=0"])
    assert cfg["ocpvirt_secure_boot"] is False


def test_process_ocpvirt_custom_config_secure_boot_invalid():
    with pytest.raises(NodeError, match="Invalid ocpvirt_secure_boot"):
        process_ocpvirt_custom_config(["ocpvirt_secure_boot=maybe"])


def test_process_ocpvirt_custom_config_hyphen_aliases():
    cfg = process_ocpvirt_custom_config(["ocpvirt-cpu=8", "ocpvirt-memory=32"])
    assert cfg["ocpvirt_cpu"] == 8
    assert cfg["ocpvirt_memory"] == "32Gi"
    assert cfg["ocpvirt_profile"] is None


def test_process_ocpvirt_custom_config_cpu_memory_require_both():
    with pytest.raises(NodeError, match="must both be set"):
        process_ocpvirt_custom_config(["ocpvirt_cpu=4"])
    with pytest.raises(NodeError, match="must both be set"):
        process_ocpvirt_custom_config(["ocpvirt_memory=16Gi"])


def test_process_ocpvirt_custom_config_profile_mutually_exclusive():
    with pytest.raises(NodeError, match="mutually exclusive"):
        process_ocpvirt_custom_config(
            ["ocpvirt_profile=o1.large", "ocpvirt_cpu=4", "ocpvirt_memory=16Gi"]
        )


@patch("compute.openshift.get_k8s_clients")
def test_apply_ocpvirt_vm_profile_uses_cluster_instancetype(mock_clients):
    mock_clients.return_value = (_mock_custom_api(), MagicMock())
    params = apply_ocpvirt_vm_profile(
        {"image-name": "datasource://rhel9"},
        OCP_CRED,
        ["ocpvirt_profile=cx1.2xlarge"],
    )
    assert params["instancetype"] == "cx1.2xlarge"
    assert params["image-name"] == "datasource://rhel9"
    assert params["secure_boot"] is True
    assert "cpu" not in params
    assert "memory" not in params


@patch("compute.openshift.get_k8s_clients")
def test_apply_ocpvirt_vm_profile_defaults_to_u1_2xmedium(mock_clients):
    mock_clients.return_value = (_mock_custom_api(), MagicMock())
    params = apply_ocpvirt_vm_profile(
        {"image-name": "datasource://rhel9"},
        OCP_CRED,
        None,
    )
    assert params["instancetype"] == "u1.2xmedium"
    assert params["secure_boot"] is True


@patch("compute.openshift.get_k8s_clients")
def test_apply_ocpvirt_vm_profile_secure_boot_false(mock_clients):
    mock_clients.return_value = (_mock_custom_api(), MagicMock())
    params = apply_ocpvirt_vm_profile(
        {"image-name": "datasource://rhel9"},
        OCP_CRED,
        ["ocpvirt_secure_boot=false"],
    )
    assert params["instancetype"] == "u1.2xmedium"
    assert params["secure_boot"] is False


def _mock_core_api_limitrange(cpu_max="20", memory_max="64Gi"):
    core = MagicMock()
    container = MagicMock()
    container.type = "Container"
    container.max = {"cpu": cpu_max, "memory": memory_max}
    pod = MagicMock()
    pod.type = "Pod"
    pod.max = {"cpu": cpu_max, "memory": memory_max}
    lr = MagicMock()
    lr.spec.limits = [pod, container]
    core.list_namespaced_limit_range.return_value = MagicMock(items=[lr])
    return core


@patch("compute.openshift.get_k8s_clients")
def test_apply_ocpvirt_vm_profile_uses_custom_resources(mock_clients):
    mock_clients.return_value = (MagicMock(), _mock_core_api_limitrange())
    params = apply_ocpvirt_vm_profile(
        {"image-name": "datasource://rhel9", "instancetype": "o1.large"},
        OCP_CRED,
        ["ocpvirt_cpu=4", "ocpvirt_memory=16Gi"],
    )
    assert params["cpu"] == 4
    assert params["memory"] == "16Gi"
    assert "instancetype" not in params


@patch("compute.openshift.get_k8s_clients")
def test_apply_ocpvirt_vm_profile_rejects_over_limitrange_max(mock_clients):
    mock_clients.return_value = (
        MagicMock(),
        _mock_core_api_limitrange(cpu_max="16", memory_max="64Gi"),
    )
    with pytest.raises(NodeError, match="exceeds LimitRange max"):
        apply_ocpvirt_vm_profile(
            {"image-name": "datasource://rhel9"},
            OCP_CRED,
            ["ocpvirt_cpu=16", "ocpvirt_memory=16Gi"],
        )


def test_validate_ocpvirt_resources_against_limitrange_ok():
    core = _mock_core_api_limitrange(cpu_max="20", memory_max="64Gi")
    validate_ocpvirt_resources_against_limitrange(core, "ns", 16, "16Gi")


def test_get_namespace_resource_max_picks_lower():
    core = MagicMock()
    container = MagicMock()
    container.type = "Container"
    container.max = {"cpu": "20", "memory": "64Gi"}
    pod = MagicMock()
    pod.type = "Pod"
    pod.max = {"cpu": "16", "memory": "32Gi"}
    lr = MagicMock()
    lr.spec.limits = [pod, container]
    core.list_namespaced_limit_range.return_value = MagicMock(items=[lr])
    assert get_namespace_resource_max(core, "ns") == {
        "cpu": "16",
        "memory": "32Gi",
    }


@patch(
    "compute.openshift.list_cluster_instancetypes", return_value=CLUSTER_INSTANCE_TYPES
)
def test_resolve_ocpvirt_instancetype_unknown(mock_list):
    with pytest.raises(NodeError, match="Unknown ocpvirt_profile"):
        resolve_ocpvirt_instancetype(MagicMock(), "missing")


def test_build_virtualmachine_cr_with_instancetype():
    vm = build_virtualmachine_cr(
        node_name="ceph-test-node",
        namespace="test-ns",
        image_name="https://example.com/disk.qcow2",
        storage_class="nfs",
        network="bridge-504",
        root_disk_size="80Gi",
        instancetype_name="cx1.2xlarge",
        precreated_volume_names=[],
    )
    assert vm["spec"]["instancetype"] == {
        "kind": KUBEVIRT_CLUSTER_INSTANCETYPE_KIND,
        "name": "cx1.2xlarge",
    }
    domain = vm["spec"]["template"]["spec"]["domain"]
    assert "cpu" not in domain
    assert "memory" not in domain
    assert "resources" not in domain
    assert domain["firmware"]["bootloader"]["efi"]["secureBoot"] is True


def test_build_virtualmachine_cr_with_custom_resources():
    vm = build_virtualmachine_cr(
        node_name="ceph-test-node",
        namespace="test-ns",
        image_name="https://example.com/disk.qcow2",
        storage_class="nfs",
        network="bridge-504",
        root_disk_size="80Gi",
        precreated_volume_names=[],
        cpu=4,
        memory="16Gi",
    )
    assert "instancetype" not in vm["spec"]
    domain = vm["spec"]["template"]["spec"]["domain"]
    assert domain["cpu"] == {"cores": 4}
    assert domain["memory"] == {"guest": "16Gi"}
    cpu_req = 4 + OCPVIRT_RESOURCE_CPU_BUMP
    mem_req = f"{16 + OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi"
    assert domain["resources"] == {
        "requests": {"cpu": cpu_req, "memory": mem_req},
        "limits": {"cpu": cpu_req, "memory": mem_req},
    }
    assert domain["firmware"]["bootloader"]["efi"]["secureBoot"] is True


def test_ocpvirt_domain_resources_bump():
    assert _memory_gib("16Gi") == 16
    assert _memory_gib("2048Mi") == 2
    cpu_req = 8 + OCPVIRT_RESOURCE_CPU_BUMP
    mem_req = f"{32 + OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi"
    assert _ocpvirt_domain_resources(8, "32Gi") == {
        "requests": {"cpu": cpu_req, "memory": mem_req},
        "limits": {"cpu": cpu_req, "memory": mem_req},
    }
    with pytest.raises(NodeError, match="Invalid ocpvirt_memory"):
        _memory_gib("not-a-quantity")
    with pytest.raises(NodeError, match="multiple of 1024"):
        _memory_gib("100Mi")


def test_build_virtualmachine_cr_secure_boot_false():
    vm = build_virtualmachine_cr(
        node_name="ceph-test-node",
        namespace="test-ns",
        image_name="https://example.com/disk.qcow2",
        storage_class="nfs",
        network="bridge-504",
        root_disk_size="80Gi",
        instancetype_name="o1.large",
        precreated_volume_names=[],
        secure_boot=False,
    )
    domain = vm["spec"]["template"]["spec"]["domain"]
    assert domain["firmware"]["bootloader"]["efi"]["secureBoot"] is False
    assert domain["features"]["smm"]["enabled"] is True


def test_build_virtualmachine_cr_requires_sizing():
    with pytest.raises(NodeError, match="Either instancetype_name or both cpu"):
        build_virtualmachine_cr(
            node_name="ceph-test-node",
            namespace="test-ns",
            image_name="https://example.com/disk.qcow2",
            storage_class="nfs",
            network="bridge-504",
            root_disk_size="80Gi",
            instancetype_name="",
            precreated_volume_names=[],
        )


def test_build_virtualmachine_cr_rejects_profile_and_custom():
    with pytest.raises(NodeError, match="mutually exclusive"):
        build_virtualmachine_cr(
            node_name="ceph-test-node",
            namespace="test-ns",
            image_name="https://example.com/disk.qcow2",
            storage_class="nfs",
            network="bridge-504",
            root_disk_size="80Gi",
            instancetype_name="o1.large",
            precreated_volume_names=[],
            cpu=4,
            memory="16Gi",
        )


def test_validate_ocpvirt_credentials_auth_only():
    cred = validate_ocpvirt_credentials(AUTH_OSP_CRED)
    assert cred["token"] == "secret"
    assert "server" not in cred


def test_validate_ocpvirt_namespace_config_requires_server():
    with pytest.raises(NodeError, match="server is required"):
        validate_ocpvirt_namespace_config({"namespace": "ns", "storage_class": "nfs"})


def test_resolve_ocpvirt_image_name_short_name():
    resolved = resolve_ocpvirt_image_name("datasource://rhel9", OCP_CRED)
    assert resolved == "datasource://openshift-virtualization-os-images/rhel9"


def test_load_ocpvirt_namespace_config():
    cfg = load_ocpvirt_namespace_config(["ocpvirt_namespace=rdu3_ceph_jenkins"])
    assert cfg["server"] == "https://10.5.229.33:6443"
    assert "instance_types" not in cfg


def test_resolve_ocpvirt_credentials():
    merged = resolve_ocpvirt_credentials(
        AUTH_OSP_CRED, ["ocpvirt_namespace=rdu3_ceph_jenkins"]
    )
    assert merged["token"] == "secret"
    assert merged["server"] == "https://10.5.229.33:6443"


def test_validate_ocpvirt_inventory_resolves_datasource():
    params = validate_ocpvirt_inventory(
        inventory={
            "instance": {
                "setup": "#cloud-config\n",
                "create": {"image-name": "datasource://rhel9"},
            }
        },
        ceph_cluster={"name": "ceph"},
        ocp_cred=OCP_CRED,
    )
    assert (
        params["image-name"] == "datasource://openshift-virtualization-os-images/rhel9"
    )
    assert "cpu" not in params
    assert "memory" not in params


def test_validate_precreated_volume_names_rejects_none():
    with pytest.raises(NodeError, match="precreated_volume_names is required"):
        validate_precreated_volume_names(None)


def test_build_virtualmachine_cr_requires_precreated_volume_names():
    with pytest.raises(NodeError, match="precreated_volume_names is required"):
        build_virtualmachine_cr(
            node_name="ceph-test-node",
            namespace="test-ns",
            image_name="https://example.com/disk.qcow2",
            storage_class="nfs",
            network="bridge-504",
            root_disk_size="80Gi",
            instancetype_name="o1.large",
        )


def test_datavolume_names_from_vm_includes_root_and_precreated():
    vm = build_virtualmachine_cr(
        node_name="ceph-test-node",
        namespace="test-ns",
        image_name="https://example.com/disk.qcow2",
        storage_class="nfs",
        network="bridge-504",
        root_disk_size="80Gi",
        instancetype_name="o1.large",
        precreated_volume_names=["ceph-test-node-vol-0", "ceph-test-node-vol-1"],
    )
    names = datavolume_names_from_vm(vm)
    assert "ceph-test-node-root" in names
    assert "ceph-test-node-vol-0" in names
    assert "ceph-test-node-vol-1" in names


def test_ocpvirt_quota_estimates():
    """PVC 2x; storage 2x root + 1x blanks; custom bumps; profile uses LimitRange."""
    cluster = {
        "node1": {"role": ["osd"], "no-of-volumes": 2, "disk-size": 15},
        "node2": {"role": ["mon"], "no-of-volumes": 2},  # blank size defaults to 15Gi
    }
    assert estimate_pvc_requirement(cluster) == 12  # 2*(1+2)*2
    assert estimate_storage_requirement_bytes(cluster, "80Gi") == (
        2 * (2 * _quantity_to_bytes("80Gi") + 2 * _quantity_to_bytes("15Gi"))
    )

    custom = estimate_compute_requirement(cluster, cpu=4, memory="16Gi")
    assert custom["cpu_millicores"] == 2 * 5 * 1000
    assert custom["memory_bytes"] == 2 * _quantity_to_bytes("18Gi")
    assert custom["memory_requests_bytes"] == custom["memory_bytes"]
    assert custom["memory_limits_bytes"] == custom["memory_bytes"]

    # No LimitRange: max(guest + bump, 0).
    assert _estimate_instancetype_memory_limits_bytes("8Gi") == (
        _quantity_to_bytes("8Gi")
        + _quantity_to_bytes(f"{OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi")
    )
    # Guest below LimitRange default → max(guest+bump, default).
    assert _estimate_instancetype_memory_limits_bytes(
        "8Gi", limitrange_default_memory="16Gi"
    ) == _quantity_to_bytes("16Gi")
    # guest=15Gi, default=16Gi → max(17Gi, 16Gi).
    assert _estimate_instancetype_memory_limits_bytes(
        "15Gi", limitrange_default_memory="16Gi"
    ) == _quantity_to_bytes("17Gi")
    # Guest at/above default → guest + bump.
    assert _estimate_instancetype_memory_limits_bytes(
        "32Gi", limitrange_default_memory="16Gi"
    ) == (
        _quantity_to_bytes("32Gi")
        + _quantity_to_bytes(f"{OCPVIRT_RESOURCE_MEMORY_BUMP_GI}Gi")
    )
    # Overcommit requests: guest * (100-50)/100.
    assert _estimate_instancetype_memory_requests_bytes(
        "8Gi", overcommit_percent=50
    ) == (_quantity_to_bytes("8Gi") * 50 // 100)
    assert _estimate_instancetype_memory_bytes("8Gi") == (
        _estimate_instancetype_memory_limits_bytes("8Gi")
    )

    api = MagicMock()
    api.get_cluster_custom_object.return_value = {
        "spec": {
            "cpu": {"guest": 2},
            "memory": {"guest": "8Gi", "overcommitPercent": 50},
        }
    }
    # Without namespace/LimitRange, limits = guest + bump.
    profile = estimate_compute_requirement(
        cluster, instancetype_name="o1.large", custom_api=api
    )
    assert profile["cpu_millicores"] == 2 * 2 * 1000
    assert profile[
        "memory_limits_bytes"
    ] == 2 * _estimate_instancetype_memory_limits_bytes("8Gi")
    assert profile["memory_requests_bytes"] == 2 * (
        _estimate_instancetype_memory_requests_bytes("8Gi", overcommit_percent=50)
    )
    assert profile["memory_bytes"] == profile["memory_limits_bytes"]

    core = MagicMock()
    lr = MagicMock()
    lr.spec.limits = [
        {
            "type": "Container",
            "default": {"cpu": "1", "memory": "16Gi"},
            "max": {"cpu": "16", "memory": "64Gi"},
        }
    ]
    core.list_namespaced_limit_range.return_value = MagicMock(items=[lr])
    assert get_namespace_container_default_memory(core, "ns") == "16Gi"
    profile_lr = estimate_compute_requirement(
        cluster,
        instancetype_name="o1.large",
        custom_api=api,
        core_api=core,
        ocp_cred=OCP_CRED,
    )
    assert profile_lr["memory_limits_bytes"] == 2 * (
        _estimate_instancetype_memory_limits_bytes(
            "8Gi", limitrange_default_memory="16Gi"
        )
    )
    assert profile_lr["memory_requests_bytes"] == profile["memory_requests_bytes"]

    # LimitRange list failure with namespace set → fail closed.
    core_fail = MagicMock()
    core_fail.list_namespaced_limit_range.side_effect = Exception("boom")
    with pytest.raises(NodeError, match="Failed to list LimitRanges"):
        estimate_compute_requirement(
            cluster,
            instancetype_name="o1.large",
            custom_api=api,
            core_api=core_fail,
            ocp_cred=OCP_CRED,
        )
    # Log/error text stays in cores for both whole and fractional remainings.
    assert _format_cpu_millicores(3000) == "3"
    assert _format_cpu_millicores(1015090) == "1015.09"


@patch("compute.openshift.get_k8s_clients")
def test_ensure_namespace_quota_storage_class_and_shortfalls(mock_clients):
    """RDU3-shaped ACRQ: class storage key, ignore other SC / ephemeral 0."""
    used = 14993193959822
    hard = "15Ti"
    remaining = _quantity_to_bytes(hard) - used
    core = MagicMock()
    core.list_namespaced_resource_quota.return_value = MagicMock(items=[])
    custom = MagicMock()
    custom.list_namespaced_custom_object.return_value = {
        "items": [
            {
                "metadata": {"name": "ceph-sys-test--general"},
                "status": {
                    "total": {
                        "hard": {
                            "persistentvolumeclaims": "1200",
                            "aws-ebs.storageclass.storage.k8s.io/requests.storage": (
                                "500Gi"
                            ),
                            "rh-restricted-nfs.storageclass.storage.k8s.io/"
                            "requests.storage": hard,
                            "limits.ephemeral-storage": "0",
                            "requests.cpu": "4",
                            "requests.memory": "8Gi",
                        },
                        "used": {
                            "persistentvolumeclaims": "561",
                            "rh-restricted-nfs.storageclass.storage.k8s.io/"
                            "requests.storage": str(used),
                            "limits.ephemeral-storage": "0",
                            "requests.cpu": "3",
                            "requests.memory": "7Gi",
                        },
                    }
                },
            }
        ]
    }
    mock_clients.return_value = (custom, core)

    # Under remaining storage, absent limits.* skipped — must pass.
    ensure_namespace_quota(
        "ceph-sys-test--runtime-int",
        pvc_needed=10,
        ocp_cred=OCP_CRED,
        storage_needed_bytes=remaining - _quantity_to_bytes("1Gi"),
        cpu_needed_millicores=500,
        memory_needed_bytes=_quantity_to_bytes("512Mi"),
    )

    with pytest.raises(NodeError, match="Insufficient quota") as exc:
        ensure_namespace_quota(
            "ceph-sys-test--runtime-int",
            pvc_needed=700,
            ocp_cred=OCP_CRED,
            storage_needed_bytes=remaining + _quantity_to_bytes("1Gi"),
            cpu_needed_millicores=2000,
            memory_needed_bytes=_quantity_to_bytes("2Gi"),
        )
    msg = str(exc.value)
    assert "PVC count" in msg
    assert "storage" in msg
    assert "rh-restricted-nfs.storageclass.storage.k8s.io/requests.storage" in msg
    assert "requests.cpu" in msg
    assert "requests.memory" in msg


@patch("compute.openshift.get_k8s_clients")
def test_ensure_namespace_quota_skips_terminating_scope(mock_clients):
    """Terminating-only ACRQ must not gate NotTerminating virt-launcher pods."""
    core = MagicMock()
    core.list_namespaced_resource_quota.return_value = MagicMock(items=[])
    custom = MagicMock()
    custom.list_namespaced_custom_object.return_value = {
        "items": [
            {
                "metadata": {"name": "ceph-jenkins--general"},
                "spec": {"quota": {"scopes": []}},
                "status": {
                    "total": {
                        "hard": {
                            "persistentvolumeclaims": "1200",
                            "rh-restricted-nfs.storageclass.storage.k8s.io/"
                            "requests.storage": "22Ti",
                        },
                        "used": {
                            "persistentvolumeclaims": "99",
                            "rh-restricted-nfs.storageclass.storage.k8s.io/"
                            "requests.storage": "5000Gi",
                        },
                    }
                },
            },
            {
                "metadata": {"name": "ceph-jenkins--terminating"},
                "spec": {"quota": {"scopes": ["Terminating"]}},
                "status": {
                    "total": {
                        "hard": {
                            "requests.cpu": "40",
                            "requests.memory": "24Gi",
                            "limits.cpu": "40",
                            "limits.memory": "24Gi",
                        },
                        "used": {
                            "requests.cpu": "32",
                            "requests.memory": "16Gi",
                            "limits.cpu": "8",
                            "limits.memory": "8Gi",
                        },
                    }
                },
            },
            {
                "metadata": {"name": "ceph-jenkins--notterminating"},
                "spec": {"quota": {"scopes": ["NotTerminating"]}},
                "status": {
                    "total": {
                        "hard": {
                            "requests.cpu": "1100",
                            "requests.memory": "1700Gi",
                            "limits.cpu": "1100",
                            "limits.memory": "1700Gi",
                        },
                        "used": {
                            "requests.cpu": "85",
                            "requests.memory": "356Gi",
                            "limits.cpu": "89",
                            "limits.memory": "415Gi",
                        },
                    }
                },
            },
        ]
    }
    mock_clients.return_value = (custom, core)

    # Would fail if terminating (8Gi remaining requests.memory) were considered.
    ensure_namespace_quota(
        "ceph-jenkins--runtime-int",
        pvc_needed=14,
        ocp_cred=OCP_CRED,
        storage_needed_bytes=_quantity_to_bytes("250Gi"),
        cpu_needed_millicores=3000,
        memory_needed_bytes=_quantity_to_bytes("10Gi"),
    )
