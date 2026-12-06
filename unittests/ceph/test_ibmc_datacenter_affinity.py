"""Datacenter affinity for the ibmc provisioner.

Nodes carrying a `location` that matches a datacenter of the target VPC must
be placed in that zone and attached to one of the zone's subnets, picked from
the VPC conf's `subnet_catalog` (falling back to the `networks` mapping).
Nodes without a `location` keep the historical single-zone placement of the
run. These tests mock the IBM SDK so no network access is needed.
"""

from unittest.mock import MagicMock, patch

import pytest

from ceph.utils import (
    create_ibmc_ceph_nodes,
    get_ibmc_datacenter_subnets,
    process_ibmc_custom_config,
)
from compute.exceptions import NodeError

# Platform dict as produced by process_ibmc_custom_config() for
# conf/ibmc/vpc-scale-tokyo.yaml after the single-datacenter collapse.
PLATFORM = {
    "datacenters": "jp-tok-1",
    "networks": "sn-jp-tok-1-rack-1-ceph",
    "available_datacenters": ["jp-tok-1", "jp-tok-2", "jp-tok-3"],
    "zone_aliases": {
        "zone-1": "jp-tok-1",
        "zone-2": "jp-tok-2",
        "zone-3": "jp-tok-3",
    },
    "networks_by_datacenter": {
        "jp-tok-1": "sn-jp-tok-1-rack-1-ceph",
        "jp-tok-2": "sn-jp-tok-2-rack-1-ceph",
        "jp-tok-3": "sn-jp-tok-3-rack-1-ceph",
    },
    "subnet_catalog": {
        "jp-tok-1": {
            "ceph": [
                "sn-jp-tok-1-rack-1-ceph",
                "sn-jp-tok-1-rack-2-ceph",
                "sn-jp-tok-1-rack-3-ceph",
            ]
        },
        "jp-tok-2": {
            "ceph": [
                "sn-jp-tok-2-rack-1-ceph",
                "sn-jp-tok-2-rack-2-ceph",
                "sn-jp-tok-2-rack-3-ceph",
            ]
        },
        "jp-tok-3": {
            "ceph": [
                "sn-jp-tok-3-rack-1-ceph",
                "sn-jp-tok-3-rack-2-ceph",
                "sn-jp-tok-3-rack-3-ceph",
            ]
        },
    },
    "service_url": "https://jp-tok.iaas.cloud.ibm.com/v1",
    "vpc_name": "vpc-scale-tokyo",
    "dns_zone_name": "qe.ceph.lab",
    "private_key": "ci-user-rsa-fips",
    "profile": "bx2-2x8",
    "security_group": "sg-scale-tokyo",
}

INVENTORY = {
    "instance": {
        "setup": {},
        "create": {
            "image-name": "rhel-98-server-amd64-kvm",
            "network_name": "unused",
            "private_key": "unused",
            "group_access": "unused",
            "profile": "bx2-2x8",
        },
    }
}

IBM_CREDS = {
    "globals": {
        "ibm-credentials": {
            "access-key": "key",
            "service-url": "https://jp-tok.iaas.cloud.ibm.com/v1",
            "resource_group_id": "rg-1",
            "dns_svc_id": "dns-1",
        }
    }
}


class TestProcessIbmcCustomConfig:
    @patch("ceph.utils.random.choice", return_value="jp-tok-2")
    def test_preserves_zone_topology(self, _choice):
        """The collapsed single-zone keys stay, full topology is added."""
        platform = process_ibmc_custom_config(["ibmc_vpc=vpc-scale-tokyo"])

        # historical contract: one datacenter and one network for the run
        assert platform["datacenters"] == "jp-tok-2"
        assert platform["networks"] == "sn-jp-tok-2-rack-1-ceph"

        # full topology for datacenter-affinity placement
        assert platform["available_datacenters"] == [
            "jp-tok-1",
            "jp-tok-2",
            "jp-tok-3",
        ]
        assert platform["networks_by_datacenter"] == {
            "jp-tok-1": "sn-jp-tok-1-rack-1-ceph",
            "jp-tok-2": "sn-jp-tok-2-rack-1-ceph",
            "jp-tok-3": "sn-jp-tok-3-rack-1-ceph",
        }
        # the catalog passes through untouched
        assert len(platform["subnet_catalog"]["jp-tok-3"]["ceph"]) == 3
        # canonical zone labels resolve to the VPC's datacenters
        assert platform["zone_aliases"] == {
            "zone-1": "jp-tok-1",
            "zone-2": "jp-tok-2",
            "zone-3": "jp-tok-3",
        }


class TestGetIbmcDatacenterSubnets:
    def test_catalog_racks_preferred(self):
        subnets = get_ibmc_datacenter_subnets(PLATFORM, "jp-tok-2")
        assert subnets == [
            "sn-jp-tok-2-rack-1-ceph",
            "sn-jp-tok-2-rack-2-ceph",
            "sn-jp-tok-2-rack-3-ceph",
        ]

    def test_networks_fallback_without_catalog(self):
        platform = {k: v for k, v in PLATFORM.items() if k != "subnet_catalog"}
        assert get_ibmc_datacenter_subnets(platform, "jp-tok-3") == [
            "sn-jp-tok-3-rack-1-ceph"
        ]

    def test_unknown_datacenter(self):
        assert get_ibmc_datacenter_subnets(PLATFORM, "us-east-1") == []


class _FakeParallel:
    """Capture the provisioner spawns instead of creating VMs."""

    def __init__(self):
        self.spawned = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def spawn(self, fn, node, ceph_nodes, **params):
        self.spawned.append((node, params))
        # mimic setup_vm_node_ibm registering the node
        ceph_nodes[node] = params


def _cluster_conf(nodes):
    return {"ceph-cluster": dict({"name": "ceph"}, **nodes)}


def _create_nodes(nodes):
    """Run create_ibmc_ceph_nodes against the fake platform."""
    parallel = _FakeParallel()
    with patch("ceph.utils.process_ibmc_custom_config", return_value=PLATFORM):
        with patch("ceph.utils.parallel", return_value=parallel):
            with patch("ceph.utils.sleep"):
                ceph_nodes = create_ibmc_ceph_nodes(
                    _cluster_conf(nodes), INVENTORY, IBM_CREDS, "run-1"
                )
    return ceph_nodes


class TestCreateIbmcCephNodesAffinity:
    def test_affinity_placement_and_rack_round_robin(self):
        """Nodes land in their zone; subnets rotate across the catalog racks."""
        ceph_nodes = _create_nodes(
            {
                "node1": {"role": ["mon", "mgr"]},  # no location -> default zone
                "node2": {"role": ["osd"], "location": "jp-tok-2"},
                "node3": {"role": ["osd"], "location": "jp-tok-3"},
                "node4": {"role": ["osd"], "location": "jp-tok-2"},
                "node5": {"role": ["client"]},  # no location -> default zone
            }
        )

        # historical single-zone placement for nodes without a location
        for node in ("node1", "node5"):
            assert ceph_nodes[node]["zone_id_model_name"] == "jp-tok-1"
            assert ceph_nodes[node]["network_name"] == "sn-jp-tok-1-rack-1-ceph"

        # affinity: zone follows the location, subnet follows the catalog,
        # rotating across racks by node position (node2 idx1, node3 idx2,
        # node4 idx3 -> wraps back to rack-1)
        assert ceph_nodes["node2"]["zone_id_model_name"] == "jp-tok-2"
        assert ceph_nodes["node2"]["network_name"] == "sn-jp-tok-2-rack-2-ceph"
        assert ceph_nodes["node3"]["zone_id_model_name"] == "jp-tok-3"
        assert ceph_nodes["node3"]["network_name"] == "sn-jp-tok-3-rack-3-ceph"
        assert ceph_nodes["node4"]["zone_id_model_name"] == "jp-tok-2"
        assert ceph_nodes["node4"]["network_name"] == "sn-jp-tok-2-rack-1-ceph"

    def test_unknown_location_fails_fast(self):
        """A location outside the VPC datacenters must not silently default."""
        with pytest.raises(NodeError, match="jp-tok-9"):
            _create_nodes(
                {
                    "node1": {"role": ["mon"], "location": "jp-tok-1"},
                    "node2": {"role": ["osd"], "location": "jp-tok-9"},
                }
            )

    def test_per_cloud_location_resolves_via_zone_aliases(self):
        """`location: {ibmc: zone-N}` places per the VPC's zone_aliases."""
        ceph_nodes = _create_nodes(
            {
                "node1": {"role": ["mon"]},  # no location -> default zone
                "node2": {"role": ["osd"], "location": {"ibmc": "zone-2"}},
                "node3": {"role": ["client"], "location": {"ibmc": "zone-3"}},
            }
        )

        # the canonical label is kept as node metadata (tests can query it
        # environment-agnostically) while placement uses the mapped datacenter
        assert ceph_nodes["node2"]["location"] == "zone-2"
        assert ceph_nodes["node2"]["zone_id_model_name"] == "jp-tok-2"
        assert ceph_nodes["node2"]["network_name"] == "sn-jp-tok-2-rack-2-ceph"
        assert ceph_nodes["node3"]["location"] == "zone-3"
        assert ceph_nodes["node3"]["zone_id_model_name"] == "jp-tok-3"
        assert ceph_nodes["node3"]["network_name"] == "sn-jp-tok-3-rack-3-ceph"

    def test_per_cloud_location_without_ibmc_key(self):
        """A location mapping for other clouds only must not place on ibmc."""
        ceph_nodes = _create_nodes(
            {
                "node1": {"role": ["mon"], "location": {"openstack": "dc-a"}},
                "node2": {"role": ["client"]},
            }
        )
        # no ibmc placement information: default zone, no location metadata
        for node in ("node1", "node2"):
            assert ceph_nodes[node]["zone_id_model_name"] == "jp-tok-1"
            assert ceph_nodes[node]["network_name"] == "sn-jp-tok-1-rack-1-ceph"
        assert ceph_nodes["node1"]["location"] is None

    def test_unknown_zone_alias_fails_fast(self):
        """An alias the VPC conf does not define must not silently default."""
        with pytest.raises(NodeError, match="zone-9"):
            _create_nodes(
                {
                    "node1": {"role": ["mon"], "location": {"ibmc": "zone-1"}},
                    "node2": {"role": ["osd"], "location": {"ibmc": "zone-9"}},
                }
            )

    def test_location_without_subnet_fails_fast(self):
        """A known datacenter without any subnet must not silently default."""
        platform = dict(PLATFORM, networks_by_datacenter={}, subnet_catalog={})
        with patch("ceph.utils.process_ibmc_custom_config", return_value=platform):
            with patch("ceph.utils.parallel", return_value=_FakeParallel()):
                with patch("ceph.utils.sleep"):
                    with pytest.raises(NodeError, match="No subnet found"):
                        create_ibmc_ceph_nodes(
                            _cluster_conf(
                                {"node1": {"role": ["osd"], "location": "jp-tok-2"}}
                            ),
                            INVENTORY,
                            IBM_CREDS,
                            "run-1",
                        )


class TestCreateIbmcCephNodesFlavor:
    def test_plain_flavor_overrides_run_wide_profile(self):
        """`flavor: <profile>` sizes the node instead of the VPC default."""
        ceph_nodes = _create_nodes(
            {
                "node1": {"role": ["mon"], "flavor": "bx2-16x64"},
                "node2": {"role": ["osd"]},
            }
        )
        assert ceph_nodes["node1"]["profile"] == "bx2-16x64"
        # nodes without a flavor keep the run-wide profile
        assert ceph_nodes["node2"]["profile"] == "bx2-2x8"

    def test_per_cloud_flavor_resolves_ibmc_key(self):
        """`flavor: {ibmc: ...}` keeps the cluster conf environment-agnostic."""
        ceph_nodes = _create_nodes(
            {
                "node1": {
                    "role": ["mon"],
                    "flavor": {"ibmc": "bx2-16x64", "openstack": "m1.large"},
                },
                "node2": {"role": ["client"], "flavor": {"ibmc": "bx2-8x32"}},
            }
        )
        assert ceph_nodes["node1"]["profile"] == "bx2-16x64"
        assert ceph_nodes["node2"]["profile"] == "bx2-8x32"

    def test_flavor_for_other_cloud_falls_back(self):
        """A flavor mapping without an ibmc key must not size the node."""
        ceph_nodes = _create_nodes(
            {"node1": {"role": ["mon"], "flavor": {"openstack": "m1.large"}}}
        )
        assert ceph_nodes["node1"]["profile"] == "bx2-2x8"

    def test_cli_profile_wins_over_node_flavor(self):
        """--custom-config ibmc_profile stays the highest precedence."""
        platform = dict(PLATFORM, profile="cx2-4x8", profile_from_cli=True)
        parallel = _FakeParallel()
        with patch("ceph.utils.process_ibmc_custom_config", return_value=platform):
            with patch("ceph.utils.parallel", return_value=parallel):
                with patch("ceph.utils.sleep"):
                    ceph_nodes = create_ibmc_ceph_nodes(
                        _cluster_conf(
                            {"node1": {"role": ["mon"], "flavor": "bx2-16x64"}}
                        ),
                        INVENTORY,
                        IBM_CREDS,
                        "run-1",
                    )
        assert ceph_nodes["node1"]["profile"] == "cx2-4x8"


def _collection(name, items):
    """A mocked SDK collection response: first page with the given items."""
    result = {"first": {"href": f"https://jp-tok.iaas.cloud.ibm.com/v1/{name}?a=b"}}
    result[name] = items
    response = MagicMock()
    response.get_result.return_value = result
    return response


class TestIbmVpcZoneSubnetGuard:
    def _vm(self):
        with patch("compute.ibm_vpc.get_ibm_service"), patch(
            "compute.ibm_vpc.get_dns_service"
        ):
            from compute.ibm_vpc import CephVMNodeIBM

            return CephVMNodeIBM(os_cred_ibm={"accesskey": "k", "service_url": "u"})

    def _create(self, vm, zone_id_model_name):
        vm.create(
            node_name="node1",
            image_name="rhel-98-server-amd64-kvm",
            network_name="sn-jp-tok-1-rack-1-ceph",
            private_key="ci-user-rsa-fips",
            vpc_name="vpc-scale-tokyo",
            profile="bx2-2x8",
            group_access="sg-scale-tokyo",
            zone_name="qe.ceph.lab",
            zone_id_model_name=zone_id_model_name,
            resource_group_id="rg-1",
            dns_svc_id="dns-1",
        )

    def test_subnet_zone_mismatch_fails_fast(self):
        """A subnet from another zone must raise, not reach the VPC API."""
        vm = self._vm()
        vm.service = MagicMock()
        vm.service.list_vpcs.return_value = _collection(
            "vpcs", [{"name": "vpc-scale-tokyo", "id": "vpc-1"}]
        )
        vm.service.list_subnets.return_value = _collection(
            "subnets",
            [
                {
                    "name": "sn-jp-tok-1-rack-1-ceph",
                    "id": "sub-1",
                    "ipv4_cidr_block": "10.0.0.0/24",
                    "zone": {"name": "jp-tok-1"},
                }
            ],
        )

        with pytest.raises(NodeError, match="jp-tok-1.*jp-tok-2"):
            self._create(vm, zone_id_model_name="jp-tok-2")

        vm.service.create_instance.assert_not_called()

    def test_matching_zone_proceeds(self):
        """A consistent placement reaches create_instance with both ids."""
        vm = self._vm()
        vm.service = MagicMock()
        vm.service.list_vpcs.return_value = _collection(
            "vpcs", [{"name": "vpc-scale-tokyo", "id": "vpc-1"}]
        )
        vm.service.list_subnets.return_value = _collection(
            "subnets",
            [
                {
                    "name": "sn-jp-tok-1-rack-1-ceph",
                    "id": "sub-1",
                    "ipv4_cidr_block": "10.0.0.0/24",
                    "zone": {"name": "jp-tok-1"},
                }
            ],
        )
        vm.service.list_security_groups.return_value = _collection(
            "security_groups", [{"name": "sg-scale-tokyo", "id": "sg-1"}]
        )
        vm.service.list_images.return_value = _collection(
            "images", [{"name": "rhel-98-server-amd64-kvm", "id": "img-1"}]
        )
        vm.service.list_keys.return_value = _collection(
            "keys", [{"name": "ci-user-rsa-fips", "id": "key-1"}]
        )
        vm.service.create_instance.return_value = MagicMock()
        vm.service.create_instance.return_value.get_result.return_value = {
            "id": "vsi-1"
        }
        vm.service.get_instance.return_value = MagicMock()
        vm.service.get_instance.return_value.get_result.return_value = {
            "id": "vsi-1",
            "name": "node1",
            "primary_network_interface": {"primary_ip": {"address": "10.0.0.5"}},
        }
        vm._wait_until_vm_state = MagicMock()
        vm._add_dns_records = MagicMock()

        self._create(vm, zone_id_model_name="jp-tok-1")

        prototype = vm.service.create_instance.call_args[0][0]
        assert prototype["zone"] == {"name": "jp-tok-1"}
        assert prototype["primary_network_interface"]["subnet"] == {"id": "sub-1"}
