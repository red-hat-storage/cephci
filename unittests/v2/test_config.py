"""Unit tests for v2 configuration loading, validation, and expansion."""

import string

import pytest
import yaml

from v2.compute import parse_quantity
from v2.config import (
    expand_sut,
    generate_run_id,
    inject_ssh_pubkey,
    sanitize_name,
)
from v2.exceptions import ConfigError

RUN_ID = "ab12cd34"

IBM_PROFILE = {
    "provider": "cloud-ibm",
    "api-endpoint": "https://eu-de.iaas.cloud.ibm.com/v1",
    "vpc-name": "vpc-example",
    "ssh-key": "ci-user-rsa-fips",
    "dns": {"zone": "qe.ceph.lab"},
    "datacenters": {"zone-1": "eu-de-1", "zone-2": "eu-de-2", "zone-3": "eu-de-3"},
    "networks": {
        "zone-1": {
            "default": "sn-1",
            "cluster": "sn-ceph-1",
            "virtual": "sn-daemon-1",
        },
        "zone-2": {"default": "sn-2", "cluster": "sn-ceph-2"},
        "zone-3": {"default": "sn-3", "cluster": "sn-ceph-3"},
    },
    "vm": {
        "profile": "bx2-2x8",
        "userData": {"default": "#cloud-config\nusers:\n  - name: cephuser\n"},
    },
    "images": {
        "default": "rhel-102-server-amd64-kvm",
        "rhel-98": "rhel-98-server-amd64-kvm",
        "rhel-102": "rhel-102-server-amd64-kvm",
    },
}

OCP_PROFILE = {
    "provider": "openshift-rh",
    "namespace": "cephci-v2",
    "networks": {"default": "default", "cluster": "ceph-net/ceph-cluster"},
    "vm": {"profile": "o1.large"},
    "images": {"default": "datasource://rhel9", "rhel-98": "datasource://rhel98"},
}


class TestParseQuantity:
    def test_bare_number(self):
        assert parse_quantity(100) == 100
        assert parse_quantity("30") == 30

    def test_binary_suffixes(self):
        assert parse_quantity("100Gi") == 100
        assert parse_quantity("1Ti") == 1024
        assert parse_quantity("2048Mi") == 2

    def test_decimal_suffix_rounds_up(self):
        assert parse_quantity("100G") == 94  # 100 * 1e9 / 2**30 = 93.13
        assert parse_quantity("1T") == 932

    def test_invalid(self):
        for bad in ("abc", "", None, "5K", "5Mi x", True, -1):
            with pytest.raises(ConfigError):
                parse_quantity(bad)


class TestGenerateRunId:
    def test_format(self):
        run_id = generate_run_id()
        assert len(run_id) == 8
        assert all(c in string.ascii_lowercase + string.digits for c in run_id)

    def test_collision_regenerates(self, tmp_path, monkeypatch):
        # First draw collides with an existing run dir; second must not.
        values = iter(["collide1", "fresh012"])

        def fake_choices(alphabet, k):
            return list(next(values))

        monkeypatch.setattr("v2.config.random.choices", fake_choices)
        (tmp_path / "collide1").mkdir()
        assert generate_run_id(tmp_path) == "fresh012"


class TestSanitizeName:
    def test_sanitize(self):
        assert sanitize_name("Mon_Mgr") == "mon-mgr"
        assert sanitize_name("node.1") == "node-1"
        assert sanitize_name("UPPER") == "upper"


class TestInjectSSHPubkey:
    USERDATA = """#cloud-config
users:
  - name: cephuser
    sudo: ALL=(root) NOPASSWD:ALL
  - name: root
"""

    def test_injects_for_cephuser_and_root(self):
        result = inject_ssh_pubkey(self.USERDATA, "ssh-rsa AAAA test")
        doc = yaml.safe_load(result)
        keys = {
            u["name"]: u.get("ssh-authorized-keys") for u in doc["users"]
        }
        assert keys["cephuser"] == ["ssh-rsa AAAA test"]
        assert keys["root"] == ["ssh-rsa AAAA test"]

    def test_no_duplicate(self):
        once = inject_ssh_pubkey(self.USERDATA, "ssh-rsa AAAA test")
        twice = inject_ssh_pubkey(once, "ssh-rsa AAAA test")
        assert once == twice

    def test_no_users_section_unchanged(self):
        userdata = "#cloud-config\npackages: [lvm2]\n"
        assert inject_ssh_pubkey(userdata, "ssh-rsa AAAA test") == userdata

    def test_unparseable_unchanged(self):
        userdata = "::::not yaml[\n"
        assert inject_ssh_pubkey(userdata, "ssh-rsa AAAA test") == userdata

    def test_empty_key_unchanged(self):
        assert inject_ssh_pubkey(self.USERDATA, "") == self.USERDATA


class TestExpandSutIBM:
    def sut(self):
        return {
            "ceph": [
                {
                    "name": "ceph",
                    "placement": {"cloud-ibm": "zone-1"},
                    "nodes": [
                        {
                            "name": "osds",
                            "count": 4,
                            "role": ["osd"],
                            "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                            "storage": {
                                "boot": {"size": "100Gi"},
                                "data": {"size": "30Gi", "count": 6},
                            },
                        },
                        {
                            "name": "mon-mgr",
                            "count": 3,
                            "role": ["mon", "mgr"],
                            "placement": {"cloud-ibm": "zone-2"},
                            "compute": {"flavor": {"cloud-ibm": "bx2-2x16"}},
                        },
                    ],
                }
            ],
            "clients": [
                {
                    "name": "rhel9clients",
                    "count": 3,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                    "image": "rhel-98",
                }
            ],
        }

    def test_naming_with_cluster(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        names = [s.name for s in specs if s.node_group == "osds"]
        assert names == [
            f"{RUN_ID}-ceph-osds-00",
            f"{RUN_ID}-ceph-osds-01",
            f"{RUN_ID}-ceph-osds-02",
            f"{RUN_ID}-ceph-osds-03",
        ]
        flat = [s.name for s in specs if s.node_group == "rhel9clients"]
        assert flat == [
            f"{RUN_ID}-rhel9clients-00",
            f"{RUN_ID}-rhel9clients-01",
            f"{RUN_ID}-rhel9clients-02",
        ]

    def test_explicit_and_cluster_placement(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        osds = [s for s in specs if s.node_group == "osds"]
        assert all(s.zone == "eu-de-1" for s in osds)  # cluster default
        mons = [s for s in specs if s.node_group == "mon-mgr"]
        assert all(s.zone == "eu-de-2" for s in mons)  # node group override

    def test_spread_placement(self):
        sut = {
            "clients": [
                {
                    "name": "spread",
                    "count": 4,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                }
            ]
        }
        specs = expand_sut(sut, IBM_PROFILE, RUN_ID)
        # Round-robin over the profile's datacenters; 4 VMs over 3 zones
        assert [s.zone for s in specs] == [
            "eu-de-1",
            "eu-de-2",
            "eu-de-3",
            "eu-de-1",
        ]

    def test_image_precedence(self):
        # SUT node group image wins over CLI
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID, cli_image="rhel-102")
        clients = [s for s in specs if s.node_group == "rhel9clients"]
        assert all(s.image == "rhel-98-server-amd64-kvm" for s in clients)
        # Groups without a pinned image fall back to CLI
        osds = [s for s in specs if s.node_group == "osds"]
        assert all(s.image == "rhel-102-server-amd64-kvm" for s in osds)

    def test_image_fallback_to_profile_default(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        osds = [s for s in specs if s.node_group == "osds"]
        assert all(s.image == "rhel-102-server-amd64-kvm" for s in osds)

    def test_storage_resolution(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        osd = next(s for s in specs if s.node_group == "osds")
        assert osd.storage.boot_size == "100Gi"
        assert osd.storage.data_count == 6
        assert osd.storage.data_size == "30Gi"
        mon = next(s for s in specs if s.node_group == "mon-mgr")
        assert mon.storage.boot_size is None
        assert mon.storage.data_count == 0

    def test_userdata_from_profile(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        assert "cephuser" in specs[0].userdata

    def test_userdata_ssh_injection(self):
        specs = expand_sut(
            self.sut(), IBM_PROFILE, RUN_ID, ssh_pubkey="ssh-rsa AAAA test"
        )
        doc = yaml.safe_load(specs[0].userdata)
        keys = {u["name"]: u.get("ssh-authorized-keys") for u in doc["users"]}
        assert keys["cephuser"] == ["ssh-rsa AAAA test"]

    def test_networks_default_role(self):
        specs = expand_sut(self.sut(), IBM_PROFILE, RUN_ID)
        osd = next(s for s in specs if s.node_group == "osds")
        assert osd.networks == ["sn-1"]  # zone-1 default network

    def test_multi_network_resolution(self):
        sut = {
            "clients": [
                {
                    "name": "ces",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": "cx2-4x16"}},
                    "placement": {"cloud-ibm": "zone-1"},
                    "networks": {"cloud-ibm": ["default", "virtual"]},
                }
            ]
        }
        specs = expand_sut(sut, IBM_PROFILE, RUN_ID)
        assert specs[0].networks == ["sn-1", "sn-daemon-1"]

    def test_unknown_zone_raises(self):
        sut = {
            "clients": [
                {
                    "name": "x",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                    "placement": {"cloud-ibm": "zone-9"},
                }
            ]
        }
        with pytest.raises(ConfigError, match="placement"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_unknown_image_raises(self):
        sut = {
            "clients": [
                {
                    "name": "x",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                    "image": "rhel-42",
                }
            ]
        }
        with pytest.raises(ConfigError, match="image"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_unknown_network_role_raises(self):
        sut = {
            "clients": [
                {
                    "name": "x",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                    "networks": {"cloud-ibm": ["bogus"]},
                }
            ]
        }
        with pytest.raises(ConfigError, match="network role"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_ibm_inline_cpu_ram_raises(self):
        sut = {
            "clients": [
                {
                    "name": "x",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": {"cpu": 2, "ram": "8Gi"}}},
                }
            ]
        }
        with pytest.raises(ConfigError, match="instance profile"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_flavor_fallback_to_vm_profile(self):
        sut = {
            "clients": [{"name": "x", "count": 1, "compute": {"flavor": {}}}]
        }
        specs = expand_sut(sut, IBM_PROFILE, RUN_ID)
        assert specs[0].flavor.name == "bx2-2x8"

    def test_duplicate_names_raise(self):
        sut = {
            "clients": [
                {"name": "dup", "count": 1, "compute": {"flavor": {"cloud-ibm": "x"}}},
                {"name": "dup", "count": 1, "compute": {"flavor": {"cloud-ibm": "x"}}},
            ]
        }
        with pytest.raises(ConfigError, match="duplicate"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_data_volume_without_size_raises(self):
        sut = {
            "clients": [
                {
                    "name": "x",
                    "count": 1,
                    "compute": {"flavor": {"cloud-ibm": "bx2-2x8"}},
                    "storage": {"data": {"count": 2}},
                }
            ]
        }
        with pytest.raises(ConfigError, match="size"):
            expand_sut(sut, IBM_PROFILE, RUN_ID)

    def test_empty_sut_raises(self):
        with pytest.raises(ConfigError):
            expand_sut({"clients": []}, IBM_PROFILE, RUN_ID)


class TestExpandSutOCP:
    def sut(self):
        return {
            "ceph": [
                {
                    "name": "ceph",
                    "nodes": [
                        {
                            "name": "osds",
                            "count": 2,
                            "role": ["osd"],
                            "compute": {
                                "flavor": {
                                    "openshift-rh": {"cpu": 2, "ram": "8Gi"}
                                }
                            },
                            "networks": {"openshift-rh": ["default", "cluster"]},
                        }
                    ],
                }
            ]
        }

    def test_inline_flavor_and_zoneless(self):
        specs = expand_sut(self.sut(), OCP_PROFILE, RUN_ID)
        assert all(s.zone is None for s in specs)
        assert specs[0].flavor.cpu == 2
        assert specs[0].flavor.ram == "8Gi"
        assert specs[0].flavor.name is None

    def test_flat_network_resolution(self):
        specs = expand_sut(self.sut(), OCP_PROFILE, RUN_ID)
        assert specs[0].networks == ["default", "ceph-net/ceph-cluster"]

    def test_instancetype_flavor(self):
        sut = {
            "ceph": [
                {
                    "name": "c",
                    "nodes": [
                        {
                            "name": "mons",
                            "count": 1,
                            "compute": {
                                "flavor": {"openshift-rh": "o1.large"}
                            },
                        }
                    ],
                }
            ]
        }
        specs = expand_sut(sut, OCP_PROFILE, RUN_ID)
        assert specs[0].flavor.name == "o1.large"

    def test_missing_flavor_raises_without_default(self):
        profile = dict(OCP_PROFILE)
        profile["vm"] = {}
        sut = {
            "clients": [{"name": "x", "count": 1, "compute": {"flavor": {}}}]
        }
        with pytest.raises(ConfigError, match="flavor"):
            expand_sut(sut, profile, RUN_ID)
