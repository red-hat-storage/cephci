import copy
import importlib.util
import os
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
import yaml

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(__file__)))


@pytest.fixture(scope="module")
def deploy():
    spec = importlib.util.spec_from_file_location(
        "run_deploy", os.path.join(REPO_ROOT, "run-deploy.py")
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _args(tmp_path, **overrides):
    conf = tmp_path / "conf.yaml"
    inventory = tmp_path / "inventory.yaml"
    cred = tmp_path / "cred.yaml"
    for path in (conf, inventory, cred):
        path.write_text("{}")

    args = {
        "--cluster-conf": str(conf),
        "--inventory": str(inventory),
        "--cloud": "ibmc",
        "--cloud-cred": str(cred),
        "--instances-name": "my.vms",
        "--store-file": str(tmp_path / "state" / "cluster.pkl"),
        "--image": None,
        "--custom-config": [],
    }
    args.update(overrides)
    return args


class TestDocopt:
    def test_doc_contains_new_options_and_store_file(self, deploy):
        assert "--ceph-conf <file>" in deploy.doc
        assert "--release <version>" in deploy.doc
        assert "--product <name>" in deploy.doc
        assert "generated cluster-conf YAML" in deploy.doc
        assert "--cloud baremetal" in deploy.doc

    def test_doc_is_parsable_by_docopt(self, deploy):
        from docopt import docopt

        parsed = docopt(
            deploy.doc,
            argv=[
                "--cluster-conf",
                "c.yaml",
                "--store-file",
                "s.yaml",
                "--cloud",
                "ocpvirt",
                "--inventory",
                "i.yaml",
                "--instances-name",
                "name",
                "--ceph-conf",
                "ceph.yaml",
                "--release",
                "9.2",
                "--product",
                "redhat",
            ],
        )
        assert parsed["--cluster-conf"] == "c.yaml"
        assert parsed["--ceph-conf"] == "ceph.yaml"
        assert parsed["--release"] == "9.2"
        assert parsed["--product"] == "redhat"


class TestValidateInputs:
    def test_valid_inputs_provision_only(self, deploy, tmp_path):
        result = deploy.validate_inputs(_args(tmp_path))

        assert result["cloud_type"] == "ibmc"
        assert result["instances_name"] == "my-vms"
        assert result["deploy"] is False
        assert result["ceph_conf"] is None
        assert result["release"] is None
        assert result["product"] is None

    def test_valid_inputs_deploy_default_product(self, deploy, tmp_path):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        args = _args(
            tmp_path,
            **{"--ceph-conf": str(ceph_conf), "--release": "9.1"},
        )
        result = deploy.validate_inputs(args)

        assert result["deploy"] is True
        assert result["ceph_conf"] == str(ceph_conf)
        assert result["release"] == "9.1"
        assert result["product"] == "redhat"

    def test_valid_inputs_deploy_explicit_product(self, deploy, tmp_path):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        args = _args(
            tmp_path,
            **{
                "--ceph-conf": str(ceph_conf),
                "--release": "9.1",
                "--product": "ibm",
            },
        )
        result = deploy.validate_inputs(args)

        assert result["deploy"] is True
        assert result["ceph_conf"] == str(ceph_conf)
        assert result["release"] == "9.1"
        assert result["product"] == "ibm"

    @pytest.mark.parametrize("comm_rel", ["reef", "squid", "tentacle"])
    def test_valid_inputs_deploy_community(self, deploy, tmp_path, comm_rel):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        args = _args(
            tmp_path,
            **{
                "--ceph-conf": str(ceph_conf),
                "--release": comm_rel,
                "--product": "community",
            },
        )
        result = deploy.validate_inputs(args)

        assert result["deploy"] is True
        assert result["release"] == comm_rel
        assert result["product"] == "community"

    @pytest.mark.parametrize(
        "extra",
        [
            {"--release": "9.1"},
            {"--product": "ibm"},
            {"--release": "9.1", "--product": "ibm"},
        ],
    )
    def test_release_or_product_without_ceph_conf(self, deploy, tmp_path, extra):
        with pytest.raises(
            ValueError,
            match="--release and --product can only be used with --ceph-conf",
        ):
            deploy.validate_inputs(_args(tmp_path, **extra))

    def test_ceph_conf_without_release(self, deploy, tmp_path):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        with pytest.raises(
            ValueError,
            match="--release is required when --ceph-conf is specified",
        ):
            deploy.validate_inputs(_args(tmp_path, **{"--ceph-conf": str(ceph_conf)}))

    def test_missing_ceph_conf_path(self, deploy, tmp_path):
        with pytest.raises(
            ValueError,
            match="The file provided to --ceph-conf does not exist or is not readable",
        ):
            deploy.validate_inputs(
                _args(
                    tmp_path,
                    **{
                        "--ceph-conf": str(tmp_path / "no_such_file.yaml"),
                        "--release": "9.1",
                    },
                )
            )

    def test_unreadable_ceph_conf_path(self, deploy, tmp_path):
        ceph_conf = tmp_path / "unreadable_ceph_conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        ceph_conf.chmod(0)
        try:
            with pytest.raises(
                ValueError,
                match="The file provided to --ceph-conf does not exist or is not readable",
            ):
                deploy.validate_inputs(
                    _args(
                        tmp_path,
                        **{"--ceph-conf": str(ceph_conf), "--release": "9.1"},
                    )
                )
        finally:
            ceph_conf.chmod(0o644)

    def test_unsupported_product(self, deploy, tmp_path):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        with pytest.raises(ValueError, match="Unsupported product 'unknown'"):
            deploy.validate_inputs(
                _args(
                    tmp_path,
                    **{
                        "--ceph-conf": str(ceph_conf),
                        "--release": "9.1",
                        "--product": "unknown",
                    },
                )
            )

    def test_unsupported_community_release(self, deploy, tmp_path):
        ceph_conf = tmp_path / "ceph-conf.yaml"
        ceph_conf.write_text("repo: http://example.com\n")
        with pytest.raises(ValueError, match="Unsupported community release '9.1'"):
            deploy.validate_inputs(
                _args(
                    tmp_path,
                    **{
                        "--ceph-conf": str(ceph_conf),
                        "--release": "9.1",
                        "--product": "community",
                    },
                )
            )

    def test_store_file_same_as_cluster_conf(self, deploy, tmp_path):
        conf = tmp_path / "conf.yaml"
        with pytest.raises(
            ValueError,
            match="--store-file must not resolve to the same file as --cluster-conf",
        ):
            deploy.validate_inputs(
                _args(
                    tmp_path,
                    **{"--cluster-conf": str(conf), "--store-file": str(conf)},
                )
            )

    def test_store_file_same_as_cluster_conf_symlink(self, deploy, tmp_path):
        conf = tmp_path / "conf.yaml"
        link = tmp_path / "conf_symlink.yaml"
        link.symlink_to(conf)
        with pytest.raises(
            ValueError,
            match="--store-file must not resolve to the same file as --cluster-conf",
        ):
            deploy.validate_inputs(
                _args(
                    tmp_path,
                    **{"--cluster-conf": str(conf), "--store-file": str(link)},
                )
            )

    @pytest.mark.parametrize("cloud", ["openstack", "baremetal", "unknown", None])
    def test_unsupported_cloud(self, deploy, tmp_path, cloud):
        with pytest.raises(ValueError, match="Unsupported cloud"):
            deploy.validate_inputs(_args(tmp_path, **{"--cloud": cloud}))

    @pytest.mark.parametrize("option", ["--cluster-conf", "--inventory"])
    def test_missing_input_file(self, deploy, tmp_path, option):
        with pytest.raises(ValueError, match=option):
            deploy.validate_inputs(_args(tmp_path, **{option: "/no/such/file"}))

    @pytest.mark.parametrize("cloud", ["ibmc", "aws", "onecloud"])
    def test_cloud_cred_required(self, deploy, tmp_path, cloud):
        with patch.object(deploy.os.path, "expanduser", side_effect=lambda p: p):
            with patch.object(deploy, "ONECLOUD_DEFAULT_CRED", "/no/such/cred"):
                with pytest.raises(ValueError, match="Cloud credentials"):
                    deploy.validate_inputs(
                        _args(tmp_path, **{"--cloud": cloud, "--cloud-cred": None})
                    )

    def test_onecloud_default_cred(self, deploy, tmp_path):
        default_cred = tmp_path / "osp-cred-ci-2.yaml"
        default_cred.write_text("{}")

        with patch.object(deploy, "ONECLOUD_DEFAULT_CRED", str(default_cred)):
            result = deploy.validate_inputs(
                _args(tmp_path, **{"--cloud": "onecloud", "--cloud-cred": None})
            )

        assert result["cloud_cred_file"] == str(default_cred)

    def test_ocpvirt_requires_namespace(self, deploy, tmp_path):
        with pytest.raises(ValueError, match="ocpvirt_namespace"):
            deploy.validate_inputs(_args(tmp_path, **{"--cloud": "ocpvirt"}))

    def test_ocpvirt_namespace_file_must_exist(self, deploy, tmp_path):
        args = _args(
            tmp_path,
            **{
                "--cloud": "ocpvirt",
                "--custom-config": ["ocpvirt_namespace=no_such_namespace"],
            },
        )
        with pytest.raises(ValueError, match="not found"):
            deploy.validate_inputs(args)

    def test_onecloud_image_must_be_numeric(self, deploy, tmp_path):
        args = _args(tmp_path, **{"--cloud": "onecloud", "--image": "RHEL-9"})
        with pytest.raises(ValueError, match="numeric image id"):
            deploy.validate_inputs(args)


class TestApplyImage:
    def test_image_name_for_non_onecloud(self, deploy):
        inventory = {"instance": {"create": {"image-name": "old"}}}

        deploy.apply_image(inventory, "ibmc", "rhel-96-server-amd64-kvm")

        assert (
            inventory["instance"]["create"]["image-name"] == "rhel-96-server-amd64-kvm"
        )

    def test_image_id_for_onecloud(self, deploy):
        inventory = {"instance": {"create": {"imageID": 1, "image_id": 2}}}

        deploy.apply_image(inventory, "onecloud", "536")

        assert inventory["instance"]["create"] == {"image_id": 536}

    def test_missing_create_section(self, deploy):
        with pytest.raises(RuntimeError, match="create section"):
            deploy.apply_image({"instance": {}}, "aws", "ami-1")


class TestConfigureSshUser:
    def test_authorizes_key_for_cephuser_and_root(self, deploy):
        inventory = {"instance": {"setup": "#cloud-config\nusers:\n  - name: foo\n"}}

        deploy.configure_ssh_user(inventory, "ssh-rsa AAAA test")
        deploy.configure_ssh_user(inventory, "ssh-rsa AAAA test")

        config = yaml.safe_load(inventory["instance"]["setup"])
        users = {user["name"]: user for user in config["users"]}
        assert set(users) == {"foo", "cephuser", "root"}
        assert users["cephuser"]["ssh-authorized-keys"] == ["ssh-rsa AAAA test"]
        assert users["root"]["ssh-authorized-keys"] == ["ssh-rsa AAAA test"]
        assert config["disable_root"] is False

    def test_invalid_cloud_config(self, deploy):
        with pytest.raises(RuntimeError):
            deploy.configure_ssh_user({"instance": {"setup": "a: [b"}}, "key")


class TestPrepareInventories:
    def _cluster_inventory(self, tmp_path):
        path = tmp_path / "cluster-inv.yaml"
        path.write_text(
            yaml.safe_dump({"instance": {"create": {"image-name": "old"}, "setup": ""}})
        )
        return str(path)

    def test_cluster_inventory_copy_written(self, deploy, tmp_path):
        run_dir = tmp_path / "run"
        run_dir.mkdir()
        cluster_inv = self._cluster_inventory(tmp_path)
        conf = {
            "globals": [{"ceph-cluster": {"name": "ceph", "inventory": cluster_inv}}]
        }
        inventory = {"instance": {"create": {"image-name": "old"}}}

        deploy.prepare_inventories(
            conf, inventory, "aws", "ami-123", "ssh-rsa AAAA", str(run_dir)
        )

        assert inventory["instance"]["create"]["image-name"] == "ami-123"
        updated = conf["globals"][0]["ceph-cluster"]["inventory"]
        assert updated.startswith(str(run_dir))
        with open(updated) as fh:
            content = yaml.safe_load(fh)
        assert content["instance"]["create"]["image-name"] == "ami-123"
        assert "ssh-rsa AAAA" in content["instance"]["setup"]
        # the original file is left untouched
        with open(cluster_inv) as fh:
            assert yaml.safe_load(fh)["instance"]["create"]["image-name"] == "old"

    def test_no_overrides_leaves_conf_untouched(self, deploy, tmp_path):
        cluster_inv = self._cluster_inventory(tmp_path)
        conf = {"globals": [{"ceph-cluster": {"inventory": cluster_inv}}]}

        deploy.prepare_inventories(conf, {}, "aws", None, None, str(tmp_path))

        assert conf["globals"][0]["ceph-cluster"]["inventory"] == cluster_inv


class TestReadSshPubKey:
    def test_falls_back_to_private_key_counterpart(self, deploy, tmp_path):
        private = tmp_path / "id_rsa"
        private.write_text("private")
        (tmp_path / "id_rsa.pub").write_text("ssh-rsa AAAA\n")

        assert deploy.read_ssh_pub_key(str(private), None) == "ssh-rsa AAAA"

    def test_missing_private_key(self, deploy, tmp_path):
        with pytest.raises(RuntimeError, match="does not exist"):
            deploy.read_ssh_pub_key(str(tmp_path / "none"), None)

    def test_missing_public_key(self, deploy, tmp_path):
        private = tmp_path / "id_rsa"
        private.write_text("private")

        with pytest.raises(RuntimeError, match="public key"):
            deploy.read_ssh_pub_key(str(private), None)

    def test_empty_public_key(self, deploy, tmp_path):
        pub = tmp_path / "key.pub"
        pub.write_text("  \n")

        with pytest.raises(RuntimeError, match="empty"):
            deploy.read_ssh_pub_key(None, str(pub))


def _stub_node(
    node_id="node1",
    roles=("mon", "osd", "osd"),
    volumes=0,
    subnet="10.0.64.0/24",
    key="/home/u/.ssh/id_rsa",
    ip="10.0.64.11",
):
    return SimpleNamespace(
        id=node_id,
        vmname=f"ceph-abc-{node_id}",
        hostname=f"ceph-abc-{node_id}",
        ip_address=ip,
        role=list(roles),
        volume_list=[object()] * volumes,
        subnet=subnet,
        private_key_path=key,
    )


class TestCaptureVolumes:
    def test_node_without_volumes_is_not_read(self, deploy):
        with patch.object(deploy, "get_disk_info") as disks:
            assert deploy.capture_volumes(_stub_node()) == []

        disks.assert_not_called()

    def test_returns_disks_of_node_owning_volumes(self, deploy):
        node = _stub_node(volumes=2)

        with patch.object(
            deploy, "get_disk_info", return_value=["/dev/vdb", "/dev/vdc"]
        ) as disks:
            assert deploy.capture_volumes(node) == ["/dev/vdb", "/dev/vdc"]

        disks.assert_called_once_with(node)

    def test_count_mismatch_warns(self, deploy):
        node = _stub_node(volumes=2)

        with patch.object(deploy, "get_disk_info", return_value=["/dev/vdb"]):
            with patch.object(deploy.log, "warning") as warning:
                assert deploy.capture_volumes(node) == ["/dev/vdb"]

        warning.assert_called_once()

    def test_no_disks_reported_is_an_error(self, deploy):
        node = _stub_node(volumes=2)

        with patch.object(deploy, "get_disk_info", return_value=[]):
            with pytest.raises(RuntimeError, match="reports none"):
                deploy.capture_volumes(node)


class TestBuildClusterConf:
    def _build(self, deploy, cluster_dict, clients=None):
        return deploy.build_cluster_conf(
            cluster_dict, "abc123", "ibmc", "my-vms", clients
        )

    def _nodes(self, conf, index=0):
        return conf["globals"][index]["ceph-cluster"]["nodes"]

    def test_fields_roles_and_volumes(self, deploy):
        admin = _stub_node("node1", ["_admin", "pool", "mon", "osd", "osd", "mon"], 2)
        client = _stub_node("node4", ["client"], ip="10.0.64.14")
        cluster = {"ceph": [admin, client]}

        with patch.object(
            deploy, "get_disk_info", return_value=["/dev/vdb", "/dev/vdc"]
        ) as disks:
            conf = self._build(deploy, cluster)

        disks.assert_called_once_with(admin)
        assert conf == {
            "globals": [
                {
                    "ceph-cluster": {
                        "name": "ceph",
                        "networks": {"public": ["10.0.64.0/24"]},
                        "nodes": [
                            {
                                "id": "node1",
                                "hostname": "ceph-abc-node1",
                                "ip": "10.0.64.11",
                                "role": ["_admin", "mon", "osd"],
                                "root_private_key": "/home/u/.ssh/id_rsa",
                                "volumes": ["/dev/vdb", "/dev/vdc"],
                            },
                            {
                                "id": "node4",
                                "hostname": "ceph-abc-node4",
                                "ip": "10.0.64.14",
                                "role": ["client"],
                                "root_private_key": "/home/u/.ssh/id_rsa",
                            },
                        ],
                    }
                }
            ]
        }

    def test_unique_subnets_and_warning_for_several(self, deploy):
        nodes = [
            _stub_node("node1", subnet="10.0.1.0/24"),
            _stub_node("node2", subnet="10.0.1.0/24"),
        ]
        conf = self._build(deploy, {"ceph": nodes})
        assert conf["globals"][0]["ceph-cluster"]["networks"]["public"] == [
            "10.0.1.0/24"
        ]

        nodes.append(_stub_node("node3", subnet="10.0.2.0/24"))
        with patch.object(deploy.log, "warning") as warning:
            conf = self._build(deploy, {"ceph": nodes})

        assert conf["globals"][0]["ceph-cluster"]["networks"]["public"] == [
            "10.0.1.0/24",
            "10.0.2.0/24",
        ]
        warning.assert_called_once()

    def test_multi_cluster_one_entry_per_cluster(self, deploy):
        cluster_dict = {
            "ceph1": [_stub_node("node1")],
            "ceph2": [_stub_node("node1", subnet="10.0.9.0/24")],
        }

        conf = self._build(deploy, cluster_dict)

        assert [g["ceph-cluster"]["name"] for g in conf["globals"]] == [
            "ceph1",
            "ceph2",
        ]
        assert conf["globals"][1]["ceph-cluster"]["networks"]["public"] == [
            "10.0.9.0/24"
        ]

    def test_windows_clients_are_skipped_with_warning(self, deploy):
        win = deploy.WinNode(ip_address="10.0.64.50", private_ip="10.0.64.50")

        with patch.object(deploy.log, "warning") as warning:
            conf = self._build(deploy, {"ceph": [_stub_node()]}, clients=[win])

        assert [n["id"] for n in self._nodes(conf)] == ["node1"]
        assert warning.called

    def test_no_key_path_asks_for_ssh_private_key(self, deploy):
        cluster = {"ceph": [_stub_node(key="")]}

        with pytest.raises(RuntimeError, match="--ssh-private-key") as err:
            self._build(deploy, cluster)

        assert "already exist" in str(err.value)

    def test_empty_subnet_is_an_error(self, deploy):
        cluster = {"ceph": [_stub_node(subnet=None)]}

        with pytest.raises(RuntimeError, match="subnet"):
            self._build(deploy, cluster)

    def test_missing_volumes_is_an_error(self, deploy):
        cluster = {"ceph": [_stub_node(volumes=1)]}

        with patch.object(deploy, "get_disk_info", return_value=[]):
            with pytest.raises(RuntimeError, match="reports none"):
                self._build(deploy, cluster)


class TestWriteClusterConf:
    def _conf(self, deploy):
        cluster = {
            "ceph": [_stub_node(), _stub_node("node2", ["client"], ip="10.0.64.12")]
        }
        return deploy.build_cluster_conf(cluster, "abc123", "ibmc", "my-vms")

    def test_header_and_yaml_round_trip(self, deploy, tmp_path):
        target = tmp_path / "cluster.yaml"
        conf = self._conf(deploy)
        header = deploy.cluster_conf_header("abc123", "ibmc", "my-vms")

        deploy.write_cluster_conf(conf, str(target), header)

        text = target.read_text()
        lines = text.splitlines()
        assert lines[0] == (
            "# Generated by run-deploy.py (run id abc123, cloud ibmc, instances name my-vms)."
        )
        assert lines[1].startswith(
            "# Usable with: run.py --cloud baremetal --cluster-conf"
        )
        assert yaml.safe_load(text) == conf
        assert [p.name for p in tmp_path.iterdir()] == ["cluster.yaml"]

    def test_only_key_path_is_written(self, deploy, tmp_path):
        target = tmp_path / "cluster.yaml"

        deploy.write_cluster_conf(self._conf(deploy), str(target))

        text = target.read_text()
        assert "root_private_key: /home/u/.ssh/id_rsa" in text
        assert "BEGIN" not in text and "password" not in text.lower()

    def test_failure_keeps_no_partial_file(self, deploy, tmp_path):
        target = tmp_path / "cluster.yaml"

        with patch.object(deploy.yaml, "safe_dump", side_effect=RuntimeError("boom")):
            with pytest.raises(RuntimeError):
                deploy.write_cluster_conf(self._conf(deploy), str(target))

        assert list(tmp_path.iterdir()) == []

    def test_failure_keeps_previous_file(self, deploy, tmp_path):
        target = tmp_path / "cluster.yaml"
        target.write_text("previous")

        with patch.object(deploy.yaml, "safe_dump", side_effect=RuntimeError("boom")):
            with pytest.raises(RuntimeError):
                deploy.write_cluster_conf(self._conf(deploy), str(target))

        assert [p.name for p in tmp_path.iterdir()] == ["cluster.yaml"]
        assert target.read_text() == "previous"

    def test_generated_yaml_is_accepted_by_run_py_consumers(self, deploy, tmp_path):
        import ceph.utils as ceph_utils

        target = tmp_path / "cluster.yaml"
        admin = _stub_node("node1", ["_admin", "installer", "mon", "osd"], 2)
        client = _stub_node("node2", ["client"], ip="10.0.64.12")
        with patch.object(
            deploy, "get_disk_info", return_value=["/dev/vdb", "/dev/vdc"]
        ):
            conf = deploy.build_cluster_conf(
                {"ceph": [admin, client]}, "abc123", "ibmc", "my-vms"
            )
        deploy.write_cluster_conf(conf, str(target))
        loaded = yaml.safe_load(target.read_text())

        deploy.validate_conf(loaded)
        deploy.validate_image(loaded, "baremetal")

        captured = {}

        def fake_setup(node_id, ceph_nodes, **params):
            captured[node_id] = params

        with patch.object(ceph_utils, "setup_vm_node_baremetal", fake_setup):
            ceph_utils.create_baremetal_ceph_nodes(loaded["globals"][0])

        assert set(captured) == {"node1", "node2"}
        for params in captured.values():
            assert params["ip"] and params["hostname"] and params["root_private_key"]
            assert params["subnet"] == "10.0.64.0/24"
            assert list(params["role"])
        assert captured["node1"]["volumes"] == ["/dev/vdb", "/dev/vdc"]
        assert captured["node1"]["no-of-volumes"] == 2
        assert captured["node2"]["no-of-volumes"] == 0


class TestRunOnNodes:
    def test_aggregates_failures(self, deploy):
        good, bad = MagicMock(vmname="good"), MagicMock(vmname="bad")

        def connect(node):
            if node is bad:
                raise OSError("unreachable")

        with pytest.raises(AssertionError, match="1 of 2 nodes"):
            deploy._run_on_nodes([good, bad], connect, "SSH connect")


class TestRun:
    def _run_args(self, tmp_path, **overrides):
        return _args(tmp_path, **{"--log-dir": str(tmp_path / "logs"), **overrides})

    def test_invalid_input_returns_failure(self, deploy, tmp_path):
        args = self._run_args(tmp_path, **{"--cloud": "openstack"})

        with patch.object(deploy, "create_nodes") as create_nodes:
            assert deploy.run(args) == 1

        create_nodes.assert_not_called()

    def test_success_stores_cluster_conf(self, deploy, tmp_path):
        args = self._run_args(tmp_path)
        node = _stub_node("node1", ["mon"])
        cluster_dict = {"ceph": [node]}

        with patch.object(
            deploy, "create_nodes", return_value=(cluster_dict, [])
        ) as create_nodes:
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 0

        assert create_nodes.call_args.args[4:6] == ("ibmc", "my-vms")
        stored = yaml.safe_load(open(args["--store-file"]).read())
        assert stored["globals"][0]["ceph-cluster"]["nodes"][0]["id"] == "node1"
        assert (
            open(args["--store-file"]).read().startswith("# Generated by run-deploy.py")
        )

    def test_cluster_conf_failure_returns_failure(self, deploy, tmp_path):
        args = self._run_args(tmp_path)
        cluster_dict = {"ceph": [_stub_node(key="")]}

        with patch.object(deploy, "create_nodes", return_value=(cluster_dict, [])):
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 1

        assert not os.path.exists(args["--store-file"])

    def test_provisioning_failure_returns_failure(self, deploy, tmp_path):
        args = self._run_args(tmp_path)

        with patch.object(
            deploy, "create_nodes", side_effect=RuntimeError("cloud down")
        ), patch.object(deploy, "write_cluster_conf") as write:
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 1

        write.assert_not_called()

    def test_provision_only_does_not_touch_deploy_code(self, deploy, tmp_path, capsys):
        args = self._run_args(tmp_path)
        cluster_dict = {"ceph": [_stub_node("node1", ["mon"])]}

        with patch.object(
            deploy, "create_nodes", return_value=(cluster_dict, [])
        ), patch.object(deploy, "load_ceph_conf") as load, patch.object(
            deploy, "detect_platform"
        ) as detect, patch.object(
            deploy, "run_deploy_steps"
        ) as run_steps:
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 0

        load.assert_not_called()
        detect.assert_not_called()
        run_steps.assert_not_called()
        out = capsys.readouterr().out
        assert "provision" in out and "Deploy steps" not in out
        assert args["--store-file"] in out


class TestRunDeploy:
    """run() in the provision + deploy mode, with every helper mocked."""

    def _deploy_args(self, tmp_path, ceph_conf=None):
        if ceph_conf is None:
            ceph_conf = tmp_path / "ceph-conf.yaml"
            ceph_conf.write_text(yaml.safe_dump(_valid_ceph_conf_dict()))
        return _args(
            tmp_path,
            **{
                "--log-dir": str(tmp_path / "logs"),
                "--ceph-conf": str(ceph_conf),
                "--release": "9.1",
                "--custom-config": ["enable-fips-mode=true"],
            },
        )

    def _run(self, deploy, args, steps_result):
        """Run with mocks; return (rc, manager) recording the call order."""
        manager = MagicMock()
        cluster_dict = {"ceph": [_stub_node("node1", ["mon"])]}
        manager.create_nodes.return_value = (cluster_dict, ["win"])
        manager.detect_platform.return_value = "rhel-9"
        manager.build_deploy_steps.return_value = [{"name": "a"}, {"name": "b"}]
        manager.build_cluster_conf.return_value = {"globals": []}
        manager.run_deploy_steps.side_effect = lambda *a, **k: steps_result(manager, *a)

        with patch.object(deploy, "create_nodes", manager.create_nodes), patch.object(
            deploy, "detect_platform", manager.detect_platform
        ), patch.object(
            deploy, "build_deploy_steps", manager.build_deploy_steps
        ), patch.object(
            deploy, "build_cluster_conf", manager.build_cluster_conf
        ), patch.object(
            deploy, "write_cluster_conf", manager.write_cluster_conf
        ), patch.object(
            deploy, "run_deploy_steps", manager.run_deploy_steps
        ), patch.object(
            deploy, "load_file", return_value={"globals": []}
        ):
            rc = deploy.run(args)
        return rc, manager

    @staticmethod
    def _all_pass(manager, steps, *_):
        return [{"name": s["name"], "status": "Pass"} for s in steps]

    @staticmethod
    def _second_fails(manager, steps, *_):
        return [
            {"name": steps[0]["name"], "status": "Pass"},
            {"name": steps[1]["name"], "status": "Failed"},
        ]

    def test_success_returns_zero_with_call_order(self, deploy, tmp_path, capsys):
        args = self._deploy_args(tmp_path)

        rc, manager = self._run(deploy, args, self._all_pass)

        assert rc == 0
        names = [c[0] for c in manager.mock_calls if c[0] and "." not in c[0]]
        assert names == [
            "create_nodes",
            "detect_platform",
            "build_deploy_steps",
            "build_cluster_conf",
            "write_cluster_conf",
            "run_deploy_steps",
        ]
        # YAML written exactly once, before the deploy
        manager.write_cluster_conf.assert_called_once()

        call = manager.run_deploy_steps.call_args
        steps, cluster_dict, clients, repo, image, cloud_type, build_info = call.args[
            :7
        ]
        assert clients == ["win"]
        assert repo == "http://example.com/rpms"
        assert image == "quay.io/ceph/ceph:v19.2.0"
        assert cloud_type == "ibmc"
        assert (build_info.product, build_info.release, build_info.platform) == (
            "redhat",
            "9.1",
            "rhel-9",
        )
        test_data = call.args[7]
        assert test_data["custom_config_dict"] == {"enable-fips-mode": "true"}
        assert call.args[10] is False

        out = capsys.readouterr().out
        assert "provision + deploy" in out
        assert "rhel-9" in out
        assert "2 passed, 0 failed, 2 planned" in out
        assert args["--store-file"] in out

    def test_yaml_written_before_deploy_and_kept_when_deploy_fails(
        self, deploy, tmp_path
    ):
        args = self._deploy_args(tmp_path)
        events = []

        manager = MagicMock()
        manager.create_nodes.return_value = (
            {"ceph": [_stub_node("node1", ["mon"])]},
            [],
        )
        manager.detect_platform.return_value = "rhel-9"

        def run_steps(steps, *a):
            # the real writer has already produced the YAML at this point
            assert os.path.exists(args["--store-file"])
            events.append("deploy")
            return [
                {"name": "a", "status": "Pass"},
                {"name": "b", "status": "Failed"},
            ]

        real_write = deploy.write_cluster_conf

        def write(*a, **k):
            events.append("write")
            return real_write(*a, **k)

        with patch.object(deploy, "create_nodes", manager.create_nodes), patch.object(
            deploy, "detect_platform", manager.detect_platform
        ), patch.object(
            deploy, "build_deploy_steps", return_value=[{"name": "a"}, {"name": "b"}]
        ), patch.object(
            deploy, "write_cluster_conf", side_effect=write
        ), patch.object(
            deploy, "run_deploy_steps", side_effect=run_steps
        ), patch.object(
            deploy, "load_file", return_value={"globals": []}
        ):
            assert deploy.run(args) == 1

        assert events == ["write", "deploy"]
        stored = yaml.safe_load(open(args["--store-file"]).read())
        assert stored["globals"][0]["ceph-cluster"]["nodes"][0]["id"] == "node1"

    def test_failed_deploy_returns_one_and_reports_steps(
        self, deploy, tmp_path, capsys
    ):
        args = self._deploy_args(tmp_path)

        rc, manager = self._run(deploy, args, self._second_fails)

        assert rc == 1
        manager.write_cluster_conf.assert_called_once()
        assert "1 passed, 1 failed, 2 planned" in capsys.readouterr().out

    def test_incomplete_run_without_failure_returns_one(self, deploy, tmp_path):
        args = self._deploy_args(tmp_path)

        def first_only(manager, steps, *_):
            return [{"name": steps[0]["name"], "status": "Pass"}]

        rc, _ = self._run(deploy, args, first_only)

        assert rc == 1

    def test_deploy_exception_returns_one_and_keeps_yaml_call(self, deploy, tmp_path):
        args = self._deploy_args(tmp_path)

        def boom(manager, steps, *_):
            raise RuntimeError("deploy crashed")

        rc, manager = self._run(deploy, args, boom)

        assert rc == 1
        manager.write_cluster_conf.assert_called_once()

    def test_invalid_ceph_conf_fails_before_provisioning(self, deploy, tmp_path):
        bad = tmp_path / "bad-ceph-conf.yaml"
        bad.write_text(yaml.safe_dump({"repo": "http://example.com"}))
        args = self._deploy_args(tmp_path, ceph_conf=bad)

        with patch.object(deploy, "create_nodes") as create_nodes, patch.object(
            deploy, "prepare_inventories"
        ) as prepare, patch.object(deploy, "write_cluster_conf") as write, patch.object(
            deploy, "run_deploy_steps"
        ) as run_steps, patch.object(
            deploy, "load_file", return_value={"globals": []}
        ):
            assert deploy.run(args) == 1

        create_nodes.assert_not_called()
        prepare.assert_not_called()
        write.assert_not_called()
        run_steps.assert_not_called()
        assert not os.path.exists(args["--store-file"])

    def test_platform_failure_leaves_no_yaml_and_no_deploy(self, deploy, tmp_path):
        args = self._deploy_args(tmp_path)

        with patch.object(
            deploy,
            "create_nodes",
            return_value=({"ceph": [_stub_node("node1", ["mon"])]}, []),
        ), patch.object(
            deploy, "detect_platform", side_effect=RuntimeError("no os-release")
        ), patch.object(
            deploy, "run_deploy_steps"
        ) as run_steps, patch.object(
            deploy, "load_file", return_value={"globals": []}
        ):
            assert deploy.run(args) == 1

        run_steps.assert_not_called()


class TestPrintSummary:
    def test_provision_only(self, deploy, capsys):
        deploy.print_summary(
            {"ceph": [_stub_node("node1", ["mon"])]}, "/s/c.yaml", "/r"
        )

        out = capsys.readouterr().out
        assert "Mode          : provision" in out
        assert "Deploy steps" not in out
        assert "Cluster conf  : /s/c.yaml" in out
        assert "Run directory : /r" in out

    def test_deploy_counts_and_no_credentials(self, deploy, capsys):
        build_info = deploy.StaticBuildInfo("community", "tentacle", "rhel-9")
        results = [
            {"name": "a", "status": "Pass"},
            {"name": "b", "status": "Skipped"},
            {"name": "c", "status": "Failed"},
        ]
        deploy.print_summary(
            {"ceph": [_stub_node("node1", ["mon"])]},
            "/s/c.yaml",
            "/r",
            build_info=build_info,
            results=results,
            total_steps=4,
        )

        out = capsys.readouterr().out
        assert "provision + deploy" in out
        assert "9 (community)" in out
        assert "rhel-9" in out
        assert "1 passed, 1 failed, 4 planned" in out
        assert "id_rsa" not in out


def _valid_ceph_conf_dict():
    return {
        "repo": "http://example.com/rpms",
        "image": "quay.io/ceph/ceph:v19.2.0",
        "cephadm": {
            "steps": [
                {
                    "config": {
                        "command": "bootstrap",
                        "service": "cephadm",
                        "args": {"mon-ip": "node1"},
                    }
                }
            ]
        },
    }


class TestLoadCephConf:
    def test_valid_minimal_ceph_conf(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        result = deploy.load_ceph_conf(str(conf_file))
        assert result["repo"] == "http://example.com/rpms"
        assert result["image"] == "quay.io/ceph/ceph:v19.2.0"
        assert len(result["cephadm"]["steps"]) == 1

    def test_valid_full_ceph_conf(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        conf_data["prereq"] = {"skip_subscription": False, "add-repo": "http://repo"}
        conf_data["cephadm"]["ceph_config"] = {
            "global": {"osd_pool_default_size": 2},
            "mon": {"mon_allow_pool_delete": True},
        }
        conf_data["client"] = [
            {
                "id": "client.1",
                "node": "node4",
                "copy_admin_keyring": True,
                "install_packages": ["ceph-common"],
                "caps": {"mon": "allow *", "osd": "allow *"},
                "copy_ceph_conf": True,
                "store-keyring": False,
            }
        ]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        result = deploy.load_ceph_conf(str(conf_file))
        assert result["prereq"]["skip_subscription"] is False
        assert result["cephadm"]["ceph_config"]["global"]["osd_pool_default_size"] == 2
        assert len(result["client"]) == 1
        assert result["client"][0]["id"] == "client.1"

    def test_digest_form_image_accepted(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        digest = "a" * 64
        conf_data["image"] = f"quay.io/ceph/ceph@sha256:{digest}"
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        result = deploy.load_ceph_conf(str(conf_file))
        assert result["image"] == f"quay.io/ceph/ceph@sha256:{digest}"

    def test_non_dict_ceph_conf(self, deploy, tmp_path):
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text("- item1\n- item2\n")

        with pytest.raises(ValueError, match="expected a mapping at top level"):
            deploy.load_ceph_conf(str(conf_file))

    def test_unknown_top_level_key(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        conf_data["extra_unknown"] = "value"
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match="Unknown top-level key 'extra_unknown'"):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("key", ["release", "product"])
    def test_targeted_error_release_and_product(self, deploy, tmp_path, key):
        conf_data = _valid_ceph_conf_dict()
        conf_data[key] = "9.1"
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError,
            match=f"Found '{key}' in ceph-conf; use CLI option '--{key}' instead",
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("key", ["build", "platform"])
    def test_targeted_error_build_and_platform(self, deploy, tmp_path, key):
        conf_data = _valid_ceph_conf_dict()
        conf_data[key] = "custom"
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError, match=f"Key '{key}' in ceph-conf is not configurable"
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("key", ["tests", "deploy-suite", "smoke_suite"])
    def test_targeted_error_tests_and_suites(self, deploy, tmp_path, key):
        conf_data = _valid_ceph_conf_dict()
        conf_data[key] = []
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError,
            match="test suites are not supported, use 'prereq', 'cephadm', and 'client' sections",
        ):
            deploy.load_ceph_conf(str(conf_file))

    def test_targeted_error_top_level_ceph_config(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        conf_data["ceph_config"] = {"global": {}}
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError,
            match="Top-level 'ceph_config' in ceph-conf is not supported; use 'cephadm.ceph_config' instead",
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("key", ["repo", "image", "cephadm"])
    def test_missing_required_top_level_keys(self, deploy, tmp_path, key):
        conf_data = _valid_ceph_conf_dict()
        del conf_data[key]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=f"Missing required top-level key '{key}'"):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "key,bad_val",
        [
            ("repo", ""),
            ("repo", 123),
            ("image", ""),
            ("image", 123),
            ("cephadm", "not-a-dict"),
            ("cephadm", 123),
        ],
    )
    def test_invalid_top_level_types(self, deploy, tmp_path, key, bad_val):
        conf_data = _valid_ceph_conf_dict()
        conf_data[key] = bad_val
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "bad_image,err_pattern",
        [
            ("ceph:latest", "missing registry, name, or tag/digest"),
            ("quay.io/ceph", "missing registry, name, or tag/digest"),
            ("quay.io/ceph@sha256:invalid", "malformed image digest"),
            ("quay.io/ceph@sha256:12345", "malformed image digest"),
        ],
    )
    def test_malformed_image(self, deploy, tmp_path, bad_image, err_pattern):
        conf_data = _valid_ceph_conf_dict()
        conf_data["image"] = bad_image
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=err_pattern):
            deploy.load_ceph_conf(str(conf_file))

    def test_invalid_prereq_type(self, deploy, tmp_path):
        conf_data = _valid_ceph_conf_dict()
        conf_data["prereq"] = "not-a-dict"
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError, match="Section 'prereq' in ceph-conf must be a mapping"
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "bad_steps,err_pattern",
        [
            (None, "must contain a 'steps' list"),
            ([], "must be a non-empty list"),
            ("not-a-list", "must be a non-empty list"),
            (["not-a-dict"], "must be a mapping containing a 'config' mapping"),
            ([{}], "must be a mapping containing a 'config' mapping"),
            (
                [{"config": "not-a-dict"}],
                "must be a mapping containing a 'config' mapping",
            ),
        ],
    )
    def test_invalid_cephadm_steps(self, deploy, tmp_path, bad_steps, err_pattern):
        conf_data = _valid_ceph_conf_dict()
        if bad_steps is None:
            del conf_data["cephadm"]["steps"]
        else:
            conf_data["cephadm"]["steps"] = bad_steps
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=err_pattern):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "bootstrap_args",
        [
            {"mon-ip": "node1", "rhcs-version": "5.0"},
            {"mon-ip": "node1", "release": "ga"},
            {"mon-ip": "node1", "rhcs-version": "5.0", "release": "ga"},
        ],
    )
    def test_cephadm_bootstrap_baseline_pinned_rejected(
        self, deploy, tmp_path, bootstrap_args
    ):
        conf_data = _valid_ceph_conf_dict()
        conf_data["cephadm"]["steps"][0]["config"]["args"] = bootstrap_args
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError,
            match="Baseline-pinned bootstrap steps \\('rhcs-version' or 'release' in args\\) are not supported",
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "cdn_step",
        [
            {
                "command": "bootstrap",
                "service": "cephadm",
                "args": {"mon-ip": "node1", "custom_repo": "cdn"},
            },
            {
                "command": "bootstrap",
                "service": "cephadm",
                "args": {"mon-ip": "node1", "custom_repo": "CDN"},
            },
            {
                "command": "bootstrap",
                "service": "cephadm",
                "custom_repo": "cdn",
                "args": {"mon-ip": "node1"},
            },
        ],
    )
    def test_cephadm_bootstrap_cdn_rejected(self, deploy, tmp_path, cdn_step):
        conf_data = _valid_ceph_conf_dict()
        conf_data["cephadm"]["steps"][0]["config"] = cdn_step
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match="CDN custom_repo is not supported"):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "bad_ceph_config",
        [
            "not-a-dict",
            {"global": "not-a-dict"},
            {"global": 123},
        ],
    )
    def test_invalid_cephadm_ceph_config(self, deploy, tmp_path, bad_ceph_config):
        conf_data = _valid_ceph_conf_dict()
        conf_data["cephadm"]["ceph_config"] = bad_ceph_config
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(
            ValueError,
            match="'cephadm.ceph_config' must be a mapping of section names to settings mappings",
        ):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("bad_client", ["not-a-list", ["not-a-dict"]])
    def test_invalid_client_type(self, deploy, tmp_path, bad_client):
        conf_data = _valid_ceph_conf_dict()
        conf_data["client"] = bad_client
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize("missing_key", ["id", "node", "copy_admin_keyring"])
    def test_client_missing_required_keys(self, deploy, tmp_path, missing_key):
        conf_data = _valid_ceph_conf_dict()
        client_item = {"id": "client.1", "node": "node4", "copy_admin_keyring": True}
        del client_item[missing_key]
        conf_data["client"] = [client_item]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=f"missing required key '{missing_key}'"):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "bad_key,bad_val,err_pattern",
        [
            ("id", "", "must be a non-empty string"),
            ("id", 123, "must be a non-empty string"),
            ("node", "", "must be a non-empty string"),
            ("node", ["node1"], "must be a non-empty string"),
            ("node", {"node1": {}}, "must be a non-empty string"),
            ("copy_admin_keyring", "yes", "must be a boolean"),
            ("copy_admin_keyring", 1, "must be a boolean"),
        ],
    )
    def test_client_invalid_required_key_types(
        self, deploy, tmp_path, bad_key, bad_val, err_pattern
    ):
        conf_data = _valid_ceph_conf_dict()
        client_item = {"id": "client.1", "node": "node4", "copy_admin_keyring": True}
        client_item[bad_key] = bad_val
        conf_data["client"] = [client_item]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=err_pattern):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "disallowed_key,val,err_pattern",
        [
            ("command", "add", "client steps in ceph-conf always use 'add'"),
            ("nodes", ["node4"], "use a single 'node' string instead"),
            ("rhcs_version", "5.0", "CDN releases are not supported"),
            ("git_clone", "http://git", "test environment setup is not supported"),
            ("git_node_role", "client", "test environment setup is not supported"),
            ("remove_packages", ["ceph-common"], "client removal is not supported"),
            ("remove_admin_keyring", True, "client removal is not supported"),
            (
                "unknown_key",
                "value",
                "unsupported client configuration key 'unknown_key'",
            ),
        ],
    )
    def test_client_disallowed_keys_targeted_errors(
        self, deploy, tmp_path, disallowed_key, val, err_pattern
    ):
        conf_data = _valid_ceph_conf_dict()
        client_item = {
            "id": "client.1",
            "node": "node4",
            "copy_admin_keyring": True,
            disallowed_key: val,
        }
        conf_data["client"] = [client_item]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=err_pattern):
            deploy.load_ceph_conf(str(conf_file))

    @pytest.mark.parametrize(
        "opt_key,bad_val,err_pattern",
        [
            (
                "install_packages",
                "ceph-common",
                "'install_packages' must be a list of strings",
            ),
            ("install_packages", [123], "'install_packages' must be a list of strings"),
            ("install_packages", [""], "'install_packages' must be a list of strings"),
            ("caps", "mon allow *", "'caps' must be a mapping of string to string"),
            ("caps", {"mon": 123}, "'caps' must be a mapping of string to string"),
            ("copy_ceph_conf", "true", "'copy_ceph_conf' must be a boolean"),
            ("store-keyring", "false", "'store-keyring' must be a boolean"),
        ],
    )
    def test_client_invalid_optional_key_types(
        self, deploy, tmp_path, opt_key, bad_val, err_pattern
    ):
        conf_data = _valid_ceph_conf_dict()
        client_item = {
            "id": "client.1",
            "node": "node4",
            "copy_admin_keyring": True,
            opt_key: bad_val,
        }
        conf_data["client"] = [client_item]
        conf_file = tmp_path / "ceph-conf.yaml"
        conf_file.write_text(yaml.safe_dump(conf_data))

        with pytest.raises(ValueError, match=err_pattern):
            deploy.load_ceph_conf(str(conf_file))

    def test_example_ceph_conf_loads_cleanly(self, deploy):
        example_path = os.path.join(
            REPO_ROOT, "conf", "deploy", "tentacle-cephadm-bvt.yaml"
        )
        assert os.path.exists(
            example_path
        ), f"Example file {example_path} does not exist"
        conf = deploy.load_ceph_conf(example_path)

        assert conf["repo"] == "https://download.example.com/ceph/rpm-tentacle/"
        assert conf["image"] == "registry.example.com/ceph/ceph:latest"
        assert "steps" in conf["cephadm"]
        assert len(conf["cephadm"]["steps"]) == 8
        assert conf["client"][0]["id"] == "client.1"
        assert conf["client"][0]["node"] == "node4"

        # Also verify build_deploy_steps accepts it cleanly
        steps = deploy.build_deploy_steps(conf)
        assert len(steps) == 3
        assert steps[0]["module"] == deploy.PREREQ_MODULE
        assert steps[1]["module"] == deploy.CEPHADM_MODULE
        assert steps[2]["module"] == deploy.CLIENT_MODULE
        assert steps[2]["config"]["command"] == "add"
        assert steps[2]["config"]["install_packages"] == ["ceph-common"]


class TestStaticBuildInfo:
    @pytest.mark.parametrize(
        "comm_rel,expected_num",
        [
            ("reef", 7),
            ("squid", 8),
            ("tentacle", 9),
        ],
    )
    def test_community_releases_mapped_to_numbers(self, deploy, comm_rel, expected_num):
        info = deploy.StaticBuildInfo("community", comm_rel, "rhel-9")
        assert info.product == "community"
        assert info.release == expected_num
        assert info.platform == "rhel-9"
        assert info.build_type is None
        assert info.repository is None
        assert info.repo_id is None
        assert info.custom_images == {}

    @pytest.mark.parametrize("product", ["redhat", "ibm"])
    def test_downstream_releases_kept_as_given(self, deploy, product):
        info = deploy.StaticBuildInfo(product, "9.1", "rhel-9")
        assert info.product == product
        assert info.release == "9.1"
        assert info.platform == "rhel-9"
        assert info.build_type is None
        assert info.repository is None
        assert info.repo_id is None
        assert info.custom_images == {}


class TestDetectPlatform:
    def test_detect_platform_rhel(self, deploy):
        node = MagicMock(
            id="node1",
            hostname="node1",
            distro_info={"ID": "rhel", "VERSION_ID": "9.2"},
        )
        cluster = MagicMock(node_list=[node])
        result = deploy.detect_platform({"ceph": cluster})
        assert result == "rhel-9"

    def test_detect_platform_rocky(self, deploy):
        node = MagicMock(
            id="node1",
            hostname="node1",
            distro_info={"ID": "rocky", "VERSION_ID": "10.0"},
        )
        cluster = MagicMock(node_list=[node])
        result = deploy.detect_platform({"ceph": cluster})
        assert result == "rocky-10"

    def test_detect_platform_mismatch_warning(self, deploy):
        node1 = MagicMock(
            id="node1",
            hostname="node1",
            distro_info={"ID": "rhel", "VERSION_ID": "9.2"},
        )
        node2 = MagicMock(
            id="node2",
            hostname="node2",
            distro_info={"ID": "rocky", "VERSION_ID": "10.0"},
        )
        cluster = MagicMock(node_list=[node1, node2])

        with patch.object(deploy.log, "warning") as warn_mock:
            result = deploy.detect_platform({"ceph": cluster})
            assert result == "rhel-9"
            warn_mock.assert_called_once()
            assert "differs from first node" in warn_mock.call_args[0][0]

    @pytest.mark.parametrize(
        "bad_distro",
        [
            {"ID": "rhel"},
            {"VERSION_ID": "9.2"},
            {},
        ],
    )
    def test_detect_platform_missing_keys(self, deploy, bad_distro):
        node = MagicMock(id="node1", hostname="node1", distro_info=bad_distro)
        cluster = MagicMock(node_list=[node])
        with pytest.raises(ValueError, match="missing required key"):
            deploy.detect_platform({"ceph": cluster})

    def test_detect_platform_no_distro_info(self, deploy):
        node = MagicMock(id="node1", hostname="node1", distro_info=None)
        cluster = MagicMock(node_list=[node])
        with pytest.raises(ValueError, match="has no distro_info"):
            deploy.detect_platform({"ceph": cluster})

    def test_detect_platform_empty(self, deploy):
        with pytest.raises(ValueError, match="ceph_cluster_dict is empty"):
            deploy.detect_platform({})

        cluster = MagicMock(node_list=[])
        with pytest.raises(ValueError, match="no nodes found"):
            deploy.detect_platform({"ceph": cluster})


class TestBuildStepConfig:
    def test_build_step_config_redhat(self, deploy):
        build_info = deploy.StaticBuildInfo("redhat", "9.1", "rhel-9")
        step_config = {"command": "bootstrap"}
        repo = "http://example.com/rpms"
        image = "registry.example.com/ns/ceph:8-178"

        result = deploy.build_step_config(
            step_config=step_config,
            repo=repo,
            image=image,
            cloud_type="ibmc",
            build_info=build_info,
        )

        assert result["base_url"] == repo
        assert result["ceph_docker_registry"] == "registry.example.com"
        assert result["ceph_docker_image"] == "ns/ceph"
        assert result["ceph_docker_image_tag"] == "8-178"
        assert result["container_image"] == image
        assert result["cloud-type"] == "ibmc"
        assert result["rhbuild"] == "9.1-rhel-9"
        assert result["manifest"] is build_info
        assert result["product"] == "redhat"
        assert result["platform"] == "rhel-9"
        assert result["release"] == "9.1"
        assert result["ibm_build"] is False
        assert result["build_type"] is None

    def test_build_step_config_community_rhbuild_numeric(self, deploy):
        build_info = deploy.StaticBuildInfo("community", "tentacle", "rhel-9")
        result = deploy.build_step_config(
            step_config={},
            repo="http://example.com/rpms",
            image="quay.io/ceph/ceph:v19.2.0",
            cloud_type="aws",
            build_info=build_info,
        )

        assert result["rhbuild"] == "9-rhel-9"
        assert result["product"] == "community"
        assert result["release"] == 9
        assert result["ibm_build"] is False

    def test_build_step_config_ibm_product(self, deploy):
        build_info = deploy.StaticBuildInfo("ibm", "9.1", "rhel-9")
        result = deploy.build_step_config(
            step_config={},
            repo="http://example.com/rpms",
            image="quay.io/ceph/ceph:v19.2.0",
            cloud_type="ibmc",
            build_info=build_info,
        )

        assert result["ibm_build"] is True
        assert result["product"] == "ibm"

    def test_build_step_config_preserves_existing_keys(self, deploy):
        build_info = deploy.StaticBuildInfo("redhat", "9.1", "rhel-9")
        step_config = {
            "base_url": "http://custom-repo.com",
            "cloud-type": "baremetal",
            "ceph_docker_registry": "myregistry.io",
        }
        result = deploy.build_step_config(
            step_config=step_config,
            repo="http://default.com",
            image="quay.io/ceph/ceph:latest",
            cloud_type="ibmc",
            build_info=build_info,
        )

        assert result["base_url"] == "http://custom-repo.com"
        assert result["cloud-type"] == "baremetal"
        assert result["ceph_docker_registry"] == "myregistry.io"

    def test_build_step_config_custom_config_keys(self, deploy):
        build_info = deploy.StaticBuildInfo("redhat", "9.1", "rhel-9")
        custom_dict = {
            "enable-fips-mode": True,
            "enable-firewall": False,
            "podman-auth-file": "/tmp/podman_auth",
            "parallel_spawn_interval": 10,
            "parallel_max_worker": 4,
        }
        result = deploy.build_step_config(
            step_config={},
            repo="http://example.com/rpms",
            image="quay.io/ceph/ceph:latest",
            cloud_type="ibmc",
            build_info=build_info,
            custom_config_dict=custom_dict,
        )

        assert result["enable_fips_mode"] is True
        assert result["enable_firewall"] is False
        assert result["podman_auth_file"] == "/tmp/podman_auth"
        assert result["parallel_spawn_interval"] == 10
        assert result["parallel_max_worker"] == 4


class TestBuildTestData:
    def test_build_test_data_from_list(self, deploy):
        custom_config_list = ["enable-fips-mode=true", "parallel_max_worker=4"]
        result = deploy.build_test_data(custom_config=custom_config_list)

        assert result["custom-config"] == custom_config_list
        assert result["custom-config-file"] is None
        assert result["custom_config_dict"] == {
            "enable-fips-mode": "true",
            "parallel_max_worker": "4",
        }

    def test_build_test_data_from_preparsed_dict(self, deploy):
        custom_dict = {"enable-fips-mode": "true"}
        result = deploy.build_test_data(
            custom_config=["enable-fips-mode=true"],
            custom_config_dict=custom_dict,
        )

        assert result["custom-config"] == ["enable-fips-mode=true"]
        assert result["custom-config-file"] is None
        assert result["custom_config_dict"] == {"enable-fips-mode": "true"}


def _full_ceph_conf_dict():
    conf = _valid_ceph_conf_dict()
    conf["prereq"] = {"skip_subscription": True}
    conf["cephadm"]["ceph_config"] = {
        "global": {"osd_pool_default_size": 2},
        "mon": {"mon_allow_pool_delete": True},
    }
    conf["cephadm"]["steps"].append(
        {"config": {"command": "add_hosts", "service": "host", "args": {}}}
    )
    conf["client"] = [
        {"id": "client.1", "node": "node4", "copy_admin_keyring": True},
        {
            "id": "client.2",
            "node": "node5",
            "copy_admin_keyring": False,
            "install_packages": ["ceph-common", "ceph-fuse"],
        },
    ]
    return conf


class TestBuildDeploySteps:
    def test_order_and_module_names(self, deploy):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        assert [s["module"] for s in steps] == [
            deploy.PREREQ_MODULE,
            deploy.CEPHADM_MODULE,
            deploy.CLIENT_MODULE,
            deploy.CLIENT_MODULE,
        ]
        assert deploy.PREREQ_MODULE == "install_prereq.py"
        assert deploy.CEPHADM_MODULE == "test_cephadm.py"
        assert deploy.CLIENT_MODULE == "test_client.py"
        assert [s["name"] for s in steps] == [
            "setup pre-requisites",
            "Deploy cluster using cephadm",
            "configure client client.1",
            "configure client client.2",
        ]
        for step in steps:
            assert step["desc"]
            assert step["abort-on-fail"] is True
            assert set(step) == {"name", "desc", "module", "config", "abort-on-fail"}

    def test_prereq_config_is_passed(self, deploy):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        assert steps[0]["config"] == {"skip_subscription": True}

    def test_absent_prereq_gives_empty_config(self, deploy):
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        assert steps[0]["module"] == deploy.PREREQ_MODULE
        assert steps[0]["config"] == {}

    def test_no_client_steps_when_absent_or_empty(self, deploy):
        conf = _valid_ceph_conf_dict()
        assert len(deploy.build_deploy_steps(conf)) == 2

        conf["client"] = []
        assert len(deploy.build_deploy_steps(conf)) == 2

    def test_client_defaults_and_explicit_packages(self, deploy):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        first, second = steps[2]["config"], steps[3]["config"]
        assert first["command"] == "add"
        assert first["install_packages"] == ["ceph-common"]
        assert first["node"] == "node4"
        assert first["copy_admin_keyring"] is True
        assert second["command"] == "add"
        assert second["install_packages"] == ["ceph-common", "ceph-fuse"]

    def test_ceph_config_injected_into_bootstrap_only(self, deploy):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        cephadm_config = steps[1]["config"]
        assert "ceph_config" not in cephadm_config
        bootstrap, add_hosts = [s["config"] for s in cephadm_config["steps"]]
        assert bootstrap["args"]["config"] == {
            "global": {"osd_pool_default_size": 2},
            "mon": {"mon_allow_pool_delete": True},
        }
        assert bootstrap["args"]["mon-ip"] == "node1"
        assert "config" not in add_hosts["args"]

    def test_ceph_config_injected_into_every_bootstrap_step(self, deploy):
        conf = _full_ceph_conf_dict()
        conf["cephadm"]["steps"].append(
            {"config": {"command": "bootstrap", "service": "cephadm"}}
        )
        steps = deploy.build_deploy_steps(conf)

        bootstraps = [
            s["config"]
            for s in steps[1]["config"]["steps"]
            if s["config"]["command"] == "bootstrap"
        ]
        assert len(bootstraps) == 2
        for bootstrap in bootstraps:
            assert bootstrap["args"]["config"]["global"] == {"osd_pool_default_size": 2}
        # every step owns its copy
        assert bootstraps[0]["args"]["config"] is not bootstraps[1]["args"]["config"]

    def test_ceph_config_merge_step_values_win(self, deploy):
        conf = _full_ceph_conf_dict()
        conf["cephadm"]["steps"][0]["config"]["args"]["config"] = {
            "global": {"osd_pool_default_size": 3, "public_network": "10.0.0.0/24"},
            "osd": {"osd_memory_target": 1},
        }
        steps = deploy.build_deploy_steps(conf)

        merged = steps[1]["config"]["steps"][0]["config"]["args"]["config"]
        assert merged == {
            "global": {"osd_pool_default_size": 3, "public_network": "10.0.0.0/24"},
            "mon": {"mon_allow_pool_delete": True},
            "osd": {"osd_memory_target": 1},
        }

    def test_no_ceph_config_leaves_bootstrap_untouched(self, deploy):
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        bootstrap = steps[1]["config"]["steps"][0]["config"]
        assert bootstrap["args"] == {"mon-ip": "node1"}

    def test_loaded_ceph_conf_not_mutated(self, deploy):
        conf = _full_ceph_conf_dict()
        snapshot = copy.deepcopy(conf)

        steps = deploy.build_deploy_steps(conf)
        # mutate what the modules would mutate
        steps[1]["config"]["steps"][0]["config"].pop("command")
        steps[2]["config"].pop("command")
        steps[0]["config"]["extra"] = 1
        steps[3]["config"]["install_packages"].append("x")

        assert conf == snapshot

    def test_steps_do_not_share_state_between_calls(self, deploy):
        conf = _full_ceph_conf_dict()
        first = deploy.build_deploy_steps(conf)
        first[1]["config"]["steps"].clear()

        second = deploy.build_deploy_steps(conf)
        assert len(second[1]["config"]["steps"]) == 2


def _make_step_module(rc=0, exc=None):
    mod = MagicMock()
    if exc is not None:
        mod.run.side_effect = exc
    else:
        mod.run.return_value = rc
    return mod


class TestRunDeploySteps:
    @pytest.fixture
    def run_ctx(self, deploy, tmp_path):
        """Common arguments plus the patches isolating the runner."""
        mods = {
            "install_prereq": _make_step_module(),
            "test_cephadm": _make_step_module(),
            "test_client": _make_step_module(),
        }
        cluster = MagicMock()
        ctx = {
            "mods": mods,
            "cluster": cluster,
            "kwargs": dict(
                ceph_cluster_dict={"ceph": cluster},
                clients=["win"],
                repo="http://example.com/rpms",
                image="quay.io/ceph/ceph:v19.2.0",
                cloud_type="ibmc",
                build_info=deploy.StaticBuildInfo("redhat", "9.1", "rhel-9"),
                test_data={"custom_config_dict": {}},
                run_dir=str(tmp_path),
                run_id="abc123",
            ),
        }
        importer = MagicMock(side_effect=lambda name: mods[name])
        with patch.object(deploy.importlib, "import_module", importer), patch.object(
            deploy.log, "configure_logger", return_value="/logs/step.log"
        ) as configure, patch.object(deploy.sys, "path", list(sys.path)):
            ctx["importer"] = importer
            ctx["configure"] = configure
            yield ctx

    def test_runs_all_steps_in_order(self, deploy, run_ctx):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        results = deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert [r["status"] for r in results] == ["Pass"] * 4
        assert [c.args[0] for c in run_ctx["importer"].call_args_list] == [
            "install_prereq",
            "test_cephadm",
            "test_client",
            "test_client",
        ]
        assert run_ctx["mods"]["test_client"].run.call_count == 2

    def test_keyword_arguments_passed_to_modules(self, deploy, run_ctx):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())
        kwargs = run_ctx["kwargs"]

        deploy.run_deploy_steps(steps, **kwargs)

        call = run_ctx["mods"]["install_prereq"].run.call_args.kwargs
        assert set(call) == {
            "ceph_cluster",
            "ceph_nodes",
            "config",
            "parallel",
            "test_data",
            "ceph_cluster_dict",
            "clients",
            "run_config",
        }
        assert call["ceph_cluster"] is run_ctx["cluster"]
        assert call["ceph_nodes"] is run_ctx["cluster"]
        assert call["ceph_cluster_dict"] is kwargs["ceph_cluster_dict"]
        assert call["clients"] == ["win"]
        assert call["test_data"] is kwargs["test_data"]
        assert call["parallel"] == []
        assert call["run_config"]["log_dir"] == kwargs["run_dir"]
        assert call["run_config"]["run_id"] == "abc123"
        assert call["run_config"]["log_link"] == "/logs/step.log"
        assert [c.args[0] for c in run_ctx["configure"].call_args_list] == [
            "setup_pre-requisites_0",
            "Deploy_cluster_using_cephadm_0",
            "configure_client_client.1_0",
            "configure_client_client.2_0",
        ]
        # build keys are added to the step config
        config = call["config"]
        assert config["skip_subscription"] is True
        assert config["base_url"] == "http://example.com/rpms"
        assert config["cloud-type"] == "ibmc"
        assert config["rhbuild"] == "9.1-rhel-9"
        assert config["manifest"] is kwargs["build_info"]

    def test_rhcs_version_set_on_cluster(self, deploy, run_ctx):
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert run_ctx["cluster"].rhcs_version == "9.1"

    def test_step_config_sections_not_mutated_by_run(self, deploy, run_ctx):
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())
        snapshot = copy.deepcopy([{k: v for k, v in s.items()} for s in steps])

        deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert steps == snapshot

    def test_stops_on_first_non_zero_rc(self, deploy, run_ctx):
        run_ctx["mods"]["test_cephadm"].run.return_value = 1
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        results = deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert [r["status"] for r in results] == ["Pass", "Failed"]
        run_ctx["mods"]["test_client"].run.assert_not_called()

    def test_stops_on_exception_without_traceback_at_error_level(self, deploy, run_ctx):
        run_ctx["mods"]["install_prereq"].run.side_effect = RuntimeError("boom")
        steps = deploy.build_deploy_steps(_full_ceph_conf_dict())

        with patch.object(deploy.log, "error") as err, patch.object(
            deploy.log, "debug"
        ) as dbg:
            results = deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert [r["status"] for r in results] == ["Failed"]
        run_ctx["mods"]["test_cephadm"].run.assert_not_called()
        assert any("boom" in str(c.args[0]) for c in err.call_args_list)
        assert not any("Traceback" in str(c.args[0]) for c in err.call_args_list)
        assert any("Traceback" in str(c.args[0]) for c in dbg.call_args_list)

    def test_skipped_rc_continues(self, deploy, run_ctx, capsys):
        run_ctx["mods"]["install_prereq"].run.return_value = -1
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        results = deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        assert [r["status"] for r in results] == ["Skipped", "Pass"]
        out = capsys.readouterr().out
        assert "Skipped" in out and "Pass" in out

    def test_summary_printed(self, deploy, run_ctx, capsys):
        run_ctx["mods"]["test_cephadm"].run.return_value = 1
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        out = capsys.readouterr().out
        assert "Pass     setup pre-requisites" in out
        assert "Failed   Deploy cluster using cephadm" in out

    def test_multi_cluster_runs_each_cluster_and_stops_on_failure(
        self, deploy, run_ctx
    ):
        cluster_a, cluster_b = MagicMock(), MagicMock()
        kwargs = dict(run_ctx["kwargs"])
        kwargs["ceph_cluster_dict"] = {"a": cluster_a, "b": cluster_b}
        steps = [
            {
                "name": "multi",
                "desc": "d",
                "module": "install_prereq.py",
                "clusters": {
                    "a": {"config": {"k": "va"}},
                    "b": {"config": {"k": "vb"}},
                },
                "abort-on-fail": True,
            }
        ]
        prereq = run_ctx["mods"]["install_prereq"]

        results = deploy.run_deploy_steps(steps, **kwargs)

        assert [r["status"] for r in results] == ["Pass"]
        calls = prereq.run.call_args_list
        assert [c.kwargs["ceph_cluster"] for c in calls] == [cluster_a, cluster_b]
        assert [c.kwargs["config"]["k"] for c in calls] == ["va", "vb"]

        prereq.run.reset_mock()
        prereq.run.return_value = 1
        results = deploy.run_deploy_steps(steps, **kwargs)
        assert [r["status"] for r in results] == ["Failed"]
        assert prereq.run.call_count == 1

    def test_module_paths_added_to_sys_path(self, deploy, run_ctx):
        steps = deploy.build_deploy_steps(_valid_ceph_conf_dict())

        deploy.run_deploy_steps(steps, **run_ctx["kwargs"])

        for sub in ("tests", "tests/misc_env", "tests/cephadm", "tests/ceph_installer"):
            assert os.path.join(deploy.REPO_ROOT, sub) in sys.path
