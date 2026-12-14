import importlib.util
import os
import pickle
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


class TestValidateInputs:
    def test_valid_inputs(self, deploy, tmp_path):
        result = deploy.validate_inputs(_args(tmp_path))

        assert result["cloud_type"] == "ibmc"
        assert result["instances_name"] == "my-vms"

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


class TestStoreClusterState:
    def test_round_trip(self, deploy, tmp_path):
        target = tmp_path / "cluster.pkl"

        deploy.store_cluster_state({"ceph": ["node1"]}, str(target))

        with open(target, "rb") as fh:
            assert pickle.load(fh) == {"ceph": ["node1"]}
        assert [p.name for p in tmp_path.iterdir()] == ["cluster.pkl"]

    def test_failure_keeps_no_partial_file(self, deploy, tmp_path):
        target = tmp_path / "cluster.pkl"

        with patch.object(deploy.pickle, "dump", side_effect=RuntimeError("boom")):
            with pytest.raises(RuntimeError):
                deploy.store_cluster_state({}, str(target))

        assert list(tmp_path.iterdir()) == []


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

    def test_success_stores_state(self, deploy, tmp_path):
        args = self._run_args(tmp_path)
        node = MagicMock(vmname="vm1", ip_address="10.0.0.1", role=["mon"])
        cluster_dict = {"ceph": [node]}

        with patch.object(
            deploy, "create_nodes", return_value=(cluster_dict, [])
        ) as create_nodes, patch.object(deploy, "store_cluster_state") as store:
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 0

        assert create_nodes.call_args.args[4:6] == ("ibmc", "my-vms")
        store.assert_called_once_with(cluster_dict, args["--store-file"])

    def test_provisioning_failure_returns_failure(self, deploy, tmp_path):
        args = self._run_args(tmp_path)

        with patch.object(
            deploy, "create_nodes", side_effect=RuntimeError("cloud down")
        ), patch.object(deploy, "store_cluster_state") as store:
            with patch.object(deploy, "load_file", return_value={"globals": []}):
                assert deploy.run(args) == 1

        store.assert_not_called()
