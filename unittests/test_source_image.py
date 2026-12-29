import os
import sys

import pytest
import yaml

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, REPO)

from cephci.utils.build_info import SourceImageManifest  # noqa: E402
from utility.utils import (  # noqa: E402
    _override_node_images,
    apply_image_name,
    check_source_image_options,
    override_cluster_image,
    persist_cluster_inventories,
    validate_source_image,
)

QCOW2 = "https://example.com/disk.qcow2"


@pytest.mark.parametrize(
    "image",
    [
        "https://example.com/disk.qcow2",
        "https://example.com/path/disk.ISO",
        "https://mirror.example/images/rhel.qcow2?x=1",
        "datasource://openshift-virtualization-os-images/rhel9",
        "datasource://ceph-ci--runtime-int/rocky10-iso",
    ],
)
def test_validate_source_image_accepts(image):
    validate_source_image(image)


@pytest.mark.parametrize(
    "image",
    [
        "",
        None,
        "http://example.com/disk.qcow2",
        "https://user:pass@mirror.example/images/rhel.qcow2",
        "https://.qcow2",
        "https://example.com/disk.raw",
        "https:///disk.qcow2",
        "ftp://example.com/disk.qcow2",
        "datasource://rhel9",
        "datasource://",
        "datasource:///ns/name",
        "datasource://ns/name/",
        "datasource://NS/name",
        "datasource://ns/Name",
        "docker://foo",
        "rhel9",
    ],
)
def test_validate_source_image_rejects(image):
    with pytest.raises(RuntimeError):
        validate_source_image(image)


def test_source_image_manifest_metadata():
    manifest = SourceImageManifest("ibm", "rhel-9", "source-image")
    assert manifest.product == "ibm"
    assert manifest.platform == "rhel-9"
    assert manifest.release == "source-image"
    assert manifest.repository is None


def test_source_image_manifest_build_info_fails_clearly():
    manifest = SourceImageManifest("ibm", "rhel-9", "source-image")
    with pytest.raises(RuntimeError, match="does not provide CephTestManifest"):
        _ = manifest.build_info
    with pytest.raises(RuntimeError, match="does not provide CephTestManifest"):
        _ = manifest.ceph_version
    with pytest.raises(RuntimeError, match="subscription repo id"):
        _ = manifest.repo_id


# --- option handling -------------------------------------------------------


def test_check_source_image_options_accepts_ocpvirt():
    check_source_image_options(QCOW2, "ocpvirt", {}, [])


@pytest.mark.parametrize("cloud", ["openstack", "ibmc", "baremetal", None])
def test_check_source_image_options_requires_ocpvirt(cloud):
    with pytest.raises(RuntimeError, match="requires --cloud ocpvirt"):
        check_source_image_options(QCOW2, cloud, {}, [])


@pytest.mark.parametrize(
    "flag",
    [
        "--rhs-ceph-repo",
        "--docker-registry",
        "--docker-image",
        "--docker-tag",
        "--upstream-build",
        "--product",
    ],
)
def test_check_source_image_options_rejects_conflicting_flag(flag):
    with pytest.raises(RuntimeError, match=f"mutually exclusive with {flag}"):
        check_source_image_options(QCOW2, "ocpvirt", {flag: "value"}, [])


def test_check_source_image_options_reports_every_conflict():
    args = {"--docker-image": "img", "--product": "ibm"}
    with pytest.raises(RuntimeError) as exc:
        check_source_image_options(QCOW2, "ocpvirt", args, [])
    assert "--docker-image" in str(exc.value)
    assert "--product" in str(exc.value)


def test_check_source_image_options_ignores_falsy_flag_values():
    args = {"--docker-image": None, "--product": "", "--upstream-build": False}
    check_source_image_options(QCOW2, "ocpvirt", args, [])


@pytest.mark.parametrize(
    "argv",
    [
        ["--build", "tier-0"],
        ["--build=tier-0"],
        ["--cloud", "ocpvirt", "--build", "released"],
    ],
)
def test_check_source_image_options_rejects_explicit_build(argv):
    # --build carries a docopt default, so the parsed args always hold a value;
    # only an explicit CLI occurrence may be treated as a conflict.
    args = {"--build": "released"}
    with pytest.raises(RuntimeError, match="mutually exclusive with --build"):
        check_source_image_options(QCOW2, "ocpvirt", args, argv)


def test_check_source_image_options_allows_default_build():
    args = {"--build": "released"}
    check_source_image_options(QCOW2, "ocpvirt", args, ["--cloud", "ocpvirt"])


def test_check_source_image_options_validates_image():
    with pytest.raises(RuntimeError, match="must be an https"):
        check_source_image_options("rhel9", "ocpvirt", {}, [])


# --- image-name overrides --------------------------------------------------


def test_apply_image_name_sets_instance_create():
    inventory = {}
    apply_image_name(inventory, QCOW2)
    assert inventory["instance"]["create"]["image-name"] == QCOW2


def test_apply_image_name_replaces_existing_value():
    inventory = {"instance": {"create": {"image-name": "rhel-9-latest"}}}
    apply_image_name(inventory, QCOW2)
    assert inventory["instance"]["create"]["image-name"] == QCOW2


def test_override_node_images_replaces_scalar():
    mapping = {"node1": {"image-name": "rhel-9"}, "node2": {"image-name": "rhel-9"}}
    _override_node_images(mapping, QCOW2)
    assert mapping["node1"]["image-name"] == QCOW2
    assert mapping["node2"]["image-name"] == QCOW2


def test_override_node_images_replaces_only_ocpvirt_key_of_dict():
    mapping = {"node1": {"image-name": {"ocpvirt": "rhel-9", "openstack": "osp-9"}}}
    _override_node_images(mapping, QCOW2)
    assert mapping["node1"]["image-name"]["ocpvirt"] == QCOW2
    assert mapping["node1"]["image-name"]["openstack"] == "osp-9"


def test_override_node_images_skips_unrelated_keys():
    mapping = {
        "inventory": "conf/inventory/x.yaml",
        "nodes": {"image-name": "rhel-9"},
        "node1a": {"image-name": "rhel-9"},
        "node1": {"role": ["mon"]},
    }
    _override_node_images(mapping, QCOW2)
    assert mapping["nodes"]["image-name"] == "rhel-9"
    assert mapping["node1a"]["image-name"] == "rhel-9"
    assert "image-name" not in mapping["node1"]


def test_override_cluster_image_replaces_cluster_level_key():
    # create_ocpvirt_ceph_nodes prefers the cluster key over the inventory, so
    # leaving it untouched would silently defeat --source-image.
    ceph_cluster = {"image-name": "rhel-9-latest", "node1": {"image-name": "rhel-9"}}
    override_cluster_image(ceph_cluster, QCOW2)
    assert ceph_cluster["image-name"] == QCOW2
    assert ceph_cluster["node1"]["image-name"] == QCOW2


def test_override_cluster_image_replaces_dict_cluster_level_key():
    ceph_cluster = {"image-name": {"ocpvirt": "rhel-9", "ibmc": "ibm-9"}}
    override_cluster_image(ceph_cluster, QCOW2)
    assert ceph_cluster["image-name"]["ocpvirt"] == QCOW2
    assert ceph_cluster["image-name"]["ibmc"] == "ibm-9"


def test_override_cluster_image_does_not_add_absent_key():
    # Absent means the inventory value applies, and apply_image_name sets it.
    ceph_cluster = {"node1": {"image-name": "rhel-9"}}
    override_cluster_image(ceph_cluster, QCOW2)
    assert "image-name" not in ceph_cluster


# --- inventory persistence -------------------------------------------------


def _tag_mutator(inventory):
    """Stand-in for a caller-supplied mutator such as configure_ssh_user."""
    inventory["setup"] = f"{inventory.get('setup', '')}\n# tagged"


def _write_inventory(path, image="rhel-9-latest"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        yaml.safe_dump(
            {"instance": {"create": {"image-name": image}}, "setup": "#cloud-config"},
            fh,
        )
    return path


def test_persist_cluster_inventories_is_a_noop_without_mutations(tmp_path):
    conf = {"globals": [{"ceph-cluster": {"inventory": "conf/inventory/a.yaml"}}]}
    persist_cluster_inventories(conf, str(tmp_path))
    assert conf["globals"][0]["ceph-cluster"]["inventory"] == "conf/inventory/a.yaml"
    assert os.listdir(tmp_path) == []


def test_persist_cluster_inventories_rewrites_and_repoints(tmp_path):
    src = _write_inventory(str(tmp_path / "src" / "ocpvirt-rhel-9.yaml"))
    conf = {"globals": [{"ceph-cluster": {"inventory": src}}]}
    run_dir = str(tmp_path / "run")
    os.makedirs(run_dir)

    persist_cluster_inventories(conf, run_dir, source_image=QCOW2)

    updated = conf["globals"][0]["ceph-cluster"]["inventory"]
    assert updated != src
    assert os.path.dirname(updated) == run_dir
    with open(updated) as fh:
        assert yaml.safe_load(fh)["instance"]["create"]["image-name"] == QCOW2
    # The source inventory is left untouched.
    with open(src) as fh:
        assert yaml.safe_load(fh)["instance"]["create"]["image-name"] == "rhel-9-latest"


def test_persist_cluster_inventories_keeps_same_basename_clusters_apart(tmp_path):
    # Two clusters whose inventories differ only by directory must not clobber
    # each other's rewritten copy.
    first = _write_inventory(str(tmp_path / "a" / "ocpvirt-rhel-9.yaml"), "image-a")
    second = _write_inventory(str(tmp_path / "b" / "ocpvirt-rhel-9.yaml"), "image-b")
    conf = {
        "globals": [
            {"ceph-cluster": {"name": "c1", "inventory": first}},
            {"ceph-cluster": {"name": "c2", "inventory": second}},
        ]
    }
    run_dir = str(tmp_path / "run")
    os.makedirs(run_dir)

    persist_cluster_inventories(conf, run_dir, mutators=[_tag_mutator])

    paths = [c["ceph-cluster"]["inventory"] for c in conf["globals"]]
    assert paths[0] != paths[1]
    with open(paths[0]) as fh:
        assert yaml.safe_load(fh)["instance"]["create"]["image-name"] == "image-a"
    with open(paths[1]) as fh:
        assert yaml.safe_load(fh)["instance"]["create"]["image-name"] == "image-b"


def test_persist_cluster_inventories_applies_both_mutations_in_one_pass(tmp_path):
    src = _write_inventory(str(tmp_path / "src" / "ocpvirt-rhel-9.yaml"))
    conf = {"globals": [{"ceph-cluster": {"inventory": src}}]}
    run_dir = str(tmp_path / "run")
    os.makedirs(run_dir)

    persist_cluster_inventories(
        conf,
        run_dir,
        mutators=[_tag_mutator],
        source_image=QCOW2,
    )

    updated = conf["globals"][0]["ceph-cluster"]["inventory"]
    # A second rewrite pass would nest the copies as inventory-N-inventory-N-*.
    assert os.path.basename(updated).count("inventory-") == 1
    with open(updated) as fh:
        loaded = yaml.safe_load(fh)
    # Both the source-image mutation and the caller's mutator landed in the
    # single rewritten copy.
    assert loaded["instance"]["create"]["image-name"] == QCOW2
    assert loaded["setup"] == "#cloud-config\n# tagged"


def test_persist_cluster_inventories_overrides_cluster_image_without_inventory(
    tmp_path,
):
    conf = {"globals": [{"ceph-cluster": {"image-name": "rhel-9-latest"}}]}
    persist_cluster_inventories(conf, str(tmp_path), source_image=QCOW2)
    assert conf["globals"][0]["ceph-cluster"]["image-name"] == QCOW2
