"""Unit tests for version-gated Crimson pre-req setup."""

import sys
from unittest.mock import MagicMock

import pytest

# Heavy optional deps are not required to validate rhbuild gating.
for _mod in (
    "cephci.utils.build_info",
    "kubernetes",
    "kubernetes.client",
    "kubernetes.config",
    "openshift",
    "IPython",
):
    sys.modules.setdefault(_mod, MagicMock())

from ceph.rados.core_workflows import RadosOrchestrator  # noqa: E402


def _make_rados_obj(rhbuild: str) -> RadosOrchestrator:
    node = MagicMock()
    node.config = {"rhbuild": rhbuild}
    node.cluster.get_nodes.return_value = [MagicMock()]
    node.shell = MagicMock(return_value=("", "", 0))
    return RadosOrchestrator(node=node)


def _shell_cmds(rados_obj: RadosOrchestrator):
    return [call.args[0][0] for call in rados_obj.node.shell.call_args_list]


@pytest.mark.parametrize("rhbuild", ["9.2", "9.2-rhel-9", "9.1"])
def test_setup_crimson_pre_req_uses_legacy_options_on_rhcs9(rhbuild):
    """RHCS 9.x must keep crimson_seastar_* / crimson_alien_* config keys."""
    rados_obj = _make_rados_obj(rhbuild)
    rados_obj.setup_crimson_pre_req()

    cmds = _shell_cmds(rados_obj)
    joined = "\n".join(cmds)
    assert (
        "enable_experimental_unrecoverable_data_corrupting_features' crimson" in joined
    )
    assert "ceph osd set-allow-crimson --yes-i-really-mean-it" in joined
    assert "osd_pool_default_crimson true" in joined
    assert "crimson_seastar_num_threads 1" in joined
    assert "crimson_alien_op_num_threads 6" in joined
    assert "crimson_cpu_num" not in joined
    assert "crimson_bluestore_num_threads" not in joined


@pytest.mark.parametrize("rhbuild", ["10.0", "10.0-rhel-10", "10.1"])
def test_setup_crimson_pre_req_uses_new_options_on_rhcs10(rhbuild):
    """RHCS 10+ must set crimson_cpu_num (and optional BlueStore threads)."""
    rados_obj = _make_rados_obj(rhbuild)
    rados_obj.setup_crimson_pre_req(crimson_cpu_num=2, crimson_bluestore_num_threads=4)

    cmds = _shell_cmds(rados_obj)
    joined = "\n".join(cmds)
    assert "crimson_cpu_num 2" in joined
    assert "crimson_bluestore_num_threads 4" in joined
    assert "crimson_seastar_num_threads" not in joined
    assert "crimson_alien_op_num_threads" not in joined


def test_setup_crimson_pre_req_rhcs10_aliases_legacy_kwargs():
    """Legacy kwarg names still feed 10.x config keys."""
    rados_obj = _make_rados_obj("10.0")
    rados_obj.setup_crimson_pre_req(
        crimson_seastar_num_threads=3, crimson_alien_op_num_threads=5
    )

    cmds = _shell_cmds(rados_obj)
    joined = "\n".join(cmds)
    assert "crimson_cpu_num 3" in joined
    assert "crimson_bluestore_num_threads 5" in joined
    assert "crimson_seastar_num_threads" not in joined


def test_setup_crimson_pre_req_enables_io_uring_on_rhcs10_when_disabled():
    """RHCS 10+ enables io_uring on OSD hosts when the sysctl is not 0."""
    rados_obj = _make_rados_obj("10.0-rhel-10")
    host = MagicMock()
    host.hostname = "node1"
    host.exec_command.return_value = ("2\n", "")
    rados_obj.ceph_cluster.get_nodes.return_value = [host]

    rados_obj.setup_crimson_pre_req(crimson_cpu_num=1, crimson_bluestore_num_threads=1)

    cmds = [call.kwargs["cmd"] for call in host.exec_command.call_args_list]
    assert cmds == [
        "sysctl -n kernel.io_uring_disabled",
        "sysctl -w kernel.io_uring_disabled=0",
    ]
    assert all(call.kwargs["sudo"] is True for call in host.exec_command.call_args_list)


def test_setup_crimson_pre_req_skips_io_uring_when_already_enabled():
    """Do not rewrite the sysctl when io_uring is already enabled."""
    rados_obj = _make_rados_obj("10.0")
    host = MagicMock()
    host.hostname = "node1"
    host.exec_command.return_value = ("0\n", "")
    rados_obj.ceph_cluster.get_nodes.return_value = [host]

    rados_obj.setup_crimson_pre_req(crimson_cpu_num=1)

    cmds = [call.kwargs["cmd"] for call in host.exec_command.call_args_list]
    assert cmds == ["sysctl -n kernel.io_uring_disabled"]


def test_setup_crimson_pre_req_does_not_touch_io_uring_on_rhcs9():
    """RHCS 9.x keeps the legacy thread options and does not change io_uring."""
    rados_obj = _make_rados_obj("9.2")
    rados_obj.setup_crimson_pre_req()

    roles = [
        call.kwargs.get("role")
        for call in rados_obj.ceph_cluster.get_nodes.call_args_list
    ]
    assert "osd" not in roles


def test_setup_crimson_pre_req_rhcs9_aliases_new_kwargs():
    """New kwarg names still feed 9.x config keys."""
    rados_obj = _make_rados_obj("9.2")
    rados_obj.setup_crimson_pre_req(crimson_cpu_num=2, crimson_bluestore_num_threads=8)

    cmds = _shell_cmds(rados_obj)
    joined = "\n".join(cmds)
    assert "crimson_seastar_num_threads 2" in joined
    assert "crimson_alien_op_num_threads 8" in joined
    assert "crimson_cpu_num" not in joined


@pytest.mark.parametrize(
    "tell_out,expected",
    [
        ("seastore", "seastore"),
        ({"osd_objectstore": "seastore"}, "seastore"),
        ({"value": "bluestore"}, "bluestore"),
        ({}, None),
        (None, None),
        (123, None),
    ],
)
def test_get_osd_objectstore_via_tell_parses_json_shapes(tell_out, expected):
    """Tell fallback must accept bare string or dict from run_ceph_command."""
    rados_obj = _make_rados_obj("10.0")
    rados_obj.run_ceph_command = MagicMock(return_value=tell_out)

    assert rados_obj._get_osd_objectstore_via_tell(0) == expected
    rados_obj.run_ceph_command.assert_called_once_with(
        cmd="ceph tell osd.0 config get osd_objectstore",
        client_exec=True,
    )


def test_verify_crimson_osds_uses_tell_when_metadata_omits_objectstore():
    """SeaStore often omits osd_objectstore in metadata; tell must supply it."""
    rados_obj = _make_rados_obj("10.0")
    rados_obj.get_daemon_metadata = MagicMock(
        return_value=[
            {"id": 0, "osd_type": "crimson"},
            {"id": 1, "osd_type": "crimson", "osd_objectstore": "seastore"},
        ]
    )
    rados_obj._get_osd_objectstore_via_tell = MagicMock(return_value="seastore")

    rados_obj.verify_crimson_osds(expected_objectstore="seastore")

    rados_obj._get_osd_objectstore_via_tell.assert_called_once_with(0)


def test_verify_crimson_osds_false_fails_when_tell_returns_none():
    """If tell fallback cannot parse, verify must raise (not pass silently)."""
    rados_obj = _make_rados_obj("10.0")
    rados_obj.get_daemon_metadata = MagicMock(
        return_value=[{"id": 0, "osd_type": "crimson"}]
    )
    rados_obj._get_osd_objectstore_via_tell = MagicMock(return_value=None)

    with pytest.raises(Exception, match="osd_objectstore"):
        rados_obj.verify_crimson_osds(expected_objectstore="seastore")
