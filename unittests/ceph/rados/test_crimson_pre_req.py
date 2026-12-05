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


def test_setup_crimson_pre_req_rhcs9_aliases_new_kwargs():
    """New kwarg names still feed 9.x config keys."""
    rados_obj = _make_rados_obj("9.2")
    rados_obj.setup_crimson_pre_req(crimson_cpu_num=2, crimson_bluestore_num_threads=8)

    cmds = _shell_cmds(rados_obj)
    joined = "\n".join(cmds)
    assert "crimson_seastar_num_threads 2" in joined
    assert "crimson_alien_op_num_threads 8" in joined
    assert "crimson_cpu_num" not in joined
