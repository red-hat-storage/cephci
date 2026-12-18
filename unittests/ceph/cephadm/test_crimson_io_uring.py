"""io_uring is a cephadm Crimson step, not part of the shared pre-req."""

from unittest.mock import MagicMock

from tests.cephadm.crimson_io_uring import enable_io_uring_on_osd_hosts


def _host(name, current):
    host = MagicMock()
    host.hostname = name
    host.exec_command.return_value = (current, "")
    return host


def test_enable_io_uring_sets_sysctl_when_disabled():
    """A lab image with io_uring disabled is switched to 0."""
    host = _host("node1", "2\n")

    enable_io_uring_on_osd_hosts([host])

    cmds = [call.kwargs["cmd"] for call in host.exec_command.call_args_list]
    assert cmds == [
        "sysctl -n kernel.io_uring_disabled",
        "sysctl -w kernel.io_uring_disabled=0",
    ]
    assert all(call.kwargs["sudo"] is True for call in host.exec_command.call_args_list)


def test_enable_io_uring_skips_write_when_already_enabled():
    """Do not rewrite the sysctl when io_uring is already enabled."""
    host = _host("node1", b"0\n")

    enable_io_uring_on_osd_hosts([host])

    cmds = [call.kwargs["cmd"] for call in host.exec_command.call_args_list]
    assert cmds == ["sysctl -n kernel.io_uring_disabled"]
