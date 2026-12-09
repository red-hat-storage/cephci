"""qdisc reboot gating for install_prereq.

The inventory cloud-init sets net.core.default_qdisc=netem, which
systemd-sysctl applies before the interfaces are configured on a fresh
boot. These tests verify that a node whose default-route interface
already runs netem is not rebooted, that a node with a different qdisc
still is, and that the qdisc probe fails closed (treated as "not
loaded") so an unreadable qdisc falls back to the reboot.
"""

from unittest.mock import DEFAULT, MagicMock, patch

from tests.misc_env import install_prereq


def _node(version_id="9.8"):
    node = MagicMock()
    node.hostname = "node-1"
    node.shortname = "node-1"
    node.distro_info = {
        "NAME": "Red Hat Enterprise Linux",
        "ID": "rhel",
        "VERSION_ID": version_id,
    }
    node.pkg_type = "rpm"
    node.role.role_list = ["mon"]
    return node


def _run_install_prereq(node, qdisc_loaded):
    """Run _install_prereq with the external world patched out.

    Returns the dict of mocks, including the qdisc probe mock.
    """
    probe = MagicMock(return_value=qdisc_loaded)
    with patch.multiple(
        "tests.misc_env.install_prereq",
        setup_subscription_manager=DEFAULT,
        subscription_manager_status=DEFAULT,
        enable_rhel_rpms=DEFAULT,
        config_ntp=DEFAULT,
        update_iptables=DEFAULT,
        registry_login=DEFAULT,
        enable_coredump=DEFAULT,
        _is_netem_qdisc_loaded=probe,
        reboot_node=DEFAULT,
    ) as mocks:
        install_prereq._install_prereq(node, skip_subscription=True, config=None)
    mocks["_is_netem_qdisc_loaded"] = probe
    return mocks


class TestQdiscRebootGate:
    def test_no_reboot_when_netem_already_loaded(self):
        node = _node()
        mocks = _run_install_prereq(node, qdisc_loaded=True)
        # The cloud-init sysctl already applied netem at first boot, so the
        # node must not pay a reboot cycle during setup.
        mocks["reboot_node"].assert_not_called()

    def test_reboot_when_qdisc_missing(self):
        node = _node()
        mocks = _run_install_prereq(node, qdisc_loaded=False)
        mocks["reboot_node"].assert_called_once_with(node)

    def test_rhel7_never_reboots_for_qdisc(self):
        node = _node(version_id="7.9")
        mocks = _run_install_prereq(node, qdisc_loaded=False)
        mocks["reboot_node"].assert_not_called()
        # The distro check short-circuits before the probe runs.
        mocks["_is_netem_qdisc_loaded"].assert_not_called()


class TestNetemQdiscProbe:
    def _probe(self, output=None, error=None):
        node = _node()
        if error is not None:
            node.exec_command.side_effect = error
        else:
            node.exec_command.return_value = (output, "")
        return install_prereq._is_netem_qdisc_loaded(node), node

    def test_netem_qdisc_detected(self):
        result, node = self._probe("qdisc netem 8001: root refcnt 2 limit 1000\n")
        assert result is True
        assert "tc qdisc show dev" in node.exec_command.call_args.kwargs["cmd"]

    def test_other_qdisc_not_detected(self):
        result, _ = self._probe("qdisc fq_codel 0: root cnt 100\n")
        assert result is False

    def test_probe_failure_fails_closed(self):
        result, _ = self._probe(error=RuntimeError("ssh closed"))
        assert result is False
