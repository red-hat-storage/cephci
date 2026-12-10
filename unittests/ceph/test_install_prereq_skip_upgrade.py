"""skip_os_upgrade flag resolution for install_prereq.

`yum -y upgrade` is the longest CDN-bound operation per node, so scale runs
against pre-patched images need to skip it. The flag is resolved inside
install_prereq.run() from the suite-YAML test config or the run's
custom-config (both spellings accepted). These tests verify the resolution
and that the resolved value reaches every spawned per-node setup.
Everything the module touches (parallel, install_prereq, time) is mocked,
so no cluster is needed.
"""

from unittest.mock import MagicMock, patch

from tests.misc_env import install_prereq


def _nodes(count):
    return [MagicMock(hostname=f"node-{i}") for i in range(count)]


class TestSkipOsUpgradeResolution:
    def _resolve(self, config=None, test_data=None, nodes=2):
        """Run install_prereq.run; return the spawned args per node."""
        with patch("tests.misc_env.install_prereq.parallel"), patch(
            "tests.misc_env.install_prereq.install_prereq"
        ) as install, patch("tests.misc_env.install_prereq.time"):
            install_prereq.run(
                ceph_nodes=_nodes(nodes),
                config=config if config is not None else {},
                test_data=test_data,
            )
        return [call.args for call in install.call_args_list]

    def test_default_runs_upgrade(self):
        for args in self._resolve():
            assert args[-1] is False

    def test_suite_yaml_config_bool(self):
        for args in self._resolve(config={"skip_os_upgrade": True}):
            assert args[-1] is True

    def test_custom_config_dict_true(self):
        for args in self._resolve(
            test_data={"custom_config_dict": {"skip_os_upgrade": "true"}}
        ):
            assert args[-1] is True

    def test_custom_config_dict_false_string_stays_false(self):
        # CLI-sourced values are strings; bool("false") would be truthy.
        for args in self._resolve(
            test_data={"custom_config_dict": {"skip_os_upgrade": "false"}}
        ):
            assert args[-1] is False

    def test_custom_config_list_and_hyphen_spelling(self):
        # --custom-config entries arrive as the pre-parsed dict key here or,
        # when only the raw list was stashed, as test_data["custom-config"].
        for args in self._resolve(
            test_data={"custom-config": ["skip-os-upgrade=true", "x=1"]}
        ):
            assert args[-1] is True

    def test_unrelated_custom_config_does_not_skip(self):
        for args in self._resolve(
            test_data={"custom_config_dict": {"ibm-build": "true"}}
        ):
            assert args[-1] is False
