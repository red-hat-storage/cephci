"""Node-setup pacing for install_prereq at fleet scale.

The historical fixed 20s stagger between node spawns capped setup throughput
at three nodes a minute -- ~85 minutes of submission delay alone on a
249-node run -- and the unbounded worker pool sized itself by the runner's
CPU count, so the same suite paced differently per machine. These tests
verify that run() bounds the pool explicitly, spaces spawns by a
configurable interval, and spawns every node. Everything the module touches
(parallel, install_prereq, time) is mocked, so no cluster is needed.
"""

from unittest.mock import MagicMock, patch

from tests.misc_env import install_prereq

DEFAULT_INTERVAL = 2.0
DEFAULT_MAX_WORKERS = 50
DEFAULT_TIMEOUT = 86400


def _nodes(count):
    return [MagicMock(hostname=f"node-{i}") for i in range(count)]


class TestInstallPrereqThrottle:
    def _run(self, nodes, config=None):
        """Run install_prereq.run; return the parallel, pool and time mocks."""
        with patch(
            "tests.misc_env.install_prereq.parallel"
        ) as parallel, patch(
            "tests.misc_env.install_prereq.install_prereq"
        ) as install, patch(
            "tests.misc_env.install_prereq.time"
        ) as time_mock:
            install_prereq.run(
                ceph_nodes=nodes, config=config if config is not None else {}
            )
        pool = parallel.return_value.__enter__.return_value
        return parallel, pool, install, time_mock

    def test_pool_is_bounded_and_timeout_explicit(self):
        parallel, _, _, _ = self._run(_nodes(3))
        parallel.assert_called_once_with(
            max_workers=DEFAULT_MAX_WORKERS, timeout=DEFAULT_TIMEOUT
        )

    def test_every_node_is_spawned(self):
        nodes = _nodes(5)
        _, pool, install, _ = self._run(nodes)
        assert pool.spawn.call_count == 5
        # Each spawn submits the per-node setup for one of the nodes.
        for call in pool.spawn.call_args_list:
            assert call.args[0] is install
            assert call.args[1] in nodes

    def test_default_interval_spaces_spawns(self):
        _, _, _, time_mock = self._run(_nodes(4))
        assert time_mock.sleep.call_count == 4
        for call in time_mock.sleep.call_args_list:
            assert call.args[0] == DEFAULT_INTERVAL

    def test_config_overrides_interval_and_workers(self):
        parallel, _, _, time_mock = self._run(
            _nodes(3), {"spawn_interval": 0, "max_workers": 10}
        )
        parallel.assert_called_once_with(max_workers=10, timeout=DEFAULT_TIMEOUT)
        time_mock.sleep.assert_not_called()

    def test_slow_interval_is_honored(self):
        _, _, _, time_mock = self._run(_nodes(2), {"spawn_interval": 20})
        assert time_mock.sleep.call_count == 2
        for call in time_mock.sleep.call_args_list:
            assert call.args[0] == 20
