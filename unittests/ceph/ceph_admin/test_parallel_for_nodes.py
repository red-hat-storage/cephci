"""parallel_for_nodes fans ceph_admin's node loops out concurrently.

The bootstrap path (repo setup, package install, ceph.pub distribution,
podman-auth restore) ran one node at a time over SSH, which dominated the
wall-clock on large fleets. These tests verify that the pool is bounded,
the pacing knobs from --custom-config are honored, every node is spawned,
and no sleep paces the first node. Everything the helper touches (parallel,
sleep) is mocked, so no cluster is needed.
"""

from unittest.mock import MagicMock, patch

from ceph.ceph_admin.common import parallel_for_nodes
from ceph.parallel import DEFAULT_MAX_WORKERS

DEFAULT_TIMEOUT = 86400


def _nodes(count):
    return [MagicMock(hostname=f"node-{i}") for i in range(count)]


class TestParallelForNodes:
    def _run(self, nodes, config=None, func=None):
        """Run parallel_for_nodes; return the parallel, pool and sleep mocks."""
        with patch("ceph.ceph_admin.common.parallel") as parallel, patch(
            "ceph.ceph_admin.common.sleep"
        ) as sleep_mock:
            parallel_for_nodes(nodes, func or MagicMock(), config=config)
        pool = parallel.return_value.__enter__.return_value
        return parallel, pool, sleep_mock

    def test_pool_is_bounded_and_timeout_explicit(self):
        parallel, _, _ = self._run(_nodes(3))
        parallel.assert_called_once_with(
            max_workers=DEFAULT_MAX_WORKERS, timeout=DEFAULT_TIMEOUT
        )

    def test_every_node_is_spawned_in_order(self):
        nodes = _nodes(5)
        func = MagicMock()
        _, pool, _ = self._run(nodes, func=func)
        assert pool.spawn.call_count == 5
        for call, node in zip(pool.spawn.call_args_list, nodes):
            assert call.args[0] is func
            assert call.args[1] is node

    def test_default_has_no_pacing(self):
        _, _, sleep_mock = self._run(_nodes(4))
        sleep_mock.assert_not_called()

    def test_custom_config_sets_interval_and_workers(self):
        parallel, _, sleep_mock = self._run(
            _nodes(3), {"parallel_spawn_interval": "2", "parallel_max_worker": "50"}
        )
        parallel.assert_called_once_with(max_workers=50, timeout=DEFAULT_TIMEOUT)
        # one sleep between submissions, none before the first node
        assert sleep_mock.call_count == 2
        for call in sleep_mock.call_args_list:
            assert call.args[0] == 2.0

    def test_zero_interval_disables_pacing(self):
        parallel, _, sleep_mock = self._run(
            _nodes(3), {"parallel_spawn_interval": 0, "parallel_max_worker": 10}
        )
        parallel.assert_called_once_with(max_workers=10, timeout=DEFAULT_TIMEOUT)
        sleep_mock.assert_not_called()

    def test_none_config_uses_defaults(self):
        parallel, _, _ = self._run(_nodes(2), None)
        parallel.assert_called_once_with(
            max_workers=DEFAULT_MAX_WORKERS, timeout=DEFAULT_TIMEOUT
        )
