"""Spawn throttling for the ibmc provisioner.

Node spawns must not be serialized behind a delay that grows with the fleet
size, yet a large fleet must not fail the run when IBM Cloud pushes back
with HTTP 429. The provisioner paces spawns at a constant interval, bounds
the worker pool, and the SDK calls absorb rate-limit responses with backoff
(honoring the Retry-After header when provided). These tests mock the IBM
SDK so no network access is needed.
"""

from unittest.mock import MagicMock, call, patch

import pytest
from ibm_cloud_sdk_core.api_exception import ApiException

from ceph.utils import (
    cleanup_ibmc_ceph_nodes,
    create_ibmc_ceph_nodes,
    process_ibmc_custom_config,
)
from compute.ibm_vpc import RATE_LIMIT_TRIES, retry_on_rate_limit

from .test_ibmc_datacenter_affinity import (
    IBM_CREDS,
    INVENTORY,
    PLATFORM,
    _cluster_conf,
)


def _rate_limited(code=429, retry_after=None):
    exception = ApiException(code=code, message="boom")
    if retry_after is not None:
        exception.http_response = MagicMock()
        exception.http_response.headers = {"Retry-After": str(retry_after)}
    return exception


class TestRetryOnRateLimit:
    def test_success_passthrough(self):
        fn = MagicMock(return_value="resp")
        with patch("compute.ibm_vpc.sleep") as sleep:
            assert retry_on_rate_limit(fn, "a", k=1) == "resp"
        fn.assert_called_once_with("a", k=1)
        sleep.assert_not_called()

    def test_honors_retry_after_header(self):
        fn = MagicMock(side_effect=[_rate_limited(retry_after=7), "resp"])
        with patch("compute.ibm_vpc.sleep") as sleep:
            assert retry_on_rate_limit(fn) == "resp"
        sleep.assert_called_once_with(7)

    def test_long_retry_after_honored_in_full(self):
        """A long cooldown is slept in full and does not burn attempts."""
        fn = MagicMock(side_effect=[_rate_limited(retry_after=300), "resp"])
        with patch("compute.ibm_vpc.sleep") as sleep:
            assert retry_on_rate_limit(fn) == "resp"
        sleep.assert_called_once_with(300)

    def test_retry_after_total_cooldown_is_bounded(self):
        """Honored cooldowns stop after RATE_LIMIT_MAX_WAIT; the blind-retry
        attempt budget then applies and eventually gives up."""
        from compute.ibm_vpc import RATE_LIMIT_MAX_WAIT

        fn = MagicMock(side_effect=_rate_limited(retry_after=300))
        with patch("compute.ibm_vpc.sleep") as sleep:
            with pytest.raises(ApiException):
                retry_on_rate_limit(fn)
        honored = [c for c in sleep.call_args_list if c.args[0] == 300]
        assert len(honored) == RATE_LIMIT_MAX_WAIT // 300

    def test_exponential_backoff_without_retry_after(self):
        fn = MagicMock(side_effect=[_rate_limited()] * 4 + ["resp"])
        with patch("compute.ibm_vpc.sleep") as sleep:
            assert retry_on_rate_limit(fn) == "resp"
        assert sleep.call_args_list == [call(5), call(10), call(20), call(40)]

    def test_non_rate_limit_error_raises_immediately(self):
        fn = MagicMock(side_effect=ApiException(code=404, message="nope"))
        with patch("compute.ibm_vpc.sleep") as sleep:
            with pytest.raises(ApiException):
                retry_on_rate_limit(fn)
        sleep.assert_not_called()

    def test_persistent_rate_limit_gives_up(self):
        fn = MagicMock(side_effect=_rate_limited())
        with patch("compute.ibm_vpc.sleep"):
            with pytest.raises(ApiException):
                retry_on_rate_limit(fn)
        assert fn.call_count == RATE_LIMIT_TRIES


class TestProcessIbmcCustomConfigThrottle:
    @patch("ceph.utils.random.choice", return_value="jp-tok-1")
    def test_throttle_overrides_parsed(self, _choice):
        platform = process_ibmc_custom_config(
            [
                "ibmc_vpc=vpc-scale-tokyo",
                "ibmc_spawn_interval=0.5",
                "ibmc_max_workers=25",
            ]
        )
        assert platform["spawn_interval"] == 0.5
        assert platform["max_workers"] == 25

    @patch("ceph.utils.random.choice", return_value="jp-tok-1")
    def test_defaults_without_overrides(self, _choice):
        platform = process_ibmc_custom_config(["ibmc_vpc=vpc-scale-tokyo"])
        assert "spawn_interval" not in platform
        assert "max_workers" not in platform


class TestCreateIbmcCephNodesThrottle:
    def _create(self, nodes, platform=PLATFORM):
        """Run create_ibmc_ceph_nodes; return the parallel and sleep mocks."""
        from .test_ibmc_datacenter_affinity import _FakeParallel

        parallel = _FakeParallel()
        with patch("ceph.utils.process_ibmc_custom_config", return_value=platform):
            with patch("ceph.utils.parallel", return_value=parallel) as parallel_mock:
                with patch("ceph.utils.sleep") as sleep:
                    create_ibmc_ceph_nodes(
                        _cluster_conf(nodes), INVENTORY, IBM_CREDS, "run-1"
                    )
        return parallel_mock, sleep

    def test_constant_spawn_interval_and_pool_width(self):
        """Spawns are paced by a constant interval, not a growing delay."""
        nodes = {
            "node1": {"role": ["mon"]},
            "node2": {"role": ["osd"], "location": "jp-tok-2"},
            "node3": {"role": ["osd"], "location": "jp-tok-3"},
            "node4": {"role": ["client"]},
        }
        parallel_mock, sleep = self._create(nodes)

        # the first node spawns immediately, each subsequent one after 1s
        # (previously: 5s, 10s, 15s of cumulative delay)
        assert sleep.call_args_list == [call(1.0), call(1.0), call(1.0)]
        parallel_mock.assert_called_once_with(max_workers=50)

    def test_throttle_overrides(self):
        platform = dict(PLATFORM, spawn_interval=0.25, max_workers=7)
        parallel_mock, sleep = self._create(
            {"node1": {"role": ["mon"]}, "node2": {"role": ["client"]}},
            platform=platform,
        )
        assert sleep.call_args_list == [call(0.25)]
        parallel_mock.assert_called_once_with(max_workers=7)


class _FakeCleanupParallel:
    """Capture the removal spawns instead of deleting VMs."""

    def __init__(self):
        self.spawned = []

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def spawn(self, fn, *args, **kwargs):
        self.spawned.append((fn, args))


class TestCleanupIbmcCephNodesThrottle:
    def _cleanup(self, n_instances, platform=PLATFORM):
        """Run cleanup_ibmc_ceph_nodes; return the observed mocks."""
        instances = [
            {"name": f"ceph-run-1-node{i+1}", "id": f"vsi-{i+1}"}
            for i in range(n_instances)
        ]
        list_resp = MagicMock()
        list_resp.get_status_code.return_value = 200
        list_resp.get_result.return_value = {"instances": instances}

        client = MagicMock()
        client.list_instances.return_value = list_resp
        parallel = _FakeCleanupParallel()
        with patch("ceph.utils.process_ibmc_custom_config", return_value=platform):
            with patch("ceph.utils.get_ibm_service", return_value=client):
                with patch("ceph.utils.CephVMNodeIBM") as node_cls:
                    with patch("ceph.utils.parallel", return_value=parallel) as par:
                        with patch("ceph.utils.sleep") as sleep:
                            cleanup_ibmc_ceph_nodes(IBM_CREDS, "ceph-run-1")
        return node_cls, par, sleep, parallel

    def test_constant_removal_interval_and_pool_width(self):
        """Removals are paced by a constant interval, not a growing delay."""
        node_cls, parallel_mock, sleep, parallel = self._cleanup(3)

        # the first removal starts immediately, each subsequent one after 3s
        # -- the historical Cloudflare-safe pacing (previously: 3s, 6s of
        # cumulative delay)
        assert sleep.call_args_list == [call(3.0), call(3.0)]
        parallel_mock.assert_called_once_with(max_workers=50)
        assert node_cls.call_count == 3
        # one removal spawn per discovered instance
        assert len(parallel.spawned) == 3
        for fn, _args in parallel.spawned:
            assert fn == node_cls.return_value.delete

    def test_throttle_overrides_apply_to_cleanup(self):
        platform = dict(PLATFORM, spawn_interval=0.5, max_workers=9)
        _node_cls, parallel_mock, sleep, _parallel = self._cleanup(2, platform=platform)
        assert sleep.call_args_list == [call(0.5)]
        parallel_mock.assert_called_once_with(max_workers=9)


class TestIbmVpcDeleteRateLimit:
    def test_delete_retries_on_rate_limit(self):
        """A rate-limited delete_instance is retried, not failed."""
        with patch("compute.ibm_vpc.get_ibm_service"), patch(
            "compute.ibm_vpc.get_dns_service"
        ):
            from compute.ibm_vpc import CephVMNodeIBM

            vm = CephVMNodeIBM(os_cred_ibm={"accesskey": "k", "service_url": "u"})
        vm.node = {"id": "vsi-1", "name": "node1"}
        vm.service = MagicMock()

        accepted = MagicMock()
        accepted.get_status_code.return_value = 204
        vm.service.delete_instance.side_effect = [_rate_limited(), accepted]
        # the instance is gone once the delete is accepted (SDK raises 404)
        vm.service.get_instance.side_effect = ApiException(code=404, message="gone")
        vm.remove_dns_records = MagicMock()

        with patch("compute.ibm_vpc.sleep"):
            vm.delete(zone_name="qe.ceph.lab", dns_svc_id="dns-1")

        assert vm.service.delete_instance.call_count == 2
        # delete() removes DNS records up front and re-checks after the
        # instance is confirmed gone; both passes use the zone/service ids
        vm.remove_dns_records.assert_called_with("qe.ceph.lab", "dns-1")
