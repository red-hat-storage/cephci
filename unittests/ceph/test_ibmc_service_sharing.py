"""Shared IBM service clients and DNS zone caching for the ibmc provisioner.

At fleet scale (200+ nodes) building one SDK client per node multiplied the
IAM token fetches and TLS handshakes against the IBM API edges, and every
node's DNS operations re-listed the DNS zones to resolve IDs that are
constant for the run. These tests verify that service clients are shared
per (kind, access key, service URL), that their connection pools are sized
for the provisioning worker concurrency, that a stalled TLS handshake fails
fast via a (connect, read) timeout tuple, that the DNS zone lookup is
resolved once per run, and that DNS record removal queries the node's
record by name instead of scanning the whole zone. The IBM SDK clients
perform no network calls at construction, so no network access is needed.
"""

from unittest.mock import MagicMock, patch

import pytest
from ibm_cloud_sdk_core.api_exception import ApiException

from compute import ibm_vpc
from compute.ibm_vpc import (
    _CONNECT_TIMEOUT,
    _DNS_ZONE_CACHE,
    _READ_TIMEOUT,
    _SERVICE_CLIENTS,
    _SERVICE_POOL_SIZE,
    CephVMNodeIBM,
    _resolve_dns_zone,
    get_dns_service,
    get_ibm_service,
)

ZONE_NAME = "qe.ceph.lab"
DNS_SVC_ID = "svc-guid"


def _mock_dns_zones():
    """A DNS service mock whose zone list mirrors the scale VPC conf."""
    service = MagicMock()
    service.list_dnszones.return_value.get_result.return_value = {
        "dnszones": [
            {"name": ZONE_NAME, "id": "zone-123", "instance_id": "inst-456"},
            {"name": "other.zone", "id": "zone-999", "instance_id": "inst-000"},
        ]
    }
    return service


class TestSharedServiceClients:
    def setup_method(self):
        _SERVICE_CLIENTS.clear()

    def test_same_key_returns_same_client(self):
        assert get_ibm_service("key", "https://vpc") is get_ibm_service(
            "key", "https://vpc"
        )
        assert get_dns_service("key") is get_dns_service("key")

    def test_different_keys_return_distinct_clients(self):
        assert get_ibm_service("key", "https://vpc") is not get_ibm_service(
            "key", "https://other"
        )
        assert get_ibm_service("key", "https://vpc") is not get_ibm_service(
            "key2", "https://vpc"
        )
        assert get_dns_service("key") is not get_dns_service("key2")

    def test_vpc_and_dns_clients_do_not_collide(self):
        url = "https://same.example.com/v1"
        assert get_ibm_service("key", url) is not get_dns_service("key", url)

    def test_nodes_share_the_service_clients(self):
        creds = {"accesskey": "key", "service_url": "https://vpc"}
        vm1 = CephVMNodeIBM(os_cred_ibm=creds)
        vm2 = CephVMNodeIBM(os_cred_ibm=creds)

        assert vm1.service is vm2.service
        assert vm1.dns_service is vm2.dns_service

    def test_timeout_is_a_connect_read_tuple(self):
        # A stalled TLS handshake must fail at the connect timeout instead
        # of blocking for the full read timeout.
        vpc = get_ibm_service("key", "https://vpc")
        assert vpc.http_config["timeout"] == (_CONNECT_TIMEOUT, _READ_TIMEOUT)
        dns = get_dns_service("key")
        assert dns.http_config["timeout"] == (_CONNECT_TIMEOUT, _READ_TIMEOUT)

    def test_connection_pool_is_sized_for_worker_concurrency(self):
        # The default requests pool (10) would discard connections once the
        # provisioning workers exceed it, forcing a handshake per call.
        dns = get_dns_service("key")
        adapter = dns.http_client.get_adapter("https://api.dns-svcs.cloud.ibm.com/v1")
        assert adapter.poolmanager.connection_pool_kw["maxsize"] == _SERVICE_POOL_SIZE

        vpc = get_ibm_service("key", "https://jp-tok.iaas.cloud.ibm.com/v1")
        adapter = vpc.http_client.get_adapter("https://jp-tok.iaas.cloud.ibm.com/v1")
        assert adapter.poolmanager.connection_pool_kw["maxsize"] == _SERVICE_POOL_SIZE


class TestResolveDnsZone:
    def setup_method(self):
        _DNS_ZONE_CACHE.clear()

    def test_returns_zone_and_instance_ids(self):
        assert _resolve_dns_zone(_mock_dns_zones(), DNS_SVC_ID, ZONE_NAME) == (
            "zone-123",
            "inst-456",
        )

    def test_zone_is_resolved_once_across_calls(self):
        service = _mock_dns_zones()
        for _ in range(3):
            _resolve_dns_zone(service, DNS_SVC_ID, ZONE_NAME)
        service.list_dnszones.assert_called_once_with(DNS_SVC_ID)

    def test_failed_resolution_is_not_cached(self):
        service = MagicMock()
        service.list_dnszones.side_effect = ApiException(code=500, message="boom")
        with pytest.raises(ApiException):
            _resolve_dns_zone(service, DNS_SVC_ID, ZONE_NAME)
        assert (DNS_SVC_ID, ZONE_NAME) not in _DNS_ZONE_CACHE

        # A later successful resolution is not poisoned by the failure.
        service.list_dnszones.side_effect = None
        service.list_dnszones.return_value.get_result.return_value = {
            "dnszones": [{"name": ZONE_NAME, "id": "zone-123", "instance_id": "i"}]
        }
        assert _resolve_dns_zone(service, DNS_SVC_ID, ZONE_NAME) == ("zone-123", "i")


class TestAddDnsRecordsUsesZoneCache:
    def setup_method(self):
        _DNS_ZONE_CACHE.clear()

    def test_zone_resolution_flows_into_record_calls(self):
        with patch("compute.ibm_vpc.get_ibm_service"), patch(
            "compute.ibm_vpc.get_dns_service"
        ):
            vm = CephVMNodeIBM(os_cred_ibm={"accesskey": "k", "service_url": "u"})

        with patch.object(
            ibm_vpc, "_resolve_dns_zone", return_value=("zone-123", "inst-456")
        ) as resolve, patch.object(
            vm, "_list_resource_records_page", return_value={}
        ) as list_page, patch.object(
            vm, "_create_resource_record"
        ) as create:
            vm._add_dns_records(
                zone_name=ZONE_NAME,
                dns_svc_id=DNS_SVC_ID,
                node_name="node1",
                node_ip="10.10.10.1",
            )

        resolve.assert_called_once_with(vm.dns_service, DNS_SVC_ID, ZONE_NAME)
        # No pre-existing records: one PTR lookup plus the direct A lookup.
        assert list_page.call_count == 2
        # New A and PTR records are created against the resolved zone.
        assert create.call_count == 2
        for call in create.call_args_list:
            assert call.kwargs["dns_zone_id"] == "zone-123"


class TestRemoveDnsRecordsByQuery:
    def setup_method(self):
        _DNS_ZONE_CACHE.clear()

    @staticmethod
    def _vm(node=None):
        with patch("compute.ibm_vpc.get_ibm_service"), patch(
            "compute.ibm_vpc.get_dns_service"
        ):
            vm = CephVMNodeIBM(os_cred_ibm={"accesskey": "k", "service_url": "u"})
        vm.node = node if node is not None else {"id": "vsi-1", "name": "node1"}
        return vm

    def test_queries_the_nodes_record_by_name(self):
        vm = self._vm()
        with patch.object(
            ibm_vpc, "_resolve_dns_zone", return_value=("zone-123", "inst-456")
        ), patch.object(
            vm, "_list_resource_records_page", return_value={}
        ) as list_page:
            vm.remove_dns_records(ZONE_NAME, DNS_SVC_ID)

        list_page.assert_called_once_with(
            dns_svc_id="inst-456",
            dns_zone_id="zone-123",
            limit=1,
            name="node1",
            type="A",
        )

    def test_deletes_linked_ptr_then_a_record(self):
        vm = self._vm()
        record = {
            "id": "rec-1",
            "name": "node1",
            "type": "A",
            "linked_ptr_record": {"id": "ptr-1", "name": "10.10.10.1"},
        }
        with patch.object(
            ibm_vpc, "_resolve_dns_zone", return_value=("zone-123", "inst-456")
        ), patch.object(
            vm,
            "_list_resource_records_page",
            return_value={"resource_records": [record]},
        ), patch.object(
            ibm_vpc, "retry_on_rate_limit"
        ) as retry:
            vm.remove_dns_records(ZONE_NAME, DNS_SVC_ID)

        assert retry.call_count == 2
        # The linked PTR is deleted before the A record, both against the
        # DNS service instance GUID with the resolved zone.
        assert retry.call_args_list[0].args[0] == vm.dns_service.delete_resource_record
        assert retry.call_args_list[0].kwargs == dict(
            instance_id=DNS_SVC_ID, dnszone_id="zone-123", record_id="ptr-1"
        )
        assert retry.call_args_list[1].kwargs == dict(
            instance_id=DNS_SVC_ID, dnszone_id="zone-123", record_id="rec-1"
        )

    def test_no_record_found_deletes_nothing(self):
        vm = self._vm()
        with patch.object(
            ibm_vpc, "_resolve_dns_zone", return_value=("zone-123", "inst-456")
        ), patch.object(
            vm, "_list_resource_records_page", return_value={}
        ), patch.object(
            ibm_vpc, "retry_on_rate_limit"
        ) as retry:
            vm.remove_dns_records(ZONE_NAME, DNS_SVC_ID)

        retry.assert_not_called()

    def test_node_without_a_name_skips_the_lookup(self):
        vm = self._vm(node={"id": "vsi-1"})
        with patch.object(ibm_vpc, "_resolve_dns_zone") as resolve, patch.object(
            vm, "_list_resource_records_page"
        ) as list_page:
            vm.remove_dns_records(ZONE_NAME, DNS_SVC_ID)

        resolve.assert_not_called()
        list_page.assert_not_called()

    def test_absent_node_returns_without_api_calls(self):
        vm = self._vm()
        vm.node = None
        with patch.object(ibm_vpc, "_resolve_dns_zone") as resolve:
            vm.remove_dns_records(ZONE_NAME, DNS_SVC_ID)

        resolve.assert_not_called()
