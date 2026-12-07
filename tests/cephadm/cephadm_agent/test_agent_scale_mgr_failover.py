"""
TC2 — Mgr failover + agent retarget.

Requires TC1 bring-up (or an already-scaled cluster). Fails active mgr, times
new active election and agent HTTPS retarget under background RGW/NFS/rados IO.
Times `cephadm check-host` on the new active mgr host + a sample of agent
hosts (the host-management path cost after the failover). Fails on
CEPHADM_AGENT_DOWN samples during the case.
"""

from __future__ import annotations

from typing import Any, Dict, List

from cephadm_agent.helpers import get_node_for_host, log, shell
from cephadm_agent.utils.scale_helpers import (
    get_active_mgr_hostname,
    get_active_mgr_ip,
    get_active_mgr_name,
    running_agent_hostnames,
    time_check_host_on_nodes,
    wait_for_agents_retarget,
    wait_for_mgr_active_change,
)
from cephadm_agent.utils.scale_regression_ops import ensure_standby_mgr, run_scale_case


def execute_tc2(ceph_cluster, installer, scale: Dict[str, Any], timings: List):
    log.info("=== TC2: Mgr failover + agent retarget ===")
    ensure_standby_mgr(installer)

    old_active = get_active_mgr_name(installer)
    assert old_active, "No active mgr before failover"
    log.info("Failing active mgr: {0}".format(old_active))

    shell(installer, "ceph mgr fail {0}".format(old_active))
    fo = wait_for_mgr_active_change(
        installer, old_active, timeout=scale["mgr_failover_timeout"]
    )
    timings.append(fo)

    new_ip = get_active_mgr_ip(installer)
    assert new_ip, "Could not resolve new active mgr IP"
    log.info("New active mgr IP: {0}".format(new_ip))

    hosts = sorted(running_agent_hostnames(installer))
    limit = int(scale.get("retarget_sample_limit") or 0)
    if limit > 0:
        hosts = hosts[:limit]

    ret = wait_for_agents_retarget(
        installer,
        ceph_cluster,
        new_ip,
        sample_hosts=hosts,
        timeout=scale["retarget_timeout"],
    )
    timings.append(ret)

    # time `cephadm check-host` after the failover: the new active mgr host
    # first (it must re-establish management of every host), then a sample
    # of agent hosts.
    check_nodes = []
    new_host = get_active_mgr_hostname(installer)
    if new_host:
        node = get_node_for_host(ceph_cluster, new_host)
        if node is not None:
            check_nodes.append(node)
    sample = int(scale.get("check_host_sample") or 3)
    for hostname in sorted(running_agent_hostnames(installer)):
        if len(check_nodes) >= sample:
            break
        node = get_node_for_host(ceph_cluster, hostname)
        if node is not None and node not in check_nodes:
            check_nodes.append(node)
    check_hosts = time_check_host_on_nodes(check_nodes, timings, "tc2_check_host")

    log.info(
        "PASS TC2: mgr {0} -> {1} active_in={2}s retarget={3}s "
        "check-host={4}".format(
            fo.meta.get("old"),
            fo.meta.get("new"),
            fo.seconds,
            ret.seconds,
            [round(c["seconds"], 2) for c in check_hosts],
        )
    )
    return {
        "mgr_failover_sec": fo.seconds,
        "retarget_sec": ret.seconds,
        "check_host": check_hosts,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC2 mgr failover + agent retarget under IO + health watch."""
    return run_scale_case(
        ceph_cluster,
        kw,
        case_id="tc2",
        execute=execute_tc2,
        watch_health=True,
        start_workloads=True,
        check_agent_down=True,
    )
