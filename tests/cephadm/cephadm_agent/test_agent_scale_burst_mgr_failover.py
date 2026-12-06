"""
TC-B5 — Mgr failover under client IO: agent status + timed check-host.

Runs while the TC-B3 client workers are still doing 70/30 IO:

  1. `ceph mgr fail` on the active mgr (timed)
  2. wait for the new active mgr
  3. agent status post-failover:
     - all agent daemons back to N/N running
     - a zone-spread sample of agents retargeted to the new mgr IP
       (agent.json target_ip)
     - CEPHADM_AGENT_DOWN (if raised by the retarget window) clears within
       agent_down_clear_timeout
  4. `time cephadm check-host` on the new active mgr host plus one osd host
     per zone — the host-management path cost after the failover (the new
     active mgr must re-establish management of every host; #73854's
     per-phase check-host timings appear in the captured output)
"""

from __future__ import annotations

import time
from typing import List

from cephadm_agent.helpers import AGENT_HEALTH_WARNING, log, wait_for_health_warning
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    get_node_for_host,
    nodes_with_role,
    retarget_sample_hosts,
    run_burst_case,
    running_agent_hostnames,
    utc_now,
    wait_for_agents_running,
    zone_of,
)
from cephadm_agent.utils.scale_helpers import (
    get_active_mgr_hostname,
    get_active_mgr_ip,
    get_active_mgr_name,
    time_check_host_on_nodes,
    wait_for_agents_retarget,
    wait_for_mgr_active_change,
)


def _check_host_nodes(ceph_cluster, installer, scale) -> List:
    """New active mgr host first, then one osd host per zone."""
    nodes = []
    new_host = get_active_mgr_hostname(installer)
    if new_host:
        node = get_node_for_host(ceph_cluster, new_host)
        if node is not None:
            nodes.append(node)
    per_zone = int(scale.get("check_host_per_zone") or 1)
    for zone in scale["zones"]:
        picked = 0
        for node in nodes_with_role(ceph_cluster, "osd"):
            if picked >= per_zone:
                break
            if zone_of(node) == zone and node not in nodes:
                nodes.append(node)
                picked += 1
    log.info(
        "check-host sample: {0}".format([getattr(n, "hostname", "") for n in nodes])
    )
    return nodes


def execute_tc_b5(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    log.info("=== TC-B5: mgr failover under IO — agent status + check-host ===")
    expected_hosts = int(scale["expected_hosts"])

    agents_before = running_agent_hostnames(installer)
    if len(agents_before) < expected_hosts:
        raise AssertionError(
            "agents running {0}/{1} before failover".format(
                len(agents_before), expected_hosts
            )
        )

    # ---- 1. fail the active mgr (timed) ---------------------------------
    old_active = get_active_mgr_name(installer)
    assert old_active, "No active mgr before failover"
    log.info("Failing active mgr: {0}".format(old_active))
    orch.timed_orch(
        "ceph mgr fail {0}".format(old_active), name="tcB5_mgr_fail"
    )
    fo = wait_for_mgr_active_change(
        installer, old_active, timeout=float(scale["mgr_failover_timeout"])
    )
    fo.name = "tcB5_mgr_new_active"
    timings.append(fo)
    log.info(
        "New active mgr: {0} (after {1}s)".format(fo.meta.get("new"), fo.seconds)
    )

    # ---- 2. agent status post-failover ----------------------------------
    a_run = wait_for_agents_running(
        installer, expected_hosts, timeout=float(scale["agent_status_timeout"])
    )
    a_run.name = "tcB5_agents_running_post_fo"
    timings.append(a_run)

    new_ip = get_active_mgr_ip(installer)
    assert new_ip, "Could not resolve new active mgr IP"
    sample = retarget_sample_hosts(ceph_cluster, installer, scale)
    ret = wait_for_agents_retarget(
        installer,
        ceph_cluster,
        new_ip,
        sample_hosts=sample,
        timeout=float(scale["retarget_timeout"]),
    )
    ret.name = "tcB5_agents_retarget"
    timings.append(ret)

    # transient AGENT_DOWN from the retarget window must clear
    cleared = wait_for_health_warning(
        installer,
        AGENT_HEALTH_WARNING,
        timeout=int(scale["agent_down_clear_timeout"]),
        interval=30,
        expect_present=False,
    )
    if not cleared:
        raise AssertionError(
            "CEPHADM_AGENT_DOWN still present {0}s after mgr failover "
            "(retarget incomplete?)".format(scale["agent_down_clear_timeout"])
        )
    downs = monitor.agent_down_events()
    log.info(
        "CEPHADM_AGENT_DOWN observed {0} time(s) during the failover window; "
        "cleared".format(len(downs))
    )

    # ---- 3. time `cephadm check-host` ------------------------------------
    ch_rec = TimingRecord(name="tcB5_check_host_total", started_at=utc_now())
    t_ch = time.time()
    check_nodes = _check_host_nodes(ceph_cluster, installer, scale)
    if not check_nodes:
        raise AssertionError("no hosts resolved for the check-host sample")
    check_hosts = time_check_host_on_nodes(check_nodes, timings, "tcB5_check_host")
    ch_rec.finish(
        t_ch,
        hosts=[c["host"] for c in check_hosts],
        per_host=[round(c["seconds"], 2) for c in check_hosts],
    )
    timings.append(ch_rec)

    log.info(
        "PASS TC-B5: mgr {0} -> {1} active_in={2}s agents={3}/{4} "
        "retarget={5}s ({6} sampled) check-host per host={7}".format(
            fo.meta.get("old"),
            fo.meta.get("new"),
            fo.seconds,
            len(running_agent_hostnames(installer)),
            expected_hosts,
            ret.seconds,
            len(sample),
            [round(c["seconds"], 2) for c in check_hosts],
        )
    )
    return {
        "mgr_failover_sec": fo.seconds,
        "agents_post_fo": len(running_agent_hostnames(installer)),
        "retarget_sec": ret.seconds,
        "retarget_sampled": len(sample),
        "agent_down_events_during_fo": len(downs),
        "check_host": check_hosts,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B5 mgr failover under IO (runs between TC-B3/TC-B4)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB5",
        execute=execute_tc_b5,
        watch_health=True,
        check_agent_down=False,  # transient AGENT_DOWN handled + asserted above
    )
