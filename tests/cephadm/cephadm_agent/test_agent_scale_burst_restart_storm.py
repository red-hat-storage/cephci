"""
TC-B6 / TC-E2b — Fleet agent restart storm (coverage-gap to-do 16).

Restart the agent systemd service on a slice of the running fleet —
~10% by default, zone-spread — as simultaneously as batching allows, while
the client IO keeps running, then gate on fleet convergence:

  * N/N agents running again (orch ps)
  * CEPHADM_AGENT_DOWN (if it was raised) clears within
    agent_down_clear_timeout
  * every restarted agent still targets the active mgr in its agent.json
    (a restart must not lose targeting) within the retarget timeout
  * B8: post-storm orch ps agent versions are real (not `<unknown>`)
  * agent-stats first/last deltas over the case (reports resumed,
    ack-fanout evidence) are recorded and reported

The storm deliberately downs agents, so the suite-wide agent-down gate is
off for this case (check_agent_down=False); the BackgroundMonitor still
records the AGENT_DOWN samples for the report. High signal for the
retarget/ack-fanout machinery at fleet scale — cheap to run on any
existing burst suite.
"""

from __future__ import annotations

import time

from cephadm_agent.helpers import (
    AGENT_HEALTH_WARNING,
    agent_service_name,
    get_fsid,
    get_node_for_host,
    log,
    wait_for_health_warning,
)
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    assert_agent_versions_known,
    restart_storm_sample_size,
    retarget_sample_hosts,
    run_burst_case,
    run_on_nodes,
    running_agent_hostnames,
    summarize_agent_stats,
    utc_now,
    wait_for_agents_running,
)
from cephadm_agent.utils.scale_helpers import (
    get_active_mgr_ip,
    wait_for_agents_retarget,
)


def _node_label(node) -> str:
    return str(getattr(node, "hostname", node))


def execute_restart_storm(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    expected_hosts = int(scale["expected_hosts"])
    fleet = sorted(running_agent_hostnames(installer))
    assert fleet, "no running agents — the storm needs an agent fleet"
    storm_hosts = retarget_sample_hosts(
        ceph_cluster,
        installer,
        scale,
        limit=restart_storm_sample_size(scale, len(fleet)),
    )
    assert storm_hosts, "storm sample is empty (restart_storm_percent too low?)"
    log.info(
        "=== TC-B6: agent restart storm on {0}/{1} host(s) ===".format(
            len(storm_hosts), len(fleet)
        )
    )
    fsid = get_fsid(installer)

    # baseline agent-stats snapshot for the first/last delta
    try:
        stats_before = agent_stats.snapshot_once()
    except Exception as exc:
        log.warning("agent-stats baseline snapshot failed: {0}".format(exc))
        stats_before = {}

    # ---- the storm: systemctl restart in parallel batches ---------------
    rec = TimingRecord(name="tcB6_restart_storm", started_at=utc_now())
    t0 = time.time()
    nodes = []
    for hostname in storm_hosts:
        node = get_node_for_host(ceph_cluster, hostname)
        assert node is not None, "no CephNode for storm host {0}".format(hostname)
        nodes.append(node)

    def _restart_agent(node):
        svc = agent_service_name(fsid, node.hostname)
        node.exec_command(
            sudo=True,
            cmd="systemctl reset-failed {0} || true".format(svc),
            check_ec=False,
        )
        node.exec_command(
            sudo=True, cmd="systemctl restart {0}".format(svc), timeout=300
        )
        return node.hostname

    results = run_on_nodes(
        nodes, _restart_agent, max_workers=int(scale["restart_storm_batch"])
    )
    failed = [_node_label(node) for node, res in results if isinstance(res, Exception)]
    rec.finish(
        t0,
        hosts=len(storm_hosts),
        batch=int(scale["restart_storm_batch"]),
        failed=failed,
    )
    timings.append(rec)
    if failed:
        raise AssertionError(
            "restart storm: systemctl restart failed on {0} host(s): {1}".format(
                len(failed), failed[:10]
            )
        )
    log.info(
        "restart storm issued on {0} host(s) in {1:.1f}s".format(
            len(storm_hosts), rec.seconds
        )
    )

    # ---- convergence gates ----------------------------------------------
    converge_to = float(scale.get("restart_storm_converge_timeout") or 1800)
    a_run = wait_for_agents_running(installer, expected_hosts, timeout=converge_to)
    timings.append(a_run)

    cleared = wait_for_health_warning(
        installer,
        AGENT_HEALTH_WARNING,
        timeout=float(scale.get("agent_down_clear_timeout") or 1800),
        interval=15,
        expect_present=False,
    )
    assert cleared, (
        "CEPHADM_AGENT_DOWN still present after the restart storm (storm="
        "{0} host(s)) — agents did not recover".format(len(storm_hosts))
    )

    # restarted agents must still target the active mgr
    active_ip = get_active_mgr_ip(installer)
    assert active_ip, "could not resolve the active mgr IP for the retarget check"
    retarget = wait_for_agents_retarget(
        installer,
        ceph_cluster,
        active_ip,
        sample_hosts=storm_hosts,
        min_fraction=1.0,
        timeout=float(scale.get("retarget_timeout") or 3600),
    )
    timings.append(retarget)

    # B8: versions still known after the storm
    version_summary = assert_agent_versions_known(installer, orch, label="post-storm")

    # agent-stats first/last delta over the case (ack-fanout evidence)
    stats_delta = {"available": False}
    try:
        stats_after = agent_stats.snapshot_once()
        stats_delta = summarize_agent_stats(stats_before, stats_after)
        log.info(
            "post-storm agent-stats delta: reports={0} unique_hosts={1} "
            "ack_fanout_events={2} config_push_events={3}".format(
                stats_delta.get("reports_delta"),
                stats_delta.get("unique_hosts"),
                stats_delta.get("ack_fanout_events"),
                stats_delta.get("config_push_events"),
            )
        )
    except Exception as exc:
        log.warning("agent-stats post-storm snapshot failed: {0}".format(exc))

    log.info(
        "PASS TC-B6: storm {0}/{1} host(s), converged in {2:.1f}s "
        "(agents N/N, AGENT_DOWN cleared, retarget sample ok)".format(
            len(storm_hosts), len(fleet), a_run.seconds
        )
    )
    return {
        "storm_hosts": len(storm_hosts),
        "fleet": len(fleet),
        "storm_sec": rec.seconds,
        "converge_sec": a_run.seconds,
        "agent_versions": version_summary,
        "agent_stats_delta": stats_delta,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B6/TC-E2b fleet agent restart storm."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB6",
        execute=execute_restart_storm,
        watch_health=True,  # record AGENT_DOWN samples as evidence...
        check_agent_down=False,  # ...but intentional downs must not fail the case
    )
