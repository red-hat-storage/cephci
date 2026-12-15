"""
TC-B4 — Steady-state soak under the client 70/30 IO, then final report.

The client workers started by TC-B3 keep running (70% read / 30% write on
every client). While they run:

  * the BackgroundMonitor thread samples active mgr RSS + cluster health
    (CEPHADM_AGENT_DOWN watch) for the whole case
  * the OrchestrationTimer thread records every orchestration operation,
    including a small probe set issued while IO is active (orch host ls,
    no-op service re-apply) to measure orchestration latency under load
  * the AgentStatsSampler thread polls `ceph cephadm agent-stats`
    (reports/pacing/latency/persistence/http-pool/ack-fanout counters);
    the soak window is bookended with explicit snapshots

At the end of the soak the workers are stopped, per-client IO stats are
aggregated (verifying the observed read ratio matches the 70/30 target)
and the final gates are enforced: no AGENT_DOWN, MDS still half active /
half standby-replay, all services still at their expected counts, agent
reports still flowing with every host reporting (agent-stats).
"""

from __future__ import annotations

import time
from typing import Any, Dict

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    allocate_clients,
    check_capacity,
    clamp_soak_duration,
    mds_states,
    read_worker_stats,
    run_burst_case,
    running_agent_hostnames,
    stop_worker,
    summarize_agent_stats,
    utc_now,
    worker_alive,
    worker_failure_detail,
)
from cephadm_agent.utils.scale_helpers import online_hostnames, osd_up_count


def _probe_orch_under_io(installer, orch, scale) -> None:
    """Issue a few no-op orchestration ops while client IO is running so the
    orch-op timer has under-load samples."""
    if not scale.get("orch_probe_under_io", True):
        return
    log.info("probing orchestration latency under client IO")
    orch.timed_orch("ceph orch host ls -f json", name="tcB4_probe_host_ls")
    orch.timed_orch(
        'ceph orch apply node-exporter --placement="*"',
        name="tcB4_probe_reapply_node_exporter",
    )
    orch.timed_orch("ceph orch status", name="tcB4_probe_orch_status")


def _steady_checks(ceph_cluster, installer, scale, orch) -> Dict[str, Any]:
    """One round of soak-loop assertions; returns a status snapshot."""
    snapshot = {}
    agents = len(running_agent_hostnames(installer))
    hosts = len(online_hostnames(installer))
    osds = osd_up_count(installer)
    # RGW-only layouts (mds_count 0) have no fs to inspect — the MDS gates
    # below are inert at 0 either way
    if int(scale.get("mds_count", 0)) > 0:
        states = mds_states(installer, scale["fs_name"], orch)
    else:
        states = []
    snapshot.update(
        hosts=hosts,
        agents=agents,
        osds=osds,
        mds_active=states.count("up:active"),
        mds_standby_replay=states.count("up:standby-replay"),
    )
    problems = []
    if agents < int(scale["expected_hosts"]):
        problems.append("agents {0}/{1}".format(agents, scale["expected_hosts"]))
    if osds < int(scale["expected_osds"]):
        problems.append("osds {0}/{1}".format(osds, scale["expected_osds"]))
    if snapshot["mds_active"] != int(scale["mds_max_active"]):
        problems.append("mds active {0}".format(snapshot["mds_active"]))
    if snapshot["mds_standby_replay"] != int(scale["mds_count"]) - int(
        scale["mds_max_active"]
    ):
        problems.append("mds standby-replay {0}".format(snapshot["mds_standby_replay"]))
    if problems:
        raise AssertionError("steady-state check failed: {0}".format(problems))
    return snapshot


def _try_agent_stats(agent_stats) -> Dict[str, Any]:
    """One `ceph cephadm agent-stats` snapshot; {} when the CLI is absent."""
    try:
        return agent_stats.snapshot_once()
    except Exception as exc:
        log.warning("agent-stats snapshot failed: {0}".format(exc))
        return {}


def execute_tc_b4(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    log.info("=== TC-B4: steady soak under client 70/30 IO ===")
    assignments = allocate_clients(ceph_cluster, scale)
    expected = {
        "clients": len(assignments),
        "rgw": sum(1 for a in assignments if a["transport"] == "rgw"),
        "nfs": sum(1 for a in assignments if a["transport"] == "nfs"),
    }
    log.info(
        "clients under IO: {0} total ({1} rgw / {2} nfs)".format(
            expected["clients"], expected["rgw"], expected["nfs"]
        )
    )

    _probe_orch_under_io(installer, orch, scale)

    soak_rec = TimingRecord(name="tcB4_steady_soak", started_at=utc_now())
    t_soak = time.time()
    # Deadline-aware: shrink the soak to what fits the suite's wall budget
    # so the final gates/report always run (see clamp_soak_duration).
    duration = clamp_soak_duration(scale, float(scale["soak_duration"]))
    interval = float(scale["soak_check_interval"])
    snapshots = []
    capacity_stop = None
    # agent-stats bookends for the soak window (reports must keep flowing)
    soak_stats_start = _try_agent_stats(agent_stats)
    t0 = time.time()
    while time.time() - t0 < duration:
        time.sleep(min(interval, max(0.0, duration - (time.time() - t0))))
        # Capacity governor: the 70/30 profile is net-growth, so end the
        # soak (and stop the IO below) instead of writing the cluster full.
        cap = check_capacity(installer, monitor, scale)
        if cap.get("stop"):
            capacity_stop = cap
            duration = time.time() - t0
            break
        alive = sum(1 for a in assignments if worker_alive(a["node"]))
        stats_fresh = [
            a["node"].hostname
            for a in assignments
            if time.time() - read_worker_stats(a["node"]).get("updated_at", 0) > 600
        ]
        log.info(
            "soak {0:.0f}/{1:.0f}s: workers alive {2}/{3}, stale stats {4}".format(
                time.time() - t0, duration, alive, expected["clients"], len(stats_fresh)
            )
        )
        if alive < expected["clients"]:
            dead = [a for a in assignments if not worker_alive(a["node"])]
            raise AssertionError(
                "IO workers died during soak: {0}\n{1}".format(
                    [a["node"].hostname for a in dead],
                    "\n".join(
                        "  {0}: {1}".format(
                            a["node"].hostname, worker_failure_detail(a["node"])
                        )
                        for a in dead
                    ),
                )
            )
        if stats_fresh:
            stale = [a for a in assignments if a["node"].hostname in stats_fresh]
            raise AssertionError(
                "IO workers stopped reporting stats: {0}\n{1}".format(
                    stats_fresh,
                    "\n".join(
                        "  {0}: {1}".format(
                            a["node"].hostname, worker_failure_detail(a["node"])
                        )
                        for a in stale
                    ),
                )
            )
        snapshots.append(_steady_checks(ceph_cluster, installer, scale, orch))
    soak_stats_end = _try_agent_stats(agent_stats)
    soak_rec.finish(
        t_soak,
        duration_sec=round(duration, 0),
        checks=len(snapshots),
        clients=expected["clients"],
    )
    timings.append(soak_rec)

    # ---- stop workers, aggregate stats ----------------------------------
    stop_rec = TimingRecord(name="tcB4_stop_and_collect", started_at=utc_now())
    t_stop = time.time()
    per_client = {}
    for assignment in assignments:
        stats = stop_worker(assignment["node"])
        per_client[assignment["node"].hostname] = stats

    total_read = sum(int(s.get("steady_ops_read", 0)) for s in per_client.values())
    total_write = sum(int(s.get("steady_ops_write", 0)) for s in per_client.values())
    total_delete = sum(int(s.get("steady_ops_delete", 0)) for s in per_client.values())
    total_errors = sum(int(s.get("errors", 0)) for s in per_client.values())
    bytes_read = sum(int(s.get("steady_bytes_read", 0)) for s in per_client.values())
    bytes_written = sum(
        int(s.get("steady_bytes_written", 0)) for s in per_client.values()
    )
    ops = total_read + total_write
    read_ratio = (total_read / ops) if ops else 0.0
    # deletes per read/write iteration (the worker deletes after its
    # read/write op with probability delete_ratio)
    delete_ratio = (total_delete / ops) if ops else 0.0
    stop_rec.finish(
        t_stop,
        clients=len(per_client),
        steady_ops_read=total_read,
        steady_ops_write=total_write,
        steady_ops_delete=total_delete,
    )
    timings.append(stop_rec)

    # ---- final gates -----------------------------------------------------
    problems = []
    # capacity governor verdict: WARN-class early stops keep TC-B4 green
    # (the soak served its purpose); ERR-class exhaustion fails it.
    if capacity_stop is not None:
        if capacity_stop.get("fail"):
            problems.append(
                "capacity guard ended the soak: {0} (state: {1})".format(
                    capacity_stop["reason"], capacity_stop
                )
            )
        else:
            log.warning(
                "TC-B4: soak ended early by capacity guard after {0:.0f}s: "
                "{1}".format(duration, capacity_stop["reason"])
            )
    # agent-stats soak-window gates: reports kept flowing and every host's
    # agent has reported at least once (skipped silently on builds without
    # the CLI — the budgets in run_burst_case cover the deltas then).
    agent_stats_gates = {}
    if soak_stats_start and soak_stats_end:
        soak_summary = summarize_agent_stats(soak_stats_start, soak_stats_end)
        agent_stats_gates = soak_summary
        start_reports = (soak_stats_start.get("reports") or {}).get("total", 0)
        end_reports = (soak_stats_end.get("reports") or {}).get("total", 0)
        unique_hosts = (soak_stats_end.get("reports") or {}).get("unique_hosts", 0)
        log.info(
            "agent-stats soak window: reports {0} -> {1} (delta {2}), "
            "unique_hosts={3}, stale_dropped_delta={4}, queue_max={5}".format(
                start_reports,
                end_reports,
                soak_summary.get("reports_delta"),
                unique_hosts,
                soak_summary.get("stale_dropped_delta"),
                soak_summary.get("http_pool_queue_max_observed"),
            )
        )
        if end_reports <= start_reports:
            problems.append(
                "no agent reports processed during soak "
                "({0} -> {1})".format(start_reports, end_reports)
            )
        if int(unique_hosts or 0) < int(scale["expected_hosts"]):
            problems.append(
                "agent-stats unique_hosts {0} < expected {1}".format(
                    unique_hosts, scale["expected_hosts"]
                )
            )

    tolerance = float(scale["read_ratio_tolerance"])
    target_ratio = float(scale["read_ratio"])
    target_delete = float(scale.get("steady_delete_ratio", 0.0) or 0.0)
    if ops == 0:
        problems.append("no steady IO ops recorded")
    elif abs(read_ratio - target_ratio) > tolerance:
        problems.append(
            "observed read ratio {0:.2f} outside {1:.2f}+/-{2:.2f}".format(
                read_ratio, target_ratio, tolerance
            )
        )
    # the delete gate only applies when the suite actually enabled the
    # delete stream (upgrade-path expansion phase); 0-target runs of the
    # older suites keep passing unchanged
    if target_delete and abs(delete_ratio - target_delete) > tolerance:
        problems.append(
            "observed delete ratio {0:.2f} outside {1:.2f}+/-{2:.2f}".format(
                delete_ratio, target_delete, tolerance
            )
        )
    max_errors = int(scale["client_max_errors"])
    erroring = {
        host: s.get("errors", 0)
        for host, s in per_client.items()
        if int(s.get("errors", 0)) > max_errors
    }
    if erroring:
        problems.append("clients over error budget: {0}".format(erroring))
    if problems:
        raise AssertionError("TC-B4 IO validation failed: {0}".format(problems))

    final = _steady_checks(ceph_cluster, installer, scale, orch)
    log.info(
        "PASS TC-B4: soak {0:.0f}s, {1} clients, steady ops read={2} write={3} "
        "delete={4} (read ratio {5:.2f}, delete ratio {6:.2f}), errors={7}, "
        "final state={8}".format(
            duration,
            expected["clients"],
            total_read,
            total_write,
            total_delete,
            read_ratio,
            delete_ratio,
            total_errors,
            final,
        )
    )
    return {
        "soak_duration_sec": round(duration, 0),
        "capacity_stop": capacity_stop,
        "clients": expected["clients"],
        "clients_rgw": expected["rgw"],
        "clients_nfs": expected["nfs"],
        "steady_ops_read": total_read,
        "steady_ops_write": total_write,
        "steady_bytes_read": bytes_read,
        "steady_bytes_written": bytes_written,
        "read_ratio": round(read_ratio, 3),
        "io_errors": total_errors,
        "agent_stats_soak_window": agent_stats_gates,
        "per_client": {
            host: {
                "transport": s.get("transport"),
                "steady_ops_read": s.get("steady_ops_read", 0),
                "steady_ops_write": s.get("steady_ops_write", 0),
                "errors": s.get("errors", 0),
                "last_error": s.get("last_error", ""),
            }
            for host, s in per_client.items()
        },
        "final_cluster_state": final,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B4 steady soak + final report."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB4",
        execute=execute_tc_b4,
        watch_health=True,
        check_agent_down=True,
    )
