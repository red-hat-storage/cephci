"""
Detached multi-day soak - gate (HRN-A2 / IBMCEPHQE-27470).

Runs days after test_agent_scale_soak_start.py, against the same live
cluster: reads the collector's samples.jsonl, enforces the RSS/CPU
slope gate (the 23394/20993 sign-off criterion: a sustained KB/hour
drift over the multi-day window, NOT a spike gate), summarizes the
agent-stats trend, optionally stops the IO workers and the collector,
and emits the evidence report.

The gate knobs come from the suite config (mirrored into soak_state.json
by the start case): ``max_rss_slope_kb_per_hour`` (0 = report-only, per
audit T3's sequencing), ``soak_slope_warmup_hours`` (per-segment warmup
exclusion, default 1h), ``soak_slope_min_samples`` (default 20). An mgr
failover or daemon restart splits the series into segments; each segment
is regressed on its own, so a failover can never mask - or fake - a
climb.

A slope above the gate fails the case; everything else is evidence.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    allocate_clients,
    fetch_soak_text,
    read_soak_state,
    run_burst_case,
    stop_soak_collector,
    stop_worker,
    summarize_agent_stats,
    utc_now,
)
from cephadm_agent.utils.soak_gate import evaluate_soak, parse_samples


def _agent_stats_trend(installer) -> Dict[str, Any]:
    """First/last agent-stats snapshots over the soak window, when sampled."""
    text = fetch_soak_text(installer, "agent_stats")
    snapshots = []
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            entry = json.loads(line)
        except ValueError:
            continue
        if entry.get("agent_stats"):
            snapshots.append(entry["agent_stats"])
    if len(snapshots) < 2:
        return {"available": False, "snapshots": len(snapshots)}
    summary = summarize_agent_stats(snapshots[0], snapshots[-1])
    summary["available"] = True
    summary["first_ts"] = snapshots[0].get("since")
    summary["last_ts"] = snapshots[-1].get("since")
    return summary


def execute_soak_gate(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    log.info("=== detached multi-day soak: gate ===")
    state = read_soak_state(installer)
    if not state:
        raise AssertionError(
            "no soak_state.json on the installer - was the soak-start case "
            "run against this cluster?"
        )
    remaining = float(state.get("planned_end", 0)) - time.time()
    if remaining > 0:
        log.warning(
            "gate runs {0:.0f}s before the planned soak end; the window below "
            "is what was collected".format(remaining)
        )

    knobs = state.get("gate_knobs") or {}
    max_slope = float(knobs.get("max_rss_slope_kb_per_hour", 0) or 0)
    warmup = float(knobs.get("soak_slope_warmup_hours", 1.0) or 1.0)
    min_samples = int(knobs.get("soak_slope_min_samples", 20) or 20)

    rec = TimingRecord(name="soak_gate", started_at=utc_now())
    t0 = time.time()
    samples = parse_samples(fetch_soak_text(installer, "samples"))
    if not samples:
        raise AssertionError("the soak collector produced no samples")
    report = evaluate_soak(
        samples,
        max_rss_slope_kb_per_hour=max_slope,
        warmup_hours=warmup,
        min_samples=min_samples,
    )
    trend = _agent_stats_trend(installer)

    # stop the IO workers and the collector (this is the chain's last case)
    stopped_workers = 0
    if scale.get("soak_stop_workers", True):
        assignments = allocate_clients(ceph_cluster, scale)
        for a in assignments:
            stop_worker(a["node"])
            stopped_workers += 1
        stop_soak_collector(installer)

    rec.finish(
        t0,
        samples=report["sample_count"],
        window_h=report["window_duration_h"],
        max_slope_kb_per_hour=report["max_observed_slope_kb_per_hour"],
        workers_stopped=stopped_workers,
    )
    timings.append(rec)

    log.info(
        "soak gate report: window={0:.1f}h, samples={1}, segments={2}, "
        "max slope={3} KB/h (gate {4} at {5} KB/h)".format(
            report["window_duration_h"],
            report["sample_count"],
            len(report["segments"]),
            report["max_observed_slope_kb_per_hour"],
            report["gate"],
            max_slope,
        )
    )
    if report["gate"] == "fail":
        raise AssertionError("soak slope gate FAILED: {0}".format(report["problems"]))

    return {
        "soak_state": state,
        "slope_report": report,
        "agent_stats_trend": trend,
        "workers_stopped": stopped_workers,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: evaluate the multi-day soak gate."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="soak_gate",
        execute=execute_soak_gate,
        watch_health=True,
        check_agent_down=False,
    )
