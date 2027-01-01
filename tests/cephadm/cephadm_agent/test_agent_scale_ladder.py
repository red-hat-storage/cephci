"""
Workload ladder (HRN-A6 / IBMCEPHQE-27432).

Runs after TC-B3 on the live steady fleet: five FIXED profiles as suite
phases, three iterations each, with the 5%-threshold baseline discipline
the 9.2 regressions (23168 CephFS -34%, 23197 NFS -91%, 22857 RGW -21%)
were established with - made a first-class suite phase instead of a
separate effort. Greenfield runs this after fill; brownfield re-runs it
after upgrade/day-2 (phase 5 of the workflow).

Profiles (worker mode-file directives - the engine knobs from A1):

  small_file   steady size=4096 read=0.5            4 KiB R/W mix
  large_file   steady size=67108864 read=0.7       64 MiB sequential streams
  metadata     steady size=4096 read=0.0 delete=0.5 create/delete churn
               (mdtest-equivalent approximation: no stat op in the
               engine yet - create/delete churn is the 9.2 metadata
               regression's essence; stat is a documented follow-up)
  mixed_steady steady read=0.7 delete=0.1           the soak's 70/30 mix
  admin_list   steady list=1.0                      G7's listing axis

Every step: `reset` clears the rolling latency rings so the step's p99
describes the step alone, and each iteration's directive carries an
`it=<n>` tag (parsed but inert) so the worker's apply-once contract
re-applies `reset` for every iteration of an identical profile line;
client-side deltas (ops/s, MB/s, p99) come
from the workers' stats v2 blocks; cluster-side numbers come from the
A5 prometheus snapshot (recent-window instant queries). The FIRST run
writes the baseline JSON (ladder_baseline, default the CWD); later runs
gate each profile's ops/s + p99 within ladder_threshold_pct (default
5%). Client-vs-cluster divergence flags (A5.2) are evidence on every
run. The T9 transport pin is enforced (perf ladders never run rados).
"""

from __future__ import annotations

import json
import os
import time
from typing import Any, Dict, List

from cephadm_agent.helpers import log
from cephadm_agent.utils.prom_source import (
    DEFAULT_LADDER_QUERIES,
    divergence_check,
    prom_scalar,
    snapshot_prom,
)
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    allocate_clients,
    read_worker_stats,
    run_burst_case,
    set_worker_mode,
    transport_gate_from_stats,
    utc_now,
    worker_alive,
    worker_failure_detail,
)

LADDER_PROFILES = [
    {"name": "small_file", "mode": "steady reset size=4096 read=0.5"},
    {"name": "large_file", "mode": "steady reset size=67108864 read=0.7"},
    {"name": "metadata", "mode": "steady reset size=4096 read=0.0 delete=0.5"},
    {"name": "mixed_steady", "mode": "steady reset read=0.7 delete=0.1"},
    {"name": "admin_listing", "mode": "steady reset list=1.0"},
]

CLIENT_DELTA_KEYS = (
    "steady_ops_read",
    "steady_ops_write",
    "steady_ops_delete",
    "steady_ops_list",
    "steady_bytes_read",
    "steady_bytes_written",
)  # documentation: the stats keys _client_deltas differenced per step


def _fleet_stats(assignments) -> Dict[str, Dict[str, Any]]:
    return {a["node"].hostname: read_worker_stats(a["node"]) for a in assignments}


def _client_deltas(before, after, seconds) -> Dict[str, float]:
    """Fleet-wide per-step client rates + p99s from the stats v2 blocks."""
    ops = 0
    bytes_moved = 0
    p99_read_ms = []
    p99_write_ms = []
    for host, stats in after.items():
        prev = before.get(host) or {}
        for key in (
            "steady_ops_read",
            "steady_ops_write",
            "steady_ops_delete",
            "steady_ops_list",
        ):
            ops += int(stats.get(key, 0)) - int(prev.get(key, 0))
        bytes_moved += int(stats.get("steady_bytes_read", 0)) - int(
            prev.get("steady_bytes_read", 0)
        )
        bytes_moved += int(stats.get("steady_bytes_written", 0)) - int(
            prev.get("steady_bytes_written", 0)
        )
        latency = stats.get("latency") or {}
        read_p99 = (latency.get("read") or {}).get("p99")
        write_p99 = (latency.get("write") or {}).get("p99")
        if read_p99:
            p99_read_ms.append(read_p99 * 1000.0)
        if write_p99:
            p99_write_ms.append(write_p99 * 1000.0)
    return {
        "ops_per_s": round(ops / seconds, 3) if seconds > 0 else 0,
        "mb_per_s": round(bytes_moved / 1048576.0 / seconds, 3) if seconds > 0 else 0,
        "p99_read_ms": (
            round(sorted(p99_read_ms)[len(p99_read_ms) // 2], 3)
            if p99_read_ms
            else None
        ),
        "p99_write_ms": (
            round(sorted(p99_write_ms)[len(p99_write_ms) // 2], 3)
            if p99_write_ms
            else None
        ),
    }


def _cluster_rates(prom_snapshot: Dict[str, Any]) -> Dict[str, Any]:
    rd = prom_scalar(prom_snapshot.get("pool_rd_mbps"))
    wr = prom_scalar(prom_snapshot.get("pool_wr_mbps"))
    cluster_mbps = None
    if rd is not None or wr is not None:
        cluster_mbps = round((rd or 0) + (wr or 0), 3)
    return {
        "cluster_mbps": cluster_mbps,
        "osd_apply_ms_top5": prom_scalar(prom_snapshot.get("osd_apply_ms_top5")),
        "osd_commit_ms_top5": prom_scalar(prom_snapshot.get("osd_commit_ms_top5")),
        "rgw_req_rate": prom_scalar(prom_snapshot.get("rgw_req_rate")),
    }


def _aggregate_iterations(steps: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Median across the profile's iterations (3-run discipline)."""
    out: Dict[str, Any] = {}
    for key in ("ops_per_s", "mb_per_s", "p99_read_ms", "p99_write_ms"):
        vals = [s["client"].get(key) for s in steps]
        vals = [v for v in vals if v is not None]
        out[key] = round(sorted(vals)[len(vals) // 2], 3) if vals else None
    cvals = [s["cluster"].get("cluster_mbps") for s in steps]
    cvals = [v for v in cvals if v is not None]
    out["cluster_mbps"] = round(sorted(cvals)[len(cvals) // 2], 3) if cvals else None
    return out


def _gate_against_baseline(
    profile_name: str,
    measured: Dict[str, Any],
    baseline: Dict[str, Any],
    threshold_pct: float,
) -> List[str]:
    problems = []
    for key in ("ops_per_s", "p99_read_ms", "p99_write_ms"):
        base_value = (baseline.get(profile_name) or {}).get(key)
        value = measured.get(key)
        if not base_value or value is None:
            continue
        drift = 100.0 * abs(value - base_value) / base_value
        if drift > threshold_pct:
            problems.append(
                "profile {0}: {1} {2} vs baseline {3} ({4:.1f}% drift > "
                "{5:.1f}%)".format(
                    profile_name, key, value, base_value, drift, threshold_pct
                )
            )
    return problems


def execute_ladder(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    log.info("=== workload ladder (HRN-A6) ===")
    assignments = allocate_clients(ceph_cluster, scale)
    dead = [a["node"] for a in assignments if not worker_alive(a["node"])]
    if dead:
        raise AssertionError(
            "IO workers died before the ladder: {0}\n{1}".format(
                [n.hostname for n in dead],
                "\n".join(
                    "  {0}: {1}".format(n.hostname, worker_failure_detail(n))
                    for n in dead
                ),
            )
        )
    # T9 pin: perf ladders never run the rados fallback
    pinned = [
        a["node"].hostname
        for a in assignments
        if transport_gate_from_stats(read_worker_stats(a["node"]))
    ]
    if pinned:
        raise AssertionError(
            "perf ladder on rados transport (T9 pin): {0}".format(pinned)
        )

    step_sec = float(scale.get("ladder_step_sec", 60))
    iterations = int(scale.get("ladder_iterations", 3))
    threshold_pct = float(scale.get("ladder_threshold_pct", 5.0))
    baseline_path = scale.get("ladder_baseline") or os.path.join(
        os.getcwd(), "ladder_baseline.json"
    )
    queries = scale.get("ladder_prom_queries") or DEFAULT_LADDER_QUERIES

    baseline = {}
    if os.path.exists(baseline_path):
        with open(baseline_path, "r", encoding="utf-8") as fh:
            baseline = json.load(fh)
        log.info("ladder baseline loaded from {0}".format(baseline_path))
    problems: List[str] = []
    steps: List[Dict[str, Any]] = []

    rec = TimingRecord(name="ladder", started_at=utc_now())
    t0 = time.time()
    for profile in LADDER_PROFILES:
        profile_steps = []
        for iteration in range(1, iterations + 1):
            before = _fleet_stats(assignments)
            # `it=<n>` tags each iteration's directive: a directive line is
            # applied only when its raw text changes, so an identical line
            # per iteration would fire `reset` once and leave iterations
            # 2+ reporting p99 smeared with earlier iterations' samples
            mode_line = "{0} it={1}".format(profile["mode"], iteration)
            for a in assignments:
                set_worker_mode(a["node"], mode_line)
            time.sleep(step_sec)
            after = _fleet_stats(assignments)
            prom = snapshot_prom(installer, ceph_cluster, queries)
            client = _client_deltas(before, after, step_sec)
            cluster = _cluster_rates(prom)
            step = {
                "profile": profile["name"],
                "iteration": iteration,
                "mode": mode_line,
                "client": client,
                "cluster": cluster,
            }
            profile_steps.append(step)
            steps.append(step)
            log.info(
                "ladder {0} [{1}/{2}]: client {3:.1f} ops/s {4:.1f} MB/s "
                "p99_read={5}ms | cluster {6} MB/s".format(
                    profile["name"],
                    iteration,
                    iterations,
                    client["ops_per_s"],
                    client["mb_per_s"],
                    client["p99_read_ms"],
                    cluster["cluster_mbps"],
                )
            )
        measured = _aggregate_iterations(profile_steps)
        if profile["name"] in baseline:
            problems.extend(
                _gate_against_baseline(
                    profile["name"], measured, baseline, threshold_pct
                )
            )
        else:
            baseline[profile["name"]] = measured

    # restore the suite's steady mix for whatever runs next - every knob
    # the profiles overrode is restored explicitly: a bare "steady" keeps
    # the previous knob values, which after admin_listing would leave the
    # fleet listing-only (list=1.0)
    steady_read = float(scale.get("read_ratio", 0.7) or 0.7)
    steady_delete = float(scale.get("steady_delete_ratio", 0.0) or 0.0)
    for a in assignments:
        set_worker_mode(
            a["node"],
            "steady read={0} delete={1} list=0.0".format(steady_read, steady_delete),
        )

    # A5.2: client-vs-cluster divergence across the profile medians
    client_steps = []
    cluster_steps = []
    for profile in LADDER_PROFILES:
        agg = baseline.get(profile["name"]) or {}
        client_steps.append({"name": profile["name"], "p99_ms": agg.get("p99_read_ms")})
        cluster_steps.append(
            {"name": profile["name"], "cluster_mbps": agg.get("cluster_mbps")}
        )
    divergence = divergence_check(client_steps, cluster_steps)

    if not os.path.exists(baseline_path):
        with open(baseline_path, "w", encoding="utf-8") as fh:
            json.dump(baseline, fh, indent=2, sort_keys=True)
        log.info(
            "ladder baseline WRITTEN to {0} (first run; later runs gate at "
            "{1:.1f}%)".format(baseline_path, threshold_pct)
        )

    rec.finish(
        t0, profiles=len(LADDER_PROFILES), iterations=iterations, steps=len(steps)
    )
    timings.append(rec)

    if problems:
        raise AssertionError(
            "workload ladder baseline gates failed: {0}".format(problems)
        )
    log.info(
        "PASS ladder: {0} profiles x {1} iterations, divergence flags: {2}".format(
            len(LADDER_PROFILES), iterations, divergence["flags"]
        )
    )
    return {
        "profiles": {p["name"]: baseline[p["name"]] for p in LADDER_PROFILES},
        "steps": steps,
        "divergence": divergence,
        "baseline_path": baseline_path,
        "threshold_pct": threshold_pct,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: the five-profile workload ladder."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="ladder",
        execute=execute_ladder,
        watch_health=True,
        check_agent_down=False,
    )
