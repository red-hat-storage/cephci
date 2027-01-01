"""
Unified workload engine smoke (HRN-A1 e2e validation).

Runs after TC-B3 in the engine-smoke suite variant
(tier3-cephadm-agent-scale-engine-smoke-249.yaml): the client workers
started there are alive in steady mode with the engine knobs (concurrency,
shared_read_target, access_skew_alpha) baked into their configs by the
TC-B3 pass-through. This case drives every new engine feature through the
mode file and gates on the flushed stats — the same contracts the unit
tests pin, proven against real RGW/Ganesha from real clients:

  1. schema v2: latency + error_stats blocks on every worker, per-op
     bucket sums == n, error classes sum to total, concurrency recorded
  2. T9 transport pin: every worker runs s3/nfs (never the rados
     fallback) and stays under the error budget
  3. listing mode: ``steady list=1.0`` -> steady_ops_list grows,
     latency.list carries samples, entries counted (G7's op shape)
  4. hot-object mode (when shared_read_target is configured):
     ``steady read=1.0 list=0.0`` -> every read in the window is a hot
     read (delta steady_ops_read_hot == delta steady_ops_read) (G6's
     shape); the explicit list=0.0 clears phase 3's sticky list=1.0
  5. burst duty cycle: ``steady burst=2/3 list=0.0`` -> knobs recorded
     and ops keep flowing through the burst windows
  6. restore the suite's steady mix; stop the workers when this is the
     suite's last case (engine_smoke_stop_workers, default true)
"""

from __future__ import annotations

import time
from typing import Any, Dict

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    allocate_clients,
    read_worker_stats,
    run_burst_case,
    set_worker_mode,
    stop_worker,
    transport_gate_from_stats,
    utc_now,
    worker_alive,
    worker_failure_detail,
)


def _all_stats(assignments) -> Dict[str, Dict[str, Any]]:
    return {a["node"].hostname: read_worker_stats(a["node"]) for a in assignments}


def _set_mode(assignments, mode: str) -> None:
    for a in assignments:
        set_worker_mode(a["node"], mode)


def execute_engine_smoke(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    log.info("=== unified workload engine smoke (HRN-A1) ===")
    assignments = allocate_clients(ceph_cluster, scale)
    problems = []
    rec = TimingRecord(name="engine_smoke", started_at=utc_now())
    t0 = time.time()

    def fleet(predicate, timeout, what):
        """Wait until every worker's flushed stats satisfy predicate()."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            dead = [a["node"] for a in assignments if not worker_alive(a["node"])]
            if dead:
                raise AssertionError(
                    "engine smoke: workers died: {0}\n{1}".format(
                        [n.hostname for n in dead],
                        "\n".join(
                            "  {0}: {1}".format(n.hostname, worker_failure_detail(n))
                            for n in dead
                        ),
                    )
                )
            stats = _all_stats(assignments)
            if all(predicate(s) for s in stats.values()):
                return stats
            time.sleep(5)
        raise AssertionError(
            "engine smoke phase timed out: {0} (last stats: {1})".format(
                what,
                {
                    host: {
                        k: s.get(k)
                        for k in (
                            "mode",
                            "steady_ops_list",
                            "steady_ops_read",
                            "steady_ops_read_hot",
                            "burst_on_s",
                            "updated_at",
                        )
                    }
                    for host, s in _all_stats(assignments).items()
                },
            )
        )

    # ---- phase 1+2: stats schema v2 + T9 transport pin ------------------
    stats = fleet(lambda s: s.get("version") == 2, 300, "stats v2 visible")
    expected_conc = int(scale.get("concurrency") or 1)
    for host, s in stats.items():
        latency = s.get("latency") or {}
        edges = latency.get("bucket_ms") or []
        for op in ("read", "write", "delete", "list"):
            block = latency.get(op) or {}
            if sum(block.get("bucket_counts", [])) != block.get("n", 0):
                problems.append("{0}: {1} bucket sum != n".format(host, op))
            if len(block.get("bucket_counts", [])) != len(edges) + 1:
                problems.append("{0}: {1} bucket edge mismatch".format(host, op))
        err = s.get("error_stats") or {}
        if err.get("total") != s.get("errors"):
            problems.append("{0}: error_stats.total != errors".format(host))
        if sum((err.get("classes") or {}).values()) != err.get("total"):
            problems.append("{0}: error classes do not sum to total".format(host))
        pin = transport_gate_from_stats(s)
        if pin:
            problems.append("{0}: {1}".format(host, pin))
        if int(s.get("errors", 0)) > int(scale["client_max_errors"]):
            problems.append(
                "{0}: over error budget: {1}".format(host, s.get("last_error"))
            )
        if int(s.get("concurrency", 1)) != expected_conc:
            problems.append(
                "{0}: concurrency {1} != configured {2}".format(
                    host, s.get("concurrency"), expected_conc
                )
            )
    if problems:
        raise AssertionError(
            "engine schema/transport-pin gates failed: {0}".format(problems)
        )
    log.info(
        "phase 1+2 OK: schema v2 + T9 pin on {0} workers (concurrency={1})".format(
            len(stats), expected_conc
        )
    )

    # ---- phase 3: listing mode ------------------------------------------
    _set_mode(assignments, "steady list=1.0")
    stats = fleet(
        lambda s: s.get("steady_ops_list", 0) >= 10, 900, "listing ops flowing"
    )
    for host, s in stats.items():
        if int(s.get("last_list_entries", 0)) <= 0:
            problems.append("{0}: listing counted no entries".format(host))
        list_n = (s.get("latency") or {}).get("list", {}).get("n", 0)
        if list_n < s.get("steady_ops_list", 0):
            problems.append("{0}: list ops not all timed".format(host))
    if problems:
        raise AssertionError("listing-mode gates failed: {0}".format(problems))
    log.info("phase 3 OK: listing mode on {0} workers".format(len(stats)))

    # ---- phase 4: hot-object mode ----------------------------------------
    hot_target = scale.get("shared_read_target")
    if hot_target:
        before = _all_stats(assignments)
        # list=0.0 is required: steady-mix knobs are sticky, and phase 3's
        # list=1.0 would otherwise keep every iteration on the listing
        # branch - no hot read would ever execute
        _set_mode(assignments, "steady read=1.0 list=0.0")
        stats = fleet(
            lambda s: s.get("steady_ops_read_hot", 0) >= 20, 900, "hot reads flowing"
        )
        for host, s in stats.items():
            d_read = s.get("steady_ops_read", 0) - before[host].get(
                "steady_ops_read", 0
            )
            d_hot = s.get("steady_ops_read_hot", 0) - before[host].get(
                "steady_ops_read_hot", 0
            )
            if d_hot != d_read:
                problems.append(
                    "{0}: hot reads {1} != reads {2} in the window".format(
                        host, d_hot, d_read
                    )
                )
        if problems:
            raise AssertionError("hot-object gates failed: {0}".format(problems))
        log.info(
            "phase 4 OK: hot-object amplification on {0} workers".format(len(stats))
        )

    # ---- phase 5: burst duty cycle ---------------------------------------
    _set_mode(assignments, "steady burst=2/3 list=0.0")
    fleet(
        lambda s: s.get("burst_on_s") == 2.0 and s.get("burst_off_s") == 3.0,
        300,
        "burst knobs recorded",
    )
    before = _all_stats(assignments)
    time.sleep(20)  # ~4 burst cycles: ops must advance through the windows
    stats = _all_stats(assignments)
    for host, s in stats.items():
        d_ops = (
            s.get("steady_ops_read", 0) - before[host].get("steady_ops_read", 0)
        ) + (s.get("steady_ops_write", 0) - before[host].get("steady_ops_write", 0))
        if d_ops <= 0:
            problems.append("{0}: no ops flowed during burst windows".format(host))
    if problems:
        raise AssertionError("burst duty-cycle gates failed: {0}".format(problems))
    log.info("phase 5 OK: burst duty cycle on {0} workers".format(len(stats)))

    # ---- phase 6: restore the suite's steady mix -------------------------
    # every knob this TC overrode is restored explicitly: bare mode words
    # keep the previous knob values, so a bare "steady" would leave the
    # fleet on read=1.0 (phase 4) and list=1.0 (phase 3)
    steady_read = float(scale.get("read_ratio", 0.7) or 0.7)
    steady_delete = float(scale.get("steady_delete_ratio", 0.0) or 0.0)
    _set_mode(
        assignments,
        "steady read={0} delete={1} list=0.0".format(steady_read, steady_delete),
    )
    fleet(
        lambda s: s.get("mode") == "steady"
        and s.get("read_ratio") == steady_read
        and s.get("list_ratio") == 0.0,
        300,
        "steady mix restored",
    )

    rec.finish(
        t0,
        workers=len(assignments),
        concurrency=expected_conc,
        hot_object=bool(hot_target),
        problems=len(problems),
    )
    timings.append(rec)

    # ---- stop workers when this is the suite's last case -----------------
    per_client = {}
    if scale.get("engine_smoke_stop_workers", True):
        for a in assignments:
            per_client[a["node"].hostname] = stop_worker(a["node"])

    totals = {
        "workers": len(assignments),
        "concurrency": expected_conc,
        "hot_object_target": hot_target or "",
        "steady_ops_read": sum(
            int(s.get("steady_ops_read", 0)) for s in per_client.values()
        ),
        "steady_ops_read_hot": sum(
            int(s.get("steady_ops_read_hot", 0)) for s in per_client.values()
        ),
        "steady_ops_list": sum(
            int(s.get("steady_ops_list", 0)) for s in per_client.values()
        ),
        "io_errors": sum(int(s.get("errors", 0)) for s in per_client.values()),
        "per_client": {
            host: {
                "transport": s.get("transport"),
                "concurrency": s.get("concurrency"),
                "steady_ops_read": s.get("steady_ops_read", 0),
                "steady_ops_read_hot": s.get("steady_ops_read_hot", 0),
                "steady_ops_list": s.get("steady_ops_list", 0),
                "steady_list_entries": s.get("steady_list_entries", 0),
                "errors": s.get("errors", 0),
                "error_classes": (s.get("error_stats") or {}).get("classes", {}),
                "latency_p99_ms": {
                    op: round(
                        (s.get("latency") or {}).get(op, {}).get("p99", 0) * 1000, 3
                    )
                    for op in ("read", "write", "delete", "list")
                },
            }
            for host, s in per_client.items()
        },
    }
    log.info(
        "PASS engine smoke: {0} workers, hot={1}, totals={2}".format(
            totals["workers"],
            totals["hot_object_target"],
            {k: v for k, v in totals.items() if k != "per_client"},
        )
    )
    return totals


def run(ceph_cluster, **kw):
    """CephCI entry: unified workload engine smoke (HRN-A1 validation)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="engine_smoke",
        execute=execute_engine_smoke,
        watch_health=True,
        check_agent_down=False,
    )
