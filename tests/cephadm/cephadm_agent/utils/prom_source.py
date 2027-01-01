"""Prometheus as a data source (HRN-A5 / IBMCEPHQE-27431).

Observability section 12: the monitoring stack is deployed but never
queried; the ladder and the soak need cluster-side numbers to sit next
to the client-side ones. This module is the bounded read path:

- ``snapshot_prom`` runs RECENT-WINDOW instant queries (rate()[2m]
  style) against the prometheus server's query API, per ladder step and
  soak window, into the collated artifacts. Queries are bounded by
  design: instant queries only (no full-range pulls - prometheus itself
  is slow with many PGs, upstream 82914), a per-query curl timeout, and
  a small fixed query set.
- ``divergence_check`` (A5.2) flags ladder steps where client p99
  climbs while the cluster-side throughput stays flat - "a drop in the
  path" (client-side regression the cluster never saw), the method-
  ology check behind the two-run compare.

The prometheus server is resolved via orch ps (the monitoring stack
node); when that fails the installer's localhost is tried (the 249
conf co-locates prometheus with the installer). Every query failure is
an error entry in the snapshot, never an exception - a missing metric
must not fail a run.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

from cephadm_agent.helpers import get_node_for_host, log, shell

# Recent-window instant queries for the ladder/soak snapshot. Bounded:
# no range queries, short windows, topk caps. Names are stable artifact
# keys - suites may override the whole set via ladder_prom_queries.
DEFAULT_LADDER_QUERIES = {
    "pool_rd_iops": "sum(rate(ceph_pool_rd[2m]))",
    "pool_wr_iops": "sum(rate(ceph_pool_wr[2m]))",
    "pool_rd_mbps": "sum(rate(ceph_pool_rd_bytes[2m])) / 1048576",
    "pool_wr_mbps": "sum(rate(ceph_pool_wr_bytes[2m])) / 1048576",
    "osd_apply_ms_top5": "topk(5, ceph_osd_apply_latency_ms)",
    "osd_commit_ms_top5": "topk(5, ceph_osd_commit_latency_ms)",
    "rgw_req_rate": "sum(rate(ceph_rgw_req[2m]))",
    "scrape_duration_max": "max(scrape_duration_seconds)",
}


def parse_query_response(text: str) -> Dict[str, Any]:
    """One prometheus /api/v1/query response -> {"status", "samples"}.

    Pure. samples = [{"labels": {...}, "value": float}] with vector
    results; scalar results collapse to one sample with value only.
    Errors (bad JSON, status "error", empty) come back as
    {"status": "error", "error": ..., "samples": []} - never raised.
    """
    try:
        data = json.loads(text or "")
    except ValueError:
        return {"status": "error", "error": "unparsable response", "samples": []}
    if not isinstance(data, dict) or data.get("status") != "success":
        err = (
            data.get("error", "non-success status")
            if isinstance(data, dict)
            else "bad shape"
        )
        return {"status": "error", "error": str(err), "samples": []}
    result = (data.get("data") or {}).get("result") or []
    samples = []
    for item in result:
        if not isinstance(item, dict):
            continue
        labels = item.get("metric") or {}
        value = item.get("value") or []
        if len(value) >= 2:
            try:
                samples.append({"labels": labels, "value": float(value[1])})
            except (TypeError, ValueError):
                continue
    return {"status": "success", "samples": samples}


def resolve_prom_host(installer) -> str:
    """Hostname running the prometheus daemon ("" -> localhost)."""
    try:
        out, _ = shell(installer, "ceph orch ps --daemon-type prometheus -f json")
        for d in json.loads(out or "[]"):
            if str(d.get("daemon_type", "")) == "prometheus":
                return str(d.get("hostname", ""))
    except Exception as exc:
        log.info("prometheus host discovery failed ({0}); using localhost".format(exc))
    return ""


def snapshot_prom(
    installer,
    ceph_cluster,
    queries: Dict[str, str],
    timeout: float = 30.0,
    prom_host: Optional[str] = None,
) -> Dict[str, Any]:
    """Run the bounded instant-query set -> {name: {"samples"|"error"}}.

    The queries run via curl on the prometheus host's node (fallback:
    the installer - the 249 conf co-locates them). Per-query failures
    are error entries, never exceptions.
    """
    host = prom_host if prom_host is not None else resolve_prom_host(installer)
    node = get_node_for_host(ceph_cluster, host) if host else installer
    if node is None:
        node = installer
    snapshot: Dict[str, Any] = {}
    for name, promql in (queries or {}).items():
        try:
            out, _ = node.exec_command(
                sudo=True,
                cmd=(
                    "curl -sG --max-time {0:.0f} http://localhost:9090/api/v1/query "
                    "--data-urlencode 'query={1}' 2>/dev/null"
                ).format(timeout, promql.replace("'", "'\\''")),
                timeout=timeout + 15,
                check_ec=False,
            )
            snapshot[name] = parse_query_response(out or "")
        except Exception as exc:
            snapshot[name] = {"status": "error", "error": str(exc), "samples": []}
    return snapshot


def prom_scalar(snapshot_entry: Dict[str, Any]) -> Optional[float]:
    """First sample's value of one snapshot entry (None on error/empty)."""
    if not snapshot_entry or snapshot_entry.get("status") != "success":
        return None
    samples = snapshot_entry.get("samples") or []
    return samples[0]["value"] if samples else None


# ---------------------------------------------------------------------------
# A5.2: client-vs-cluster divergence
# ---------------------------------------------------------------------------


def divergence_check(
    client_steps: List[Dict[str, Any]],
    cluster_steps: List[Dict[str, Any]],
    baseline_step: Optional[Dict[str, Any]] = None,
    client_p99_growth_pct: float = 20.0,
    cluster_flat_pct: float = 5.0,
) -> Dict[str, Any]:
    """Flag steps where client p99 climbs while cluster-side is flat.

    ``client_steps``/``cluster_steps`` are aligned by ``name``: client
    entries carry p99_ms (plus ops/mb per s), cluster entries carry
    cluster_mbps (or iops). The baseline for "climbs" is the first step
    (or ``baseline_step`` when given). A step is flagged when its
    client p99 grew more than ``client_p99_growth_pct`` over the
    baseline while the cluster-side rate stayed within
    ``cluster_flat_pct`` of the baseline - the client path degraded in
    a way the cluster never saw (pure function, unit-tested).
    """
    base = baseline_step or (client_steps[0] if client_steps else None)
    if base is None:
        return {"flags": [], "steps": []}
    cluster_by_name = {s.get("name"): s for s in cluster_steps}
    base_cluster = cluster_by_name.get(base.get("name")) or {}
    base_p99 = base.get("p99_ms")
    base_rate = base_cluster.get("cluster_mbps")
    flags: List[Dict[str, Any]] = []
    rows = []
    for step in client_steps:
        cluster = cluster_by_name.get(step.get("name")) or {}
        row = {
            "name": step.get("name"),
            "client_p99_ms": step.get("p99_ms"),
            "cluster_mbps": cluster.get("cluster_mbps"),
        }
        rows.append(row)
        if base_p99 in (None, 0) or step.get("p99_ms") is None:
            continue
        p99_growth = 100.0 * (step["p99_ms"] - base_p99) / base_p99
        # "cluster-side rate stayed flat" requires an actual cluster-side
        # rate: with prometheus absent (base rate missing, or this step's
        # rate missing) there is no cluster data to compare against, and
        # absence must never be reported as divergence evidence
        rate_flat = False
        if base_rate not in (None, 0) and cluster.get("cluster_mbps") is not None:
            rate_change = 100.0 * abs(cluster["cluster_mbps"] - base_rate) / base_rate
            rate_flat = rate_change <= cluster_flat_pct
        if p99_growth > client_p99_growth_pct and rate_flat:
            flags.append(
                {
                    "name": step.get("name"),
                    "p99_growth_pct": round(p99_growth, 1),
                    "cluster_rate_change_pct": round(
                        (
                            100.0
                            * (cluster.get("cluster_mbps", 0) - base_rate)
                            / base_rate
                            if base_rate
                            else 0.0
                        ),
                        1,
                    ),
                    "why": "client p99 climbed while cluster-side rate stayed flat "
                    "- drop in the path (A5.2)",
                }
            )
    return {
        "flags": flags,
        "steps": rows,
        "baseline": {"p99_ms": base_p99, "cluster_mbps": base_rate},
    }
