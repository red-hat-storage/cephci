"""Upstream 83705/83704 dataset packaging (HRN-A7 / IBMCEPHQE-27486).

Assembles the harness evidence the upstream fake-OSD mgr test (ceph
tracker #83705) needs into a publishable JSON: CLI-p99 vs agent report
cadence (the A4 poll latencies against the agent-stats pacing rate),
post-failover pg_ready windows (the mgr's PG-map repopulation time -
``ceph pg stat -f json`` reports ``pg_info.pg_ready``, false after an
mgr restart until the PG map is current), and prometheus collect
durations (the scrape + query path cost that the 83704 stats pipeline
work cares about).

Pure assembler + one fabric probe; the dataset lands in the case log
dir as ``<case>_83705_dataset.json`` ready to attach to the tracker
threads.
"""

from __future__ import annotations

import json
import os
import time
from typing import Any, Dict, List, Optional

from cephadm_agent.helpers import log, shell
from cephadm_agent.utils.scale_helpers import utc_now


def parse_pg_stat(text: str) -> Dict[str, Any]:
    """`ceph pg stat -f json` -> {"pg_ready": bool|None} (pure).

    The mgr wraps PG-map commands in a pg_info section carrying the
    pg_ready bool (DaemonServer::dump_pg_ready) - false after an mgr
    restart until the PG map is repopulated, which is exactly the
    post-failover window upstream 83705 models.
    """
    try:
        data = json.loads(text or "")
    except ValueError:
        return {"pg_ready": None}
    info = data.get("pg_info") or {}
    ready = info.get("pg_ready")
    if ready is None:
        ready = data.get("pg_ready")
    if ready is None:
        return {"pg_ready": None}
    return {"pg_ready": bool(ready)}


def pg_ready_window(
    installer, t_failover: float, timeout: float = 900.0
) -> Dict[str, Any]:
    """Wall time from an mgr failover until pg_ready is true again.

    Polls `ceph pg stat -f json` every 10 s (bounded by ``timeout``);
    a window that times out is recorded as exhausted, not raised - the
    dataset wants the number, and an exhausted window is itself a
    finding.
    """
    t0 = time.time()
    deadline = t0 + timeout
    ready_at = None
    polls = 0
    while time.time() < deadline:
        polls += 1
        try:
            out, _ = shell(installer, "ceph pg stat -f json")
            if parse_pg_stat(out).get("pg_ready") is True:
                ready_at = time.time()
                break
        except Exception as exc:
            log.info("pg_ready poll failed: {0}".format(exc))
        time.sleep(10)
    return {
        "t_failover": t_failover,
        "ready_at": ready_at,
        "window_sec": round(ready_at - t_failover, 3) if ready_at is not None else None,
        "exhausted": ready_at is None,
        "polls": polls,
    }


def _cli_p99(poll_latencies: Dict[str, Any]) -> Dict[str, Any]:
    """Per-command p99 + stall counts from the A4 poll summaries."""
    out = {}
    for source, summary in (poll_latencies or {}).items():
        if not isinstance(summary, dict):
            continue
        stalls = summary.get("stalls") or []
        entry = {"stalls": len(stalls)}
        for label, block in summary.items():
            if isinstance(block, dict) and block.get("p99") is not None:
                entry[label] = block["p99"]
        out[source] = entry
    return out


def assemble_83705_dataset(
    *,
    poll_latencies: Optional[Dict[str, Any]] = None,
    agent_stats_summary: Optional[Dict[str, Any]] = None,
    pg_ready_windows: Optional[List[Dict[str, Any]]] = None,
    prom_collect: Optional[Dict[str, Any]] = None,
    metadata: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """The publishable dataset (pure). Inputs come from case results:
    ``poll_latencies`` (A4), ``agent_stats_summary`` (pacing refresh_rate
    = the report cadence), ``pg_ready_windows`` (pg_ready_window results),
    ``prom_collect`` (snapshot durations/scrape_duration samples),
    ``metadata`` (A6.3 case metadata)."""
    cadence = {}
    if agent_stats_summary:
        pacing = agent_stats_summary.get("pacing") or {}
        cadence = {
            "pacing_avg_concurrency": pacing.get("avg_concurrency"),
            "pacing_refresh_rate": pacing.get("refresh_rate"),
            "reports_delta": agent_stats_summary.get("reports_delta"),
        }
    return {
        "dataset": "ceph-mgr-stats-pipeline-83705",
        "assembled_at": utc_now(),
        "cli_p99_sec": _cli_p99(poll_latencies or {}),
        "agent_report_cadence": cadence,
        "pg_ready_windows": pg_ready_windows or [],
        "prom_collect": prom_collect or {},
        "case_metadata": metadata or {},
    }


def write_dataset(log_dir: str, case_id: str, dataset: Dict[str, Any]) -> str:
    """Write the dataset JSON next to the case artifacts; returns path."""
    os.makedirs(log_dir or ".", exist_ok=True)
    path = os.path.join(log_dir or ".", "{0}_83705_dataset.json".format(case_id))
    tmp = "{0}.tmp".format(path)
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(dataset, fh, indent=2, sort_keys=True)
        fh.write("\n")
    os.replace(tmp, path)
    return path
