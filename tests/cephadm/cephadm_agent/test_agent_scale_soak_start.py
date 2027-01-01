"""
Detached multi-day soak - start (HRN-A2 / IBMCEPHQE-27469).

The LAST test of the soak-start suite chain (B1 -> B2 -> TC-B3 ->
this). The client IO workers are already running in steady mode under
nohup; this case starts the cluster-side half that survives run.py job
boundaries:

  * discovers an ssh path from the installer to cluster hosts (canary-
    verified; ``soak_ssh_cmd`` in the suite yaml overrides discovery)
  * deploys + nohups soak_collector.py on the installer (samples the
    active mgr's RSS/CPU every soak_sample_interval, snapshots
    `ceph cephadm agent-stats`, heartbeat status.json, stop-file control)
  * verifies the first heartbeat
  * writes soak_state.json (planned end = now + soak_days) and returns

run.py then exits and the Jenkins job ends; the collector and the
workers keep running for days. The follow-up gate job runs
test_agent_scale_soak_gate.py against the same cluster to evaluate the
RSS slope gate (the 23394/20993 sign-off criterion).
"""

from __future__ import annotations

import time

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    allocate_clients,
    discover_mgr_ssh,
    read_worker_stats,
    run_burst_case,
    start_soak_collector,
    utc_now,
    worker_alive,
    worker_failure_detail,
    write_soak_state,
)


def execute_soak_start(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    log.info("=== detached multi-day soak: start ===")
    soak_days = float(scale.get("soak_days") or 0)
    if soak_days <= 0:
        raise AssertionError(
            "the detached soak requires soak_days > 0 in the suite config"
        )

    # The IO fleet must be alive in steady mode - it carries the soak
    assignments = allocate_clients(ceph_cluster, scale)
    dead = [a["node"] for a in assignments if not worker_alive(a["node"])]
    if dead:
        raise AssertionError(
            "IO workers died before the soak started: {0}\n{1}".format(
                [n.hostname for n in dead],
                "\n".join(
                    "  {0}: {1}".format(n.hostname, worker_failure_detail(n))
                    for n in dead
                ),
            )
        )
    not_steady = [
        a["node"].hostname
        for a in assignments
        if read_worker_stats(a["node"]).get("mode") != "steady"
    ]
    if not_steady:
        raise AssertionError(
            "workers not in steady mode: {0} (start this suite after TC-B3)".format(
                not_steady
            )
        )

    ssh_cmd = ""
    if str(scale.get("soak_mode", "remote-ps")) == "remote-ps":
        ssh_cmd = discover_mgr_ssh(installer, scale)
        if not ssh_cmd:
            raise AssertionError(
                "no working ssh path from the installer to cluster hosts; set "
                "soak_ssh_cmd in the suite yaml (template with a {host} "
                "placeholder) and re-run"
            )

    rec = TimingRecord(name="soak_start", started_at=utc_now())
    t0 = time.time()
    heartbeat = start_soak_collector(installer, scale, ssh_cmd)

    planned_end = time.time() + soak_days * 86400.0
    write_soak_state(
        installer,
        {
            "started_at": time.time(),
            "started_ts": utc_now(),
            "planned_end": planned_end,
            "soak_days": soak_days,
            "ssh_cmd": ssh_cmd,
            "workers": len(assignments),
            "gate_knobs": {
                "max_rss_slope_kb_per_hour": float(
                    scale.get("max_rss_slope_kb_per_hour", 0) or 0
                ),
                "soak_slope_warmup_hours": float(
                    scale.get("soak_slope_warmup_hours", 1.0) or 1.0
                ),
                "soak_slope_min_samples": int(
                    scale.get("soak_slope_min_samples", 20) or 20
                ),
            },
        },
    )
    rec.finish(t0, workers=len(assignments), heartbeat=heartbeat.get("rss_kb"))
    timings.append(rec)

    log.info(
        "PASS soak start: collector alive (heartbeat rss_kb={0}), {1} workers "
        "in steady, planned gate at {2:.0f}s out ({3} days). Run the gate "
        "suite ({4}) against this cluster on/after the planned end.".format(
            heartbeat.get("rss_kb"),
            len(assignments),
            soak_days * 86400.0,
            soak_days,
            "test_agent_scale_soak_gate.py",
        )
    )
    return {
        "soak_days": soak_days,
        "planned_end": planned_end,
        "workers": len(assignments),
        "collector_heartbeat": heartbeat,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: start the detached multi-day soak."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="soak_start",
        execute=execute_soak_start,
        watch_health=True,
        check_agent_down=False,
    )
