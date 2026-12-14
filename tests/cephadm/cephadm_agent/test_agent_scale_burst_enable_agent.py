"""
TC-U4 — Enable the cephadm agent (upgrade-path suite), pre/post upgrade.

Used twice around the upgrade in the staged (upgrade-path) suite:

  * pre-upgrade  (agent_required: false) — best effort: the 9.2 baseline
    build may not know mgr/cephadm/use_agent; the case logs which path it
    took instead of failing, so the upgrade always proceeds
  * post-upgrade (agent_required: true)  — the umbrella mgr must accept
    the option and N/N agents must come up; agent-stats snapshot recorded

Records `ceph versions` either way so the pre/post upgrade trains are
visible in the timing artifacts.
"""

from __future__ import annotations

import time
from typing import Any, Dict, List

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    run_burst_case,
    running_agent_hostnames,
    utc_now,
    wait_for_agents_running,
)
from cephadm_agent.utils.scale_helpers import ensure_use_agent


def execute_enable_agent(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    required = bool(scale.get("agent_required", True))
    expected_hosts = int(scale["expected_hosts"])
    log.info(
        "=== TC-U4: enable cephadm agent (agent_required={0}) ===".format(required)
    )

    rec = TimingRecord(name="tcU4_enable_agent", started_at=utc_now())
    t0 = time.time()
    try:
        ensure_use_agent(installer)
        enabled = True
    except Exception as exc:
        if required:
            raise AssertionError(
                "mgr/cephadm/use_agent could not be enabled: {0}".format(exc)
            )
        log.warning(
            "use_agent enable failed on this build (pre-upgrade baseline "
            "without the option? agent will be enabled post-upgrade): "
            "{0}".format(exc)
        )
        enabled = False

    # which train is running (pre/post upgrade evidence for the report)
    try:
        out, _ = orch.timed_orch("ceph versions", name="tcU4_ceph_versions")
        log.info("cluster versions: {0}".format((out or "").strip()))
    except Exception as exc:
        log.warning("ceph versions failed: {0}".format(exc))

    agents = set()
    if enabled:
        try:
            a_run = wait_for_agents_running(
                installer, expected_hosts, timeout=scale["agent_timeout"]
            )
            timings.append(a_run)
            agents = running_agent_hostnames(installer)
        except AssertionError as exc:
            if required:
                raise
            log.warning(
                "agents did not come up on this build (expected pre-upgrade "
                "when the baseline lacks the agent): {0}".format(exc)
            )
            agents = running_agent_hostnames(installer)

    rec.finish(
        t0,
        use_agent_enabled=enabled,
        agents=len(agents),
        expected_hosts=expected_hosts,
        agent_required=required,
    )
    timings.append(rec)

    if enabled and agents:
        try:
            stats = agent_stats.snapshot_once()
            reports = stats.get("reports", {})
            log.info(
                "agent-stats after enable: pacing={0} unique_hosts={1} "
                "reports={2}".format(
                    stats.get("pacing"),
                    reports.get("unique_hosts"),
                    reports.get("total"),
                )
            )
        except Exception as exc:
            log.warning("agent-stats snapshot after enable failed: {0}".format(exc))

    log.info(
        "PASS TC-U4: use_agent={0} agents={1}/{2} (required={3})".format(
            enabled, len(agents), expected_hosts, required
        )
    )
    return {
        "use_agent_enabled": enabled,
        "agents": len(agents),
        "expected_hosts": expected_hosts,
        "agent_required": required,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-U4 enable agent (abort-on-fail per suite config)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcU4",
        execute=execute_enable_agent,
        watch_health=True,
        check_agent_down=False,
    )
