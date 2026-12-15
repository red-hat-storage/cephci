"""
TC-U4 / TC-U4b — Enable the cephadm agent (upgrade-path suite), pre/post upgrade.

Used twice around the upgrade in the staged (upgrade-path) suite:

  * pre-upgrade  (agent_required: false) — best effort: the 9.2 baseline
    build may not know mgr/cephadm/use_agent; the case logs which path it
    took instead of failing, so the upgrade always proceeds. When the
    baseline does bring agents up, the current cert_store state is written
    to the installer as the pre-upgrade snapshot that TC-U4d gates the
    legacy→per-target migration (PR366 A15) against.
  * post-upgrade (agent_required: true)  — the umbrella mgr must accept
    the option and N/N agents must come up; agent-stats snapshot recorded;
    listener pre-flight (somaxconn) asserted; every running agent must
    report a real version in orch ps (B8, the Run-5 `<unknown>` regression).

Records `ceph versions` either way so the pre/post upgrade trains are
visible in the timing artifacts.
"""

from __future__ import annotations

import time

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    assert_agent_versions_known,
    check_somaxconn_preflight,
    run_burst_case,
    running_agent_hostnames,
    utc_now,
    wait_for_agents_running,
)
from cephadm_agent.utils.scale_cert_store import write_cert_store_snapshot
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
        # listener pre-flight: gate on the target build, warn on the baseline
        try:
            check_somaxconn_preflight(ceph_cluster, installer, scale)
        except AssertionError as exc:
            if required:
                raise
            log.warning(
                "somaxconn pre-flight failed on the baseline build "
                "(gated post-upgrade): {0}".format(exc)
            )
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

    # B8 gate (Run-5 `<unknown>` orch ps regression): every running agent
    # must report a real version — gate the target build, warn on the baseline
    version_summary = None
    if enabled and agents:
        try:
            version_summary = assert_agent_versions_known(
                installer, orch, label="TC-U4b" if required else "TC-U4"
            )
        except AssertionError as exc:
            if required:
                raise
            log.warning(
                "agent version gate failed on the baseline build (gated "
                "post-upgrade): {0}".format(exc)
            )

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

    # Pre-upgrade only: persist the cert_store state for TC-U4d's A15
    # migration gate. Always write the file (even empty) so TC-U4d can tell
    # "no pre-upgrade agent state" apart from "snapshot missing".
    if not required:
        try:
            write_cert_store_snapshot(installer, orch)
        except Exception as exc:
            log.warning(
                "cert_store pre-upgrade snapshot failed (TC-U4d will treat "
                "the migration path as N/A): {0}".format(exc)
            )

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
        "agent_versions": version_summary,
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
