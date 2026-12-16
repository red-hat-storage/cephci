"""
TC-B1 — Single-burst cluster deployment with the cephadm agent (249/591 nodes).

Bootstrap already added the first host (installer, use_agent=true). This case
adds every remaining non-client node with ONE `ceph orch apply -i` host spec
(single burst), waits for hosts/agents/OSDs, then deploys the base services:
mon + mgr (one pair per zone), the OSD drivegroup and the monitoring stack.

Every orch operation is timed (OrchestrationTimer); the active mgr RSS and
cluster health are sampled by the BackgroundMonitor threads throughout.
Suite: abort-on-fail — TC-B2..TC-B4 depend on the deployed cluster.
"""

from __future__ import annotations

import time
from typing import Any, Dict, Optional

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    apply_pre_burst_config,
    assert_agent_versions_known,
    build_burst_host_spec,
    check_somaxconn_preflight,
    mon_quorum_names,
    nodes_with_role,
    online_hostnames,
    osd_up_count,
    run_burst_case,
    running_agent_hostnames,
    staged_initial_nodes,
    utc_now,
    wait_for_agents_running,
    wait_for_hosts_online,
    wait_for_osds_up,
    wait_for_service,
    write_remote_file,
)
from cephadm_agent.utils.scale_helpers import ensure_use_agent


def _apply_spec_docs(installer, orch, remote: str, docs: str, name: str) -> None:
    """Write a multi-doc spec file and apply it (timed)."""
    write_remote_file(installer, remote, docs)
    # timed_exec: the command already carries its own `cephadm shell` prefix
    # (the --mount option must precede the first `--`, so it cannot go
    # through the prefixing timed_orch).
    orch.timed_exec(
        "cephadm shell --mount {0}:{0} -- ceph orch apply -i {0}".format(remote),
        name=name,
    )


def _svc_doc(
    service_type: str,
    service_id: Optional[str],
    placement: Dict[str, Any],
    spec: Dict[str, Any] = None,
) -> str:
    lines = ["service_type: {0}".format(service_type)]
    if service_id:
        # mon/mgr take no service_id; every other service type does
        lines.append("service_id: {0}".format(service_id))
    lines.append("placement:")
    for key, value in placement.items():
        if isinstance(value, list):
            lines.append("  {0}:".format(key))
            lines.extend("    - {0}".format(v) for v in value)
        else:
            lines.append("  {0}: {1}".format(key, value))
    if spec:
        lines.append("spec:")
        for key, value in spec.items():
            lines.append("  {0}: {1}".format(key, value))
    return "\n".join(lines) + "\n"


def execute_tc_b1(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    use_agent = bool(scale.get("use_agent", True))
    log.info("=== TC-B1: single-burst deployment (use_agent={0}) ===".format(use_agent))
    if use_agent:
        ensure_use_agent(installer)
        # listener pre-flight before the fleet comes up: the agent endpoint's
        # cheroot backlog (512) is kernel-capped by somaxconn (PR366 §6.3)
        check_somaxconn_preflight(ceph_cluster, installer, scale)

    expected_hosts = int(scale["expected_hosts"])
    expected_osds = int(scale["expected_osds"])

    # fail fast on a conf/suite mismatch instead of hanging the host
    # timeout: cluster_nodes() excludes pure-client/haproxy VMs, and the
    # staged-initial knobs (upgrade-path suite) shrink the deploy set, so
    # expected_hosts must equal the CEPH host count being added in THIS
    # case — not necessarily the total VM count of the conf
    initial_nodes = staged_initial_nodes(ceph_cluster, scale)
    if expected_hosts != len(initial_nodes):
        raise AssertionError(
            "suite expected_hosts={0} does not match the conf: {1} ceph "
            "hosts in the deploy set (client/haproxy VMs are never added "
            "to ceph orch — set expected_hosts to the ceph-host count "
            "being deployed in this case)".format(expected_hosts, len(initial_nodes))
        )

    # ---- 0. pre-burst cluster config ------------------------------------
    # Must land BEFORE the fleet comes up:
    #   mon_config_key_max_entry_size 256 KiB — the host-inventory blob for
    #     a 543-host fleet exceeds the mon's 64 KiB default, the write is
    #     rejected with EFBIG and the excess hosts are never persisted
    #     (stray-daemon fallback after the next mgr restart)
    #   mgr file logging — journald-captured stderr is rate-limited at
    #     fleet scale; /var/log/ceph/<fsid>/mgr-*.log keeps the evidence
    pre_burst_cfg = apply_pre_burst_config(installer, scale)

    # ---- 1. single-burst host add -------------------------------------
    present = online_hostnames(installer)
    present_short = {h.split(".")[0] for h in present}
    to_add = [
        n
        for n in initial_nodes
        if n.hostname not in present and n.hostname.split(".")[0] not in present_short
    ]
    log.info(
        "Burst host add: {0} new hosts ({1} already present)".format(
            len(to_add), len(present)
        )
    )
    burst_rec = TimingRecord(name="tcB1_burst_host_apply", started_at=utc_now())
    t_burst = time.time()
    write_remote_file(
        installer, "/tmp/agent_burst_hosts.yaml", build_burst_host_spec(to_add)
    )
    orch.timed_exec(
        "cephadm shell --mount /tmp/agent_burst_hosts.yaml:/tmp/agent_burst_hosts.yaml "
        "-- ceph orch apply -i /tmp/agent_burst_hosts.yaml",
        name="tcB1_burst_host_apply",
    )

    h_online = wait_for_hosts_online(
        installer, expected_hosts, timeout=scale["host_timeout"]
    )
    timings.append(h_online)
    # agent waits only make sense with use_agent (the upgrade-path suite
    # deploys its initial footprint on a build without the agent; TC-U4
    # enables and verifies agents later)
    if use_agent:
        a_run = wait_for_agents_running(
            installer, expected_hosts, timeout=scale["agent_timeout"]
        )
        timings.append(a_run)
        agents_up_sec = a_run.seconds
    else:
        agents_up_sec = 0
    burst_rec.finish(
        t_burst,
        hosts_added=len(to_add),
        hosts_total=expected_hosts,
        hosts_online_sec=h_online.seconds,
        agents_up_sec=agents_up_sec,
    )
    timings.append(burst_rec)

    # agent-stats right after the fleet came up: pacing in force at N hosts
    # and how many distinct hosts have reported (metadata gate evidence).
    try:
        stats = agent_stats.snapshot_once()
        reports = stats.get("reports", {})
        log.info(
            "agent-stats after burst: pacing={0} unique_hosts={1} reports={2} "
            "first_contact={3} queue_max={4}".format(
                stats.get("pacing"),
                reports.get("unique_hosts"),
                reports.get("total"),
                reports.get("first_contact"),
                (stats.get("http_pool") or {}).get("queue_max_observed"),
            )
        )
    except Exception as exc:
        log.warning("agent-stats snapshot after burst failed: {0}".format(exc))

    # ---- 2. mon + mgr, one pair per zone ------------------------------
    mon_hosts = sorted(n.hostname for n in nodes_with_role(ceph_cluster, "mon"))
    mgr_hosts = sorted(n.hostname for n in nodes_with_role(ceph_cluster, "mgr"))
    log.info("mon hosts: {0}; mgr hosts: {1}".format(mon_hosts, mgr_hosts))

    mon_rec = TimingRecord(name="tcB1_mon_deploy", started_at=utc_now())
    t_mon = time.time()
    _apply_spec_docs(
        installer,
        orch,
        "/tmp/agent_burst_mon.yaml",
        _svc_doc("mon", None, {"hosts": mon_hosts}),
        "tcB1_apply_mon_spec",
    )
    mon_svc = wait_for_service(
        installer, orch, "mon", int(scale["mon_count"]), scale["service_timeout"]
    )
    timings.append(mon_svc)
    quorum = mon_quorum_names(installer, orch)
    if len(quorum) != int(scale["mon_count"]):
        raise AssertionError(
            "mon quorum is {0} (expected {1}): {2}".format(
                len(quorum), scale["mon_count"], quorum
            )
        )
    mon_rec.finish(t_mon, quorum=len(quorum), mon_hosts=mon_hosts)
    timings.append(mon_rec)

    mgr_rec = TimingRecord(name="tcB1_mgr_deploy", started_at=utc_now())
    t_mgr = time.time()
    _apply_spec_docs(
        installer,
        orch,
        "/tmp/agent_burst_mgr.yaml",
        _svc_doc("mgr", None, {"hosts": mgr_hosts}),
        "tcB1_apply_mgr_spec",
    )
    mgr_svc = wait_for_service(
        installer, orch, "mgr", int(scale["mgr_count"]), scale["service_timeout"]
    )
    timings.append(mgr_svc)
    mgr_rec.finish(t_mgr, mgr_hosts=mgr_hosts)
    timings.append(mgr_rec)
    if use_agent:
        # re-check on whichever mgr is active now that the per-zone pairs
        # are up (the bootstrap check above saw only the initial mgr)
        check_somaxconn_preflight(ceph_cluster, installer, scale)

    # ---- 3. OSDs (all available devices on osd-labelled hosts) --------
    osd_rec = TimingRecord(name="tcB1_osd_deploy", started_at=utc_now())
    t_osd = time.time()
    osd_spec = (
        "service_type: osd\n"
        "service_id: {0}\n"
        "placement:\n"
        "  label: osd\n"
        "spec:\n"
        "  data_devices:\n"
        "    all: true\n"
    ).format(scale["osd_service_id"])
    _apply_spec_docs(
        installer,
        orch,
        "/tmp/agent_burst_osd.yaml",
        osd_spec,
        "tcB1_apply_osd_spec",
    )
    o_up = wait_for_osds_up(installer, expected_osds, timeout=scale["osd_timeout"])
    timings.append(o_up)
    osd_rec.finish(t_osd, osds_target=expected_osds, osds_up_sec=o_up.seconds)
    timings.append(osd_rec)

    # ---- 4. monitoring stack over the whole fleet ----------------------
    monitor_rec = TimingRecord(name="tcB1_monitoring_deploy", started_at=utc_now())
    t_monitoring = time.time()
    for cmd in (
        "ceph orch apply prometheus --placement=count:1",
        "ceph orch apply grafana --placement=count:1",
        "ceph orch apply alertmanager --placement=count:1",
        'ceph orch apply node-exporter --placement="*"',
        'ceph orch apply crash --placement="*"',
    ):
        try:
            orch.timed_orch(cmd, name="tcB1_monitoring")
        except Exception as exc:
            log.warning("monitoring apply failed ({0}): {1}".format(cmd, exc))
    ne_svc = wait_for_service(
        installer, orch, "node-exporter", expected_hosts, scale["service_timeout"]
    )
    timings.append(ne_svc)
    monitor_rec.finish(t_monitoring)
    timings.append(monitor_rec)

    # ---- 5. validation --------------------------------------------------
    hosts = online_hostnames(installer)
    agents = running_agent_hostnames(installer) if use_agent else set()
    osds = osd_up_count(installer)
    problems = []
    if len(hosts) < expected_hosts:
        problems.append("hosts {0}/{1}".format(len(hosts), expected_hosts))
    if use_agent and len(agents) < expected_hosts:
        problems.append("agents {0}/{1}".format(len(agents), expected_hosts))
    if osds < expected_osds:
        problems.append("osds {0}/{1}".format(osds, expected_osds))
    if problems:
        raise AssertionError("TC-B1 deployment incomplete: {0}".format(problems))

    # B8 gate (Run-5 `<unknown>` regression): every running agent must show
    # a real version in orch ps
    version_summary = None
    if use_agent:
        version_summary = assert_agent_versions_known(installer, orch, label="TC-B1")

    log.info(
        "PASS TC-B1: hosts={0} agents={1} osds={2} mons={3} "
        "burst={4}s mon={5}s mgr={6}s osd={7}s".format(
            len(hosts),
            len(agents),
            osds,
            len(quorum),
            burst_rec.seconds,
            mon_rec.seconds,
            mgr_rec.seconds,
            osd_rec.seconds,
        )
    )
    return {
        "hosts": len(hosts),
        "agents": len(agents),
        "osds": osds,
        "mons": len(quorum),
        "agent_versions": version_summary,
        "pre_burst_config": pre_burst_cfg,
        "burst_host_apply_sec": burst_rec.seconds,
        "mon_deploy_sec": mon_rec.seconds,
        "mgr_deploy_sec": mgr_rec.seconds,
        "osd_deploy_sec": osd_rec.seconds,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B1 single-burst deployment (abort-on-fail in suite)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB1",
        execute=execute_tc_b1,
        watch_health=False,
        check_agent_down=False,
    )
