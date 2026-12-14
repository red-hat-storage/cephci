"""
TC-E1/TC-E3 — Staged expansion under client IO (upgrade-path suite).

Adds the conf hosts of ONE role (``expand_role``: osd | rgw) that are not
yet in the cluster — one `ceph orch apply -i` host spec, labels from the
conf roles — while the client IO workers run their 70/30 (+delete) mix:

  * osd (TC-E1) — host add + OSD drivegroup re-apply; waits for
    hosts/agents online and the full OSD count (the drivegroup spec is
    `label: osd`, so the new hosts are picked up by the same spec).
  * rgw (TC-E3) — host add; the already-applied `label: rgw` service spec
    reconciles daemons onto the new hosts; waits for the full rgw daemon
    count, then refreshes the per-zone haproxy backends so the load
    balancers front every daemon.

Every orch op is timed; agent N/N and host counts are gated at the end.
"""

from __future__ import annotations

import time
from typing import Any, Dict, List

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    build_burst_host_spec,
    deploy_haproxy,
    nodes_with_role,
    online_hostnames,
    osd_up_count,
    run_burst_case,
    running_agent_hostnames,
    utc_now,
    wait_for_agents_running,
    wait_for_hosts_online,
    wait_for_osds_up,
    wait_for_service,
    write_remote_file,
)
from cephadm_agent.utils.scale_helpers import ensure_use_agent


def _apply_hosts(installer, orch, nodes, remote: str, name: str) -> None:
    write_remote_file(installer, remote, build_burst_host_spec(nodes))
    orch.timed_exec(
        "cephadm shell --mount {0}:{0} -- ceph orch apply -i {0}".format(remote),
        name=name,
    )


def execute_tc_e(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    role = scale["expand_role"]
    if role not in ("osd", "rgw"):
        raise AssertionError(
            "expand_role must be 'osd' or 'rgw' (got {0!r})".format(role)
        )
    use_agent = bool(scale.get("use_agent", True))
    if use_agent:
        # post-upgrade the option must exist; idempotent when 9.2 already
        # accepted it pre-upgrade (TC-U4)
        ensure_use_agent(installer)

    present = online_hostnames(installer)
    present_short = {h.split(".")[0] for h in present}
    candidates = [
        n
        for n in nodes_with_role(ceph_cluster, role)
        if n.hostname not in present and n.hostname.split(".")[0] not in present_short
    ]
    if not candidates:
        raise AssertionError(
            "TC-E expansion found no unused '{0}' hosts in the conf — is "
            "this the right case for the cluster's current state?".format(role)
        )
    target_hosts = len(present) + len(candidates)
    if int(scale["expected_hosts"]) != target_hosts:
        raise AssertionError(
            "suite expected_hosts={0} does not match the expansion: {1} "
            "hosts now in cluster + {2} to add".format(
                scale["expected_hosts"], len(present), len(candidates)
            )
        )
    log.info(
        "=== TC-E: expand '{0}' — {1} new hosts ({2} -> {3}) under client "
        "IO ===".format(role, len(candidates), len(present), target_hosts)
    )

    # ---- 1. single host-add burst for the new tier ---------------------
    host_rec = TimingRecord(name="tcE_{0}_host_add".format(role), started_at=utc_now())
    t_host = time.time()
    remote = "/tmp/agent_expand_hosts.yaml"
    _apply_hosts(
        installer, orch, candidates, remote, "tcE_{0}_host_apply".format(role)
    )
    h_online = wait_for_hosts_online(
        installer, target_hosts, timeout=scale["host_timeout"]
    )
    timings.append(h_online)
    if use_agent:
        a_run = wait_for_agents_running(
            installer, target_hosts, timeout=scale["agent_timeout"]
        )
        timings.append(a_run)
        agents_up_sec = a_run.seconds
    else:
        agents_up_sec = 0
    host_rec.finish(
        t_host,
        hosts_added=len(candidates),
        hosts_total=target_hosts,
        hosts_online_sec=h_online.seconds,
        agents_up_sec=agents_up_sec,
    )
    timings.append(host_rec)

    # ---- 2. tier-specific growth ---------------------------------------
    if role == "osd":
        osd_rec = TimingRecord(name="tcE_osd_grow", started_at=utc_now())
        t_osd = time.time()
        expected_osds = int(scale["expected_osds"])
        osd_spec = (
            "service_type: osd\n"
            "service_id: {0}\n"
            "placement:\n"
            "  label: osd\n"
            "spec:\n"
            "  data_devices:\n"
            "    all: true\n"
        ).format(scale["osd_service_id"])
        remote = "/tmp/agent_expand_osd.yaml"
        write_remote_file(installer, remote, osd_spec)
        orch.timed_exec(
            "cephadm shell --mount {0}:{0} -- ceph orch apply -i {0}".format(remote),
            name="tcE_osd_spec_reapply",
        )
        o_up = wait_for_osds_up(
            installer, expected_osds, timeout=scale["osd_timeout"]
        )
        timings.append(o_up)
        osd_rec.finish(t_osd, osds_target=expected_osds, osds_up_sec=o_up.seconds)
        timings.append(osd_rec)
        grown = {"osds": osd_up_count(installer), "osds_target": expected_osds}
    else:
        rgw_rec = TimingRecord(name="tcE_rgw_grow", started_at=utc_now())
        t_rgw = time.time()
        rgw_count = int(scale["rgw_count"])
        rgw_svc = wait_for_service(
            installer,
            orch,
            "rgw.{0}".format(scale["rgw_service_id"]),
            rgw_count,
            scale["service_timeout"],
        )
        timings.append(rgw_svc)
        rgw_rec.finish(t_rgw, rgw_target=rgw_count, rgw_up_sec=rgw_svc.seconds)
        timings.append(rgw_rec)
        # refresh the per-zone haproxy backends so every new daemon is
        # fronted (no-op without haproxy nodes in the conf)
        haproxy = deploy_haproxy(ceph_cluster, installer, scale, timings, orch)
        grown = {
            "rgw_daemons": rgw_count,
            "haproxy_balancers": len(haproxy),
        }

    # ---- 3. validation ---------------------------------------------------
    hosts = online_hostnames(installer)
    agents = running_agent_hostnames(installer) if use_agent else set()
    problems = []
    if len(hosts) < target_hosts:
        problems.append("hosts {0}/{1}".format(len(hosts), target_hosts))
    if use_agent and len(agents) < target_hosts:
        problems.append("agents {0}/{1}".format(len(agents), target_hosts))
    if role == "osd" and osd_up_count(installer) < int(scale["expected_osds"]):
        problems.append(
            "osds {0}/{1}".format(osd_up_count(installer), scale["expected_osds"])
        )
    if problems:
        raise AssertionError("TC-E expansion incomplete: {0}".format(problems))

    try:
        stats = agent_stats.snapshot_once()
        reports = stats.get("reports", {})
        log.info(
            "agent-stats after {0} expansion: pacing={1} unique_hosts={2} "
            "reports={3}".format(
                role, stats.get("pacing"), reports.get("unique_hosts"),
                reports.get("total"),
            )
        )
    except Exception as exc:
        log.warning("agent-stats snapshot after expansion failed: {0}".format(exc))

    log.info(
        "PASS TC-E ({0}): hosts={1} agents={2} {3}".format(
            role, len(hosts), len(agents), grown
        )
    )
    result: Dict[str, Any] = {
        "expand_role": role,
        "hosts": len(hosts),
        "agents": len(agents),
        "hosts_added": len(candidates),
    }
    result.update(grown)
    return result


def run(ceph_cluster, **kw):
    """CephCI entry: TC-E expansion under IO (abort-on-fail in suite)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcE",
        execute=execute_tc_e,
        watch_health=True,
        check_agent_down=True,
    )
