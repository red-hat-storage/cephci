"""
Shared ops for the cephadm-agent single-burst scale suites (249/591 nodes).

Suite layout (see suites/<release>/scale/agent/tier3-cephadm-agent-scale-*.yaml
and conf/<release>/scale/agent/<N>-node-agent-scale.yaml):

  TC-B1 test_agent_scale_burst_deploy.py    - one-shot burst host add + agents
                                              + mon/mgr/osd/monitoring
  TC-B2 test_agent_scale_burst_services.py  - mds (half active / half
                                              standby-replay), rgw (fastEC 2+2
                                              data pool), 5 zone-pinned NFS
                                              clusters
  TC-B3 test_agent_scale_burst_fill.py      - clients (half RGW / half NFS)
                                              fill the cluster to ~10% stored
                                              (~20% raw), then every client
                                              runs 70% read / 30% write
  TC-B4 test_agent_scale_burst_steady.py    - soak under the 70/30 client IO
                                              with the mgr-RSS and
                                              orchestration-timing monitors,
                                              then stop IO and report

Case logic lives in the TC modules; zone/role topology helpers, the
orchestration timer, the client-worker deployment and the per-case harness
live here so a new TC is a thin module + suite entry (same convention as
scale_regression_ops.py).
"""

from __future__ import annotations

import glob
import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Callable, Dict, List, Optional, Tuple

from cephadm_agent.helpers import get_fsid, get_node_for_host, log, setup_run, shell
from cephadm_agent.utils.collate_scale_timings import (
    TIMINGS_AGGREGATE_NAME,
    load_run_timings,
    write_case_timings,
    write_html_report,
)
from cephadm_agent.utils.daemon_packs import build_monitor_packs
from cephadm_agent.utils.scale_helpers import (
    BackgroundMonitor,
    PollTimer,
    TimingRecord,
    get_active_mgr_hostname,
    online_hostnames,
    osd_up_count,
    running_agent_hostnames,
    utc_now,
    wait_for_agents_running,
    wait_for_hosts_online,
    wait_for_osds_up,
)
from cephadm_agent.utils.scale_regression_ops import (
    _publish_share,
    _resolve_log_dir,
)
from cephadm_agent.utils.upstream_dataset import assemble_83705_dataset, write_dataset

ExecuteFn = Callable[
    [Any, Any, Dict[str, Any], List[TimingRecord], Any, Any, Any], Dict[str, Any]
]

WORKER_DIR = "/tmp/agent_burst"
WORKER_SCRIPT = "client_io_worker.py"


# ---------------------------------------------------------------------------
# suite wall-clock budget (deadline-aware soak)
# ---------------------------------------------------------------------------


def _suite_start_epoch() -> Optional[float]:
    """Best-effort wall-clock start of the cephci suite run.

    All suite tests execute inside run.py's own process, and run.py creates
    the run directory (/tmp/cephci-run-<ID>) before the first test. The
    oldest top-level file in the *active* run dir is therefore created at
    (or seconds after) suite start. Returns None when no anchor is found;
    callers must treat None as "do not clamp".
    """
    try:
        dirs = [d for d in glob.glob("/tmp/cephci-run-*") if os.path.isdir(d)]
        if not dirs:
            return None

        def latest_entry(d: str) -> float:
            try:
                entries = [os.path.join(d, f) for f in os.listdir(d)]
                return max(
                    (os.path.getmtime(e) for e in entries if os.path.exists(e)),
                    default=-1.0,
                )
            except OSError:
                return -1.0

        # The active run dir is the one most recently written to; stale dirs
        # from earlier runs would otherwise anchor the budget in the past.
        active = max(dirs, key=latest_entry)
        files = [
            os.path.join(active, f)
            for f in os.listdir(active)
            if os.path.isfile(os.path.join(active, f))
        ]
        mtimes = [os.path.getmtime(f) for f in files]
        if not mtimes:
            return None
        start = min(mtimes)
        log.info(
            "suite budget: anchored start={0} from {1}".format(
                time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(start)), active
            )
        )
        return start
    except Exception as exc:  # anchor is best-effort; never break the TC
        log.info("suite budget: start anchor unavailable ({0})".format(exc))
        return None


def clamp_soak_duration(scale: Dict[str, Any], desired: float) -> float:
    """Shrink the TC-B4 soak so its final gates finish inside the job budget.

    The Jenkins job wraps run.py in a wall-clock timeout that delivers
    SIGINT; when it fires mid-soak, TC-B4 loses the entire final phase
    (worker stop, IO aggregation, gates, report) and is recorded as Failed
    (test9: interrupted 43:55 into a 60-minute soak, 16 minutes short).

    The soak duration is clamped to what remains of suite_time_budget_sec
    (measured from the suite start anchor) minus soak_gate_reserve_sec, so
    TC-B4 completes with a full report even when the pre-soak phases
    (install/bootstrap/burst/fill/failover) ran long. Falls back to the
    configured duration when no anchor or no budget is configured.

    A2.3: a detached multi-day soak (``soak_days`` set) is EXEMPT - the
    soak outlives the job (the collector and workers run under nohup on
    the cluster, and a later gate-suite job evaluates the slope), so
    clamping to this job's wall clock would defeat the whole point.
    """
    if scale.get("soak_days"):
        log.info(
            "detached multi-day soak (soak_days={0}); soak clamping disabled".format(
                scale["soak_days"]
            )
        )
        return desired
    budget = float(scale.get("suite_time_budget_sec") or 0)
    reserve = float(scale.get("soak_gate_reserve_sec") or 600)
    minimum = float(scale.get("soak_min_duration") or 0)
    if budget <= 0:
        return desired
    start = _suite_start_epoch()
    if start is None:
        log.warning(
            "soak clamp: no suite-start anchor; running full soak ({0:.0f}s)".format(
                desired
            )
        )
        return desired
    now = time.time()
    available = start + budget - now - reserve
    if available >= desired:
        return desired
    if minimum and available < minimum:
        raise AssertionError(
            "suite budget exhausted before the TC-B4 soak: {0:.0f}s elapsed of "
            "{1:.0f}s budget leaves only {2:.0f}s for the soak (after the "
            "{3:.0f}s gate reserve), below the {4:.0f}s minimum. Increase "
            "suite_time_budget_sec / the job wrapper timeout, or trim the "
            "earlier TCs.".format(now - start, budget, available, reserve, minimum)
        )
    clamped = max(0.0, available)
    log.warning(
        "soak clamp: suite budget {0:.0f}s, {1:.0f}s elapsed -> shrinking soak "
        "from {2:.0f}s to {3:.0f}s to reserve {4:.0f}s for the final "
        "gates/report".format(budget, now - start, desired, clamped, reserve)
    )
    return clamped


# ---------------------------------------------------------------------------
# capacity governor
# ---------------------------------------------------------------------------

# Capacity-check severity classes. WARN-class ends the soak early with a
# note (the soak's purpose — agent behavior under IO — has been served;
# continuing net-growth writes past near-full only damages the cluster and
# every other metric the suite collects). ERR-class means raw exhaustion
# (an OSD/pool is FULL, recovery is blocked) and fails TC-B4 by default.
CAPACITY_STOP_WARN = ("OSD_NEARFULL", "OSD_BACKFILLFULL")
CAPACITY_STOP_ERR = ("OSD_FULL", "POOL_FULL", "PG_RECOVERY_FULL")


def check_capacity(installer, monitor, scale: Dict[str, Any]) -> Dict[str, Any]:
    """Capacity governor for the TC-B4 soak.

    The steady 70/30 IO profile is net-growth (every write creates a new
    object), so without a governor the suite keeps writing past the fill
    target until devices fill (test9: 20% fill target -> 36% raw, one 16 GiB
    OSD FULL, 11 pools full including '.mgr', a PG stuck in
    recovery_toofull and mon slow ops — none of it noticed by the suite).

    Sources, in order of sensitivity:
      1. per-OSD health warnings already sampled every 30 s by the
         BackgroundMonitor (near-full fires on an imbalanced OSD long
         before global numbers look bad),
      2. a deterministic global raw-usage backstop (`steady_max_raw_percent`)
         for clusters with raised near-full thresholds.

    Returns a state dict; ``stop`` is True when the soak should end now.
    ``fail`` is True when TC-B4 should fail with a capacity verdict
    (ERR-class codes, gated by `fail_on_capacity_exhaustion`).
    """
    state: Dict[str, Any] = {"stop": False, "fail": False}
    if not scale.get("capacity_guard"):
        return state
    state["raw_used_pct"] = None

    events = []
    if monitor is not None and hasattr(monitor, "capacity_events"):
        events = monitor.capacity_events()
    codes = list(events[-1].capacity_codes) if events else []
    state["codes"] = codes
    state["first_seen"] = events[0].ts if events else None

    max_raw = float(scale.get("steady_max_raw_percent") or 0)
    if max_raw > 0:
        try:
            out, _ = shell(installer, "ceph df -f json")
            df = json.loads(out).get("stats", {}) or {}
            total = float(df.get("total_bytes") or 0)
            used = float(
                df.get("total_used_raw_bytes") or df.get("total_used_bytes") or 0
            )
            if total > 0 and used >= 0:
                state["raw_used_pct"] = round(used * 100.0 / total, 2)
        except Exception as exc:
            log.info("capacity guard: ceph df unavailable ({0})".format(exc))

    err_codes = [c for c in codes if c in CAPACITY_STOP_ERR]
    warn_codes = [c for c in codes if c in CAPACITY_STOP_WARN]
    unknown_codes = [
        c for c in codes if c not in CAPACITY_STOP_ERR and c not in CAPACITY_STOP_WARN
    ]
    if unknown_codes:
        # a new code joined CAPACITY_HEALTH_CODES without a severity class
        log.warning(
            "capacity guard: unclassified capacity codes present: {0}".format(
                unknown_codes
            )
        )

    if err_codes:
        state.update(
            stop=True,
            severity="exhausted",
            reason="capacity ERR checks present: {0}".format(err_codes),
        )
        if scale.get("fail_on_capacity_exhaustion", True):
            state["fail"] = True
    elif warn_codes:
        state.update(
            stop=True,
            severity="nearfull",
            reason="capacity warnings present: {0}".format(warn_codes),
        )
    elif state["raw_used_pct"] is not None and state["raw_used_pct"] >= max_raw:
        state.update(
            stop=True,
            severity="raw_cap",
            reason="raw usage {0:.1f}% >= steady_max_raw_percent {1:.1f}%".format(
                state["raw_used_pct"], max_raw
            ),
        )
    if state["stop"]:
        log.warning(
            "capacity guard: ending soak — {0} (codes={1}, raw_used_pct={2}, "
            "first_seen={3})".format(
                state["reason"], codes, state["raw_used_pct"], state["first_seen"]
            )
        )
    return state


# ---------------------------------------------------------------------------
# config
# ---------------------------------------------------------------------------


def merge_burst_cfg(config: Dict[str, Any]) -> Dict[str, Any]:
    """Merge suite config.scale over burst-suite defaults."""
    scale = dict(config.get("scale") or {})
    defaults = {
        # topology (matches conf/<release>/scale/agent/<N>-node-agent-scale.yaml;
        # role/zone details are derived from the cluster conf itself)
        "expected_hosts": 249,
        "expected_osds": 1080,
        "zones": ["zone-1", "zone-2", "zone-3"],
        "mon_count": 3,
        "mgr_count": 3,
        "mds_count": 36,
        "mds_max_active": 18,
        "rgw_count": 45,
        "nfs_clusters": 5,
        # service names / pool names
        "fs_name": "burstfs",
        "osd_service_id": "burst-all-devices",
        "rgw_service_id": "burst",
        "rgw_realm": "burst",
        "rgw_zonegroup": "burst",
        "rgw_zone": "burst",
        "rgw_port": 8080,
        "rgw_user_id": "burst-scale",
        "rgw_transport": "s3",  # s3 | rados (fallback when boto3 unavailable)
        "ec_profile": "fastec-2-2",
        "ec_k": 2,
        "ec_m": 2,
        "rgw_data_pool": "burst-rgw-data",
        "rgw_index_pool": "burst-rgw-index",
        "rgw_non_ec_pool": "burst-rgw-non-ec",
        "nfs_service_prefix": "burst-nfs-",
        "nfs_base_port": 2049,
        "nfs_monitoring_base_port": 19000,
        "nfs_subvol_group": "burstnfs",
        # mgr failover / agent status (TC-B5)
        "mgr_failover_timeout": 300,
        "agent_status_timeout": 900,
        "retarget_timeout": 3600,
        "retarget_sample_limit": 12,  # zone-spread sample; 0 = all agents
        "agent_down_clear_timeout": 1800,
        "check_host_per_zone": 1,  # osd hosts per zone to time check-host on
        # timeouts (seconds)
        "host_timeout": 7200,
        "agent_timeout": 7200,
        "osd_timeout": 21600,
        "service_timeout": 7200,
        "mds_state_timeout": 3600,
        "orch_cmd_timeout": 14400,  # one orch apply can run host checks long
        "cmd_timeout": 1800,
        # monitors
        "health_poll_sec": 30,
        "mgr_rss_poll_sec": 30,
        "orch_status_poll_sec": 30,
        "agent_stats_poll_sec": 60,
        "fail_on_agent_down": True,
        "max_mgr_rss_growth_kb": 0,  # 0 = report only
        # mgr RSS spike -> py-spy capture on the active mgr host
        # (dump + `record --gil`); 0 threshold disables
        "mgr_rss_spike_threshold_pct": 20.0,
        "mgr_rss_spike_min_samples": 5,
        "mgr_rss_spike_cooldown_sec": 900,
        "mgr_rss_spike_max_captures": 3,
        "pyspy_record_duration": 60,
        # `ceph cephadm agent-stats` gates (deltas over the case; 0 = report only)
        "agent_stats_max_bad_metadata": 0,
        "agent_stats_max_handler_errors": 0,
        # listener pre-flight: net.core.somaxconn on the active mgr host
        # must be >= min_somaxconn (the agent endpoint's cheroot backlog is
        # 512, kernel-capped by somaxconn; the 128 default silently halves
        # it). 0 disables the check.
        "min_somaxconn": 512,
        "fail_on_low_somaxconn": True,
        # pre-burst cluster config (applied by TC-B1 before the host add).
        # mon: the cephadm host-inventory blob must fit one config-key entry
        # — at 543 hosts it exceeds the 64 KiB default, the mon rejects the
        # write with EFBIG and the excess hosts are never persisted (they
        # fall back to stray-daemon handling; run-591 lost 77 hosts).
        # 0 skips the set.
        "mon_config_key_max_entry_size": 262144,
        # mgr: log to /var/log/ceph/<fsid>/mgr-*.log instead of the
        # journald-captured stderr (rate-limited at fleet scale, slow to
        # collect). False skips the mgr logging config.
        "mgr_log_to_file": True,
        # fleet agent restart storm (TC-B6 / TC-E2b)
        "restart_storm_percent": 10.0,  # share of the running fleet
        "restart_storm_min_hosts": 5,  # floor for tiny fleets
        "restart_storm_max_hosts": 0,  # 0 = no cap
        "restart_storm_batch": 32,  # parallel systemctl restarts
        "restart_storm_converge_timeout": 1800,
        # fill + steady IO
        "fill_target_raw_percent": 20.0,  # 10% stored ~ 20% raw at EC 2+2
        "fill_timeout": 86400,
        "fill_poll_sec": 60,
        "object_size": 4194304,
        "read_ratio": 0.7,
        "read_ratio_tolerance": 0.10,
        "soak_duration": 3600,
        "soak_check_interval": 300,
        "client_max_errors": 100,
        "orch_probe_under_io": True,
        # optional already-mounted share for timing artifacts
        "timing_share": "",
    }
    defaults.update(scale)
    return defaults


# ---------------------------------------------------------------------------
# shell helpers (with explicit timeouts; the default exec timeout is 600s,
# far too small for a 2400-OSD or 413-host orchestration)
# ---------------------------------------------------------------------------


def shell_t(installer, cmd: str, timeout: float) -> Tuple[str, str]:
    """Run `cephadm shell -- <cmd>` with an explicit timeout."""
    return installer.exec_command(
        sudo=True, cmd="cephadm shell -- {0}".format(cmd), timeout=timeout
    )


def write_remote_file(node, remote_path: str, content: str) -> None:
    """Write a file on a node via a quoted heredoc (real newlines required)."""
    if not content.endswith("\n"):
        # otherwise the heredoc delimiter is glued to the last line and the
        # remote file ends up with a trailing 'CEPHCI_EOF'
        content += "\n"
    node.exec_command(
        sudo=True,
        cmd="mkdir -p {0} && cat > {1} <<'CEPHCI_EOF'\n{2}CEPHCI_EOF".format(
            os.path.dirname(remote_path), remote_path, content
        ),
    )


def push_worker_script(node) -> str:
    """Copy client_io_worker.py from the repo to the client node."""
    local = os.path.join(os.path.dirname(os.path.abspath(__file__)), WORKER_SCRIPT)
    with open(local, "r", encoding="utf-8") as fh:
        content = fh.read()
    remote = "{0}/{1}".format(WORKER_DIR, WORKER_SCRIPT)
    write_remote_file(node, remote, content)
    return remote


# ---------------------------------------------------------------------------
# topology helpers (roles + zone locations from the cluster conf)
# ---------------------------------------------------------------------------


def node_roles(node) -> List[str]:
    return list(getattr(node.role, "role_list", []) or [])


def zone_of(node) -> str:
    """Canonical zone label of a node ('' when the conf carries no location)."""
    vm = getattr(node, "vm_node", None)
    return str(getattr(vm, "location", "") or "")


def nodes_with_role(ceph_cluster, role: str) -> List:
    return [n for n in ceph_cluster.get_nodes() if role in node_roles(n)]


def clients(ceph_cluster) -> List:
    return sorted(ceph_cluster.get_nodes(role="client"), key=lambda n: n.hostname)


#: conf roles that mark a node as a ceph cluster host (everything else —
#: bare ``client``/``haproxy`` VMs — is never added to ceph orch)
CLUSTER_ROLES = {"_admin", "installer", "mon", "mgr", "osd", "mds", "nfs", "rgw"}


def cluster_nodes(ceph_cluster) -> List:
    """All nodes that belong to the ceph cluster (bootstrap host included).

    Pure client and haproxy VMs carry no cluster role, so they are excluded
    (adding them to orch, or counting them against expected_hosts, would
    hang the deploy waits).
    """
    return [n for n in ceph_cluster.get_nodes() if set(node_roles(n)) & CLUSTER_ROLES]


def host_labels_for(node) -> List[str]:
    """ceph orch host labels derived from the conf roles (+ zone label)."""
    roles = set(node_roles(node))
    labels = []
    for role in ("osd", "mds", "nfs", "rgw", "mon", "mgr"):
        if role in roles:
            labels.append(role)
    zone = zone_of(node)
    if zone:
        labels.append(zone)
    return labels


def build_burst_host_spec(nodes: List) -> str:
    """One multi-doc host spec adding every node in a single orch apply."""
    lines = []
    for node in nodes:
        lines.append("---")
        lines.append("service_type: host")
        lines.append("hostname: {0}".format(node.hostname))
        lines.append("addr: {0}".format(node.ip_address))
        labels = host_labels_for(node)
        if labels:
            lines.append("labels:")
            for label in labels:
                lines.append("  - {0}".format(label))
    return "\n".join(lines) + "\n"


def retarget_sample_hosts(
    ceph_cluster, installer, scale: Dict[str, Any], limit: Optional[int] = None
) -> List[str]:
    """
    Zone-spread sample of running agent hostnames for retarget checks.

    At 249/591 hosts checking every agent.json is slow; the default sample
    spreads retarget_sample_limit across the conf's zones (0 = all agents).
    ``limit`` overrides the config knob (TC-B6 uses it for the restart-storm
    sample size).
    """
    agents = sorted(running_agent_hostnames(installer))
    if limit is None:
        limit = int(scale.get("retarget_sample_limit") or 0)
    else:
        limit = int(limit)
    zones = scale["zones"]
    if limit <= 0 or limit >= len(agents):
        return agents
    zone_of_agent = {}
    for hostname in agents:
        node = get_node_for_host(ceph_cluster, hostname)
        zone_of_agent[hostname] = zone_of(node) if node is not None else ""
    per_zone = max(1, limit // max(1, len(zones)))
    sample: List[str] = []
    for zone in zones:
        zone_agents = [h for h in agents if zone_of_agent[h] == zone]
        sample.extend(zone_agents[:per_zone])
    for hostname in agents:  # top up (unzoned agents / short zones)
        if len(sample) >= limit:
            break
        if hostname not in sample:
            sample.append(hostname)
    return sample[:limit]


# ---------------------------------------------------------------------------
# orchestration timing
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# HRN-A4: orch-wedge detection (audit T5, 21431's shape)
# ---------------------------------------------------------------------------


def parse_ops_in_flight(text: str) -> Dict[str, Any]:
    """`ceph daemon mgr.X dump_ops_in_flight` -> the wedge view (pure).

    Handles both the JSON-formatter output and the text-table form of the
    TrackedOp dump. A mgr CLI op stuck with the ``queued for module``
    state (MgrOpRequest::_get_state_string surfaces it inside the op's
    description) means the cephadm module is wedged; ``age`` is the
    wall-clock seconds since that op was initiated - 21431's
    SSH->agent-switch wedge shows up here as an ever-growing age.
    """
    ops: List[Dict[str, Any]] = []
    stripped = (text or "").strip()
    if stripped.startswith("{"):
        try:
            data = json.loads(stripped)
            root = data.get("ops_in_flight", {}) or {}
            for op in root.get("ops", []) or data.get("ops", []) or []:
                ops.append(
                    {
                        "description": str(op.get("description", "")),
                        "age": op.get("age"),
                    }
                )
        except ValueError:
            ops = []
    if not ops and stripped:
        # text form: blocks open at 'description:' and carry an 'age:' line
        current: Optional[Dict[str, Any]] = None
        for line in stripped.splitlines():
            key, _, val = line.strip().partition(": ")
            if key == "description":
                if current:
                    ops.append(current)
                current = {"description": val, "age": None}
            elif key == "age" and current is not None:
                try:
                    current["age"] = float(val)
                except ValueError:
                    pass
        if current:
            ops.append(current)
    queued = [o for o in ops if "queued for module" in o["description"]]
    ages = [float(o["age"]) for o in queued if o["age"] is not None]
    return {
        "num_ops": len(ops),
        "queued_for_module_ops": len(queued),
        "max_queued_for_module_age_sec": max(ages) if ages else None,
        "absent": not stripped,
    }


class OrchWedgeProbe:
    """A4.2: alerts when the active mgr has an op stuck queued for module.

    Best effort by design: the probe reads the mgr's dump_ops_in_flight
    on the active mgr's host (via cephadm enter); when that surface is
    unavailable on a deployment the poll-duration stall alert in
    OrchestrationTimer remains the primary wedge signal. A wedged probe
    never raises - it records an absent sample.
    """

    def __init__(
        self,
        installer,
        ceph_cluster,
        threshold_sec: float = 900.0,
        interval: float = 300.0,
    ):
        self.installer = installer
        self.ceph_cluster = ceph_cluster
        self.threshold_sec = float(threshold_sec)
        self.interval = float(interval)
        self.samples: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []
        self._last_run = 0.0

    def due(self, now: Optional[float] = None) -> bool:
        return (now or time.time()) - self._last_run >= self.interval

    def _active_mgr(self) -> Tuple[str, str, str]:
        """(active_name, daemon_id, hostname) via the ceph CLI."""
        try:
            out, _ = shell_t(self.installer, "ceph mgr dump -f json", 300)
            active = json.loads(out or "{}").get("active_name", "")
        except Exception:
            return "", "", ""
        try:
            out, _ = shell_t(
                self.installer, "ceph orch ps --daemon-type mgr -f json", 300
            )
            mgrs = json.loads(out or "[]")
        except Exception:
            return active, "", ""
        for m in mgrs:
            if m.get("daemon_id") == active or m.get("is_active"):
                return active, str(m.get("daemon_id", "")), str(m.get("hostname", ""))
        if active:
            for m in mgrs:
                if (
                    active.startswith(m.get("hostname", ""))
                    or m.get("hostname", "") in active
                ):
                    return (
                        active,
                        str(m.get("daemon_id", "")),
                        str(m.get("hostname", "")),
                    )
        return active, "", ""

    def probe(self) -> Dict[str, Any]:
        self._last_run = time.time()
        sample: Dict[str, Any] = {
            "t": time.time(),
            "ts": utc_now(),
            "active_mgr": "",
            "num_ops": None,
            "queued_for_module_ops": None,
            "wedge_age_sec": None,
            "absent": True,
        }
        active, daemon_id, hostname = self._active_mgr()
        sample["active_mgr"] = active
        node = (
            get_node_for_host(self.ceph_cluster, hostname)
            if (daemon_id and hostname)
            else None
        )
        if node is not None:
            try:
                out, _ = node.exec_command(
                    sudo=True,
                    cmd=(
                        "cephadm enter --name mgr.{0} -- ceph daemon mgr.{0} "
                        "dump_ops_in_flight 2>/dev/null"
                    ).format(daemon_id),
                    timeout=120,
                    check_ec=False,
                )
                sample.update(parse_ops_in_flight(out or ""))
                sample["wedge_age_sec"] = sample.get("max_queued_for_module_age_sec")
            except Exception as exc:
                log.info("orch wedge probe unavailable: {0}".format(exc))
        self.samples.append(sample)
        age = sample.get("wedge_age_sec")
        if age is not None and age > self.threshold_sec:
            event = {
                "ts": utc_now(),
                "active_mgr": active,
                "queued_age_sec": round(age, 1),
                "queued_ops": sample.get("queued_for_module_ops"),
            }
            self.events.append(event)
            log.warning(
                "ORCH WEDGE: oldest op queued for module on {0} is {1:.0f}s old "
                "(> {2:.0f}s) - 21431's shape".format(active, age, self.threshold_sec)
            )
        return sample

    def summary(self) -> Dict[str, Any]:
        max_age = None
        for s in self.samples:
            if s.get("wedge_age_sec") is not None:
                max_age = (
                    s["wedge_age_sec"]
                    if max_age is None
                    else max(max_age, s["wedge_age_sec"])
                )
        return {
            "probes": len(self.samples),
            "events": list(self.events),
            "max_queued_for_module_age_sec": max_age,
        }


class OrchestrationTimer:
    """
    Records the wall time of every orchestration operation.

    Every `ceph orch ...` command the suite issues goes through timed_orch()
    and is stored as a TimingRecord. A poller thread additionally samples
    `ceph orch status` so orchestrator availability/pause gaps between the
    explicit ops are visible in the artifacts.
    """

    def __init__(
        self,
        installer,
        interval: float = 30.0,
        cmd_timeout: float = 14400,
        poll_stall_warn_sec: float = 120.0,
        wedge_probe: Optional[OrchWedgeProbe] = None,
    ):
        self.installer = installer
        self.interval = interval
        self.cmd_timeout = cmd_timeout
        self.poll_timer = PollTimer("orch", poll_stall_warn_sec)
        self.wedge_probe = wedge_probe
        self.ops: List[TimingRecord] = []
        self.status_samples: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._poll_loop, name="burst-orch-timer", daemon=True
        )
        self._thread.start()
        log.info(
            "OrchestrationTimer started (status poll every {0}s)".format(self.interval)
        )

    def stop(self, timeout: float = 30.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        log.info(
            "OrchestrationTimer stopped: {0} timed ops, {1} status samples".format(
                len(self.ops), len(self.status_samples)
            )
        )

    def timed_orch(
        self, cmd: str, name: Optional[str] = None, timeout: Optional[float] = None
    ) -> Tuple[str, str]:
        """Run one cephadm-shell command and record its duration."""
        return self._timed(
            cmd, name, lambda c, t: shell_t(self.installer, c, t), timeout
        )

    def timed_exec(
        self, cmd: str, name: Optional[str] = None, timeout: Optional[float] = None
    ) -> Tuple[str, str]:
        """
        Run one complete shell command and record its duration.

        Unlike timed_orch, no `cephadm shell -- ` prefix is added: use this
        for commands that carry their own cephadm invocation, e.g.
        `cephadm shell --mount <path>:<path> -- ceph orch apply -i <path>`
        (the mount option must precede the first `--`, so it cannot go
        through the prefixing timed_orch).
        """
        return self._timed(
            cmd,
            name,
            lambda c, t: self.installer.exec_command(sudo=True, cmd=c, timeout=t),
            timeout,
        )

    def _timed(
        self,
        cmd: str,
        name: Optional[str],
        runner: Callable[[str, float], Tuple[str, str]],
        timeout: Optional[float],
    ) -> Tuple[str, str]:
        label = name or cmd[:80]
        rec = TimingRecord(name=label, started_at=utc_now())
        t0 = time.time()
        out, err = runner(cmd, timeout or self.cmd_timeout)
        rec.finish(t0, command=cmd)
        with self._lock:
            self.ops.append(rec)
        return out, err

    def ops_summary(self) -> Dict[str, Any]:
        with self._lock:
            ops = list(self.ops)
        durations = [op.seconds for op in ops]
        if not durations:
            return {"ops": 0}
        slowest = sorted(ops, key=lambda op: op.seconds, reverse=True)[:10]
        return {
            "ops": len(ops),
            "total_sec": round(sum(durations), 2),
            "avg_sec": round(sum(durations) / len(durations), 2),
            "max_sec": round(max(durations), 2),
            "slowest": [
                {
                    "name": op.name,
                    "seconds": op.seconds,
                    "command": op.meta.get("command", ""),
                }
                for op in slowest
            ],
        }

    def _poll_once(self) -> None:
        """One orch-status poll, timed (A4.1); the wedge probe rides along
        at its own cadence (A4.2). The poll keeps its 120 s timeout so a
        wedged orchestrator cannot wedge the poller too."""
        out, _ = self.poll_timer.timed(
            "ceph orch status", shell_t, self.installer, "ceph orch status -f json", 120
        )
        status = json.loads(out) if out.strip() else {}
        status["ts"] = utc_now()
        with self._lock:
            self.status_samples.append(status)
        if self.wedge_probe is not None and self.wedge_probe.due():
            self.wedge_probe.probe()

    def poll_summary(self) -> Dict[str, Any]:
        """A4.1: poll-duration p50/p99/max + stall events."""
        return self.poll_timer.summary()

    def _poll_loop(self) -> None:
        while not self._stop.is_set():
            try:
                self._poll_once()
            except Exception as exc:
                log.warning("orch status poll failed: {0}".format(exc))
            self._stop.wait(self.interval)


# ---------------------------------------------------------------------------
# `ceph cephadm agent-stats` sampling (agent-mode diagnostics, PR366 #72189)
# ---------------------------------------------------------------------------


def _agent_stats_scope_skipped(stats: Dict[str, Any], scope: str) -> int:
    """Sum of `skipped` counters across store categories of one scope."""
    total = 0
    for category in (stats.get("persistence", {}).get(scope) or {}).values():
        try:
            total += int(category.get("skipped", 0))
        except (AttributeError, TypeError, ValueError):
            continue
    return total


def summarize_agent_stats(
    first: Dict[str, Any], last: Dict[str, Any]
) -> Dict[str, Any]:
    """
    First/last delta summary of two `ceph cephadm agent-stats -f json` snaps.

    Pure function (unit-tested): reports processed / unique hosts / stale
    drops / bad metadata / handler errors, pacing in force, request latency,
    http-pool queueing, ack + config-push fan-out and persistence skip counts.
    """
    if not first or not last:
        return {"available": False}
    reports = last.get("reports") or {}
    first_reports = first.get("reports") or {}
    latency = last.get("request_latency") or {}
    pool = last.get("http_pool") or {}
    fanout = last.get("ack_fanout") or {}

    def delta(key):
        return int(reports.get(key, 0) or 0) - int(first_reports.get(key, 0) or 0)

    return {
        "available": True,
        "mgr": last.get("mgr"),
        "since": last.get("since"),
        "pacing": last.get("pacing"),
        "reports_total": reports.get("total"),
        "reports_delta": delta("total"),
        "unique_hosts": reports.get("unique_hosts"),
        "bad_metadata": reports.get("bad_metadata"),
        "bad_metadata_delta": delta("bad_metadata"),
        "handler_errors": reports.get("handler_errors"),
        "handler_errors_delta": delta("handler_errors"),
        "stale_dropped": reports.get("stale_dropped"),
        "stale_dropped_delta": delta("stale_dropped"),
        "stale_drop_max_age_s": reports.get("stale_drop_max_age_s"),
        "clock_skew_samples": reports.get("clock_skew_samples"),
        "request_latency_count": latency.get("count"),
        "request_latency_avg_ms": latency.get("avg_ms"),
        "request_latency_p99_bucket_upper_ms": latency.get("p99_bucket_upper_ms"),
        "http_pool_queue_current": pool.get("queue_current"),
        "http_pool_queue_max_observed": pool.get("queue_max_observed"),
        "http_pool_idle_min": pool.get("idle_min"),
        "ack_fanout_events": fanout.get("events"),
        "ack_fanout_max_hosts": fanout.get("max_hosts"),
        "config_push_events": fanout.get("config_push_events"),
        "config_push_hosts_total": fanout.get("config_push_hosts_total"),
        "persistence_skipped_agent_request": _agent_stats_scope_skipped(
            last, "agent_request"
        ),
        "persistence_skipped_background": _agent_stats_scope_skipped(
            last, "background"
        ),
    }


class AgentStatsSampler:
    """
    Thread sampling `ceph cephadm agent-stats -f json`.

    The counters are cumulative since mgr start (or the last
    `agent-stats reset`). run_burst_case calls reset() at each case start
    so the summary's first->last deltas re-measure the case from a clean
    baseline instead of the whole mgr uptime. Tolerates builds without the
    CLI (available=False) instead of failing.
    """

    def __init__(
        self,
        installer,
        interval: float = 60.0,
        cmd_timeout: float = 300.0,
        poll_stall_warn_sec: float = 120.0,
    ):
        self.installer = installer
        self.interval = interval
        self.cmd_timeout = cmd_timeout
        self.poll_timer = PollTimer("agent_stats", poll_stall_warn_sec)
        self.samples: List[Dict[str, Any]] = []
        self.poll_failures = 0
        self._reset_supported = True
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._poll_loop, name="burst-agent-stats", daemon=True
        )
        self._thread.start()
        log.info("AgentStatsSampler started (poll every {0}s)".format(self.interval))

    def reset(self) -> bool:
        """Re-measure: zero the mgr-side window and drop cached samples.

        `ceph cephadm agent-stats reset` restarts the counter window on the
        mgr, so the next summary measures this case alone rather than
        cumulative-since-mgr-start numbers. Best effort: builds without the
        subcommand keep the cumulative window (warned once per sampler).
        """
        if not self._reset_supported:
            return False
        try:
            shell_t(self.installer, "ceph cephadm agent-stats reset", self.cmd_timeout)
        except Exception as exc:
            self._reset_supported = False
            log.warning(
                "ceph cephadm agent-stats reset unavailable ({0}); keeping "
                "the cumulative counter window".format(exc)
            )
            return False
        with self._lock:
            self.samples = []
        log.info("agent-stats counter window reset for a fresh measurement")
        return True

    def stop(self, timeout: float = 30.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        log.info(
            "AgentStatsSampler stopped: {0} samples, {1} failed polls".format(
                len(self.samples), self.poll_failures
            )
        )

    def snapshot_once(self) -> Dict[str, Any]:
        """One-shot poll (used by TCs at key moments); also cached here.
        Timed (A4.1): the agent-stats CLI goes through the active mgr, so
        a slow poll is the same 83696-83704 stall class as a slow health
        poll."""
        out, _ = self.poll_timer.timed(
            "ceph cephadm agent-stats",
            shell_t,
            self.installer,
            "ceph cephadm agent-stats -f json",
            self.cmd_timeout,
        )
        stats = json.loads(out) if out.strip() else {}
        with self._lock:
            self.samples.append(stats)
        return stats

    def poll_summary(self) -> Dict[str, Any]:
        """A4.1: poll-duration p50/p99/max + stall events."""
        return self.poll_timer.summary()

    def first(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self.samples[0]) if self.samples else {}

    def last(self) -> Dict[str, Any]:
        with self._lock:
            return dict(self.samples[-1]) if self.samples else {}

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            have_samples = bool(self.samples)
        if not have_samples:
            return {"available": False, "poll_failures": self.poll_failures}
        summary = summarize_agent_stats(self.first(), self.last())
        summary["samples"] = len(self.samples)
        summary["poll_failures"] = self.poll_failures
        return summary

    def _poll_loop(self) -> None:
        warned = False
        while not self._stop.is_set():
            try:
                self.snapshot_once()
                warned = False
            except Exception as exc:
                self.poll_failures += 1
                if not warned:
                    log.warning(
                        "ceph cephadm agent-stats unavailable ({0}); "
                        "continuing without agent-stats".format(exc)
                    )
                    warned = True
            self._stop.wait(self.interval)


# ---------------------------------------------------------------------------
# agent version gate (B8 — the Run-5 `<unknown>` orch ps regression)
# ---------------------------------------------------------------------------

#: orch ps daemon "version" values that mean "not a real version"
UNKNOWN_VERSION_TOKENS = ("", "<unknown>", "unknown", "none", "null", "-")


def agent_version_known(version: Any) -> bool:
    """True when an orch ps daemon version string is a real version."""
    v = str(version or "").strip().lower()
    return bool(v) and v not in UNKNOWN_VERSION_TOKENS and any(c.isdigit() for c in v)


def agent_version_report(installer, orch: OrchestrationTimer) -> Dict[str, Any]:
    """Running-agent version census from one `ceph orch ps --daemon-type agent`."""
    out, _ = orch.timed_orch(
        "ceph orch ps --daemon-type agent -f json",
        name="orch_ps_agent_version",
        timeout=600,
    )
    daemons = json.loads(out) if out.strip() else []
    running = [d for d in daemons if d.get("status_desc") == "running"]
    unknown = [
        {"hostname": d.get("hostname"), "version": d.get("version")}
        for d in running
        if not agent_version_known(d.get("version"))
    ]
    return {"running": len(running), "unknown_versions": unknown}


def assert_agent_versions_known(
    installer,
    orch: OrchestrationTimer,
    *,
    attempts: int = 3,
    interval: float = 30.0,
    label: str = "",
) -> Dict[str, Any]:
    """
    Gate B8 (PR366 §2.2, open Run-5 regression): every running agent must
    show a real version in `ceph orch ps --daemon-type agent` — not
    `<unknown>`/empty (the daemon-store batch-deploy path is the suspect).

    Retries: the version populates from the deployer shortly after the
    daemon comes up, so a fresh deploy may briefly report `<unknown>`.
    """
    prefix = "[{0}] ".format(label) if label else ""
    last: Dict[str, Any] = {"running": 0, "unknown_versions": []}
    for attempt in range(1, attempts + 1):
        last = agent_version_report(installer, orch)
        if not last["unknown_versions"]:
            log.info(
                "{0}agent version gate: all {1} running agent(s) report a "
                "real version".format(prefix, last["running"])
            )
            return last
        log.warning(
            "{0}agent version gate: {1} running agent(s) show an unknown/"
            "empty version (attempt {2}/{3}): {4}".format(
                prefix,
                len(last["unknown_versions"]),
                attempt,
                attempts,
                last["unknown_versions"][:10],
            )
        )
        if attempt < attempts:
            time.sleep(interval)
    raise AssertionError(
        "{0}ceph orch ps --daemon-type agent still shows {1} running agent(s) "
        "with version `<unknown>`/empty after {2} attempt(s) — the open Run-5 "
        "regression (agent version unknown in orch ps). Offenders: {3}".format(
            prefix,
            len(last["unknown_versions"]),
            attempts,
            last["unknown_versions"][:20],
        )
    )


# ---------------------------------------------------------------------------
# listener pre-flight: net.core.somaxconn on the active mgr host
# ---------------------------------------------------------------------------


def restart_storm_sample_size(scale: Dict[str, Any], fleet: int) -> int:
    """
    Restart-storm host count from the percent/min/max knobs (pure).

    ``restart_storm_percent`` of the fleet (0 disables the percent basis),
    floored at ``restart_storm_min_hosts``, capped at
    ``restart_storm_max_hosts`` (0 = no cap) and at the fleet itself.
    """
    if fleet <= 0:
        return 0
    pct = float(scale.get("restart_storm_percent") or 0)
    count = int(fleet * pct / 100.0) if pct > 0 else 0
    count = max(count, int(scale.get("restart_storm_min_hosts") or 0))
    cap = int(scale.get("restart_storm_max_hosts") or 0)
    if cap > 0:
        count = min(count, cap)
    return min(count, fleet)


def check_somaxconn_preflight(
    ceph_cluster, installer, scale: Dict[str, Any]
) -> Dict[str, Any]:
    """
    Assert the active mgr host's net.core.somaxconn backs the agent listener.

    The agent endpoint's cheroot request_queue_size is 512, but the kernel
    caps the listen backlog at net.core.somaxconn — a stock 128 silently
    shrinks it to 128, and at fleet scale the synchronized bursts (ack
    fan-out, post-upgrade restarts) overflow the accept queue (PR366 §6.3).
    Gate or warn per ``fail_on_low_somaxconn``; ``min_somaxconn: 0``
    disables.
    """
    minimum = int(scale.get("min_somaxconn") or 0)
    if minimum <= 0:
        return {"checked": False, "reason": "min_somaxconn=0"}
    hostname = get_active_mgr_hostname(installer)
    if not hostname:
        raise AssertionError(
            "somaxconn pre-flight: could not resolve the active mgr host"
        )
    node = get_node_for_host(ceph_cluster, hostname)
    if node is None:
        raise AssertionError(
            "somaxconn pre-flight: no conf node matches active mgr host "
            "{0}".format(hostname)
        )
    out, _ = node.exec_command(
        sudo=True, cmd="sysctl -n net.core.somaxconn", check_ec=False
    )
    try:
        value = int((out or "").strip().splitlines()[0])
    except (IndexError, ValueError):
        raise AssertionError(
            "somaxconn pre-flight: could not read net.core.somaxconn on "
            "active mgr host {0} (output={1!r})".format(hostname, out)
        )
    info: Dict[str, Any] = {
        "checked": True,
        "active_mgr_host": hostname,
        "somaxconn": value,
        "min_somaxconn": minimum,
    }
    if value < minimum:
        msg = (
            "net.core.somaxconn={0} on active mgr host {1} is below the agent "
            "listener backlog: cheroot's request_queue_size=512 is "
            "kernel-capped to {0}, so synchronized fleet bursts (ack fan-out, "
            "post-upgrade restarts) overflow the accept queue at scale. Fix "
            "with `sysctl -w net.core.somaxconn=512` (persisted via "
            "/etc/sysctl.d/) on the mgr hosts.".format(value, hostname)
        )
        if scale.get("fail_on_low_somaxconn", True):
            raise AssertionError(msg)
        log.warning(msg)
    else:
        log.info(
            "somaxconn pre-flight: active mgr host {0} has somaxconn={1} "
            "(>= {2})".format(hostname, value, minimum)
        )
    return info


# ---------------------------------------------------------------------------
# pre-burst cluster config (EFBIG + mgr logging) — before the host add
# ---------------------------------------------------------------------------


def apply_pre_burst_config(installer, scale: Dict[str, Any]) -> Dict[str, Any]:
    """
    Cluster config that must be in place BEFORE the host-add burst (TC-B1).

    - ``mon_config_key_max_entry_size`` (256 KiB): cephadm persists the host
      inventory as a single config-key blob; at fleet scale (543 hosts) it
      exceeds the mon's 64 KiB default, the mon rejects the write with
      EFBIG and the excess hosts are never persisted — a later mgr restart
      then flags every daemon on them as stray (run-591: 77 hosts). The set
      goes to the central config store, so the bootstrap mon picks it up
      live and the per-zone mons deployed later inherit it.
    - mgr file logging: containerized mgrs log to stderr by default, which
      journald captures and rate-limits — at fleet scale lines are lost and
      `journalctl` collection is slow. ``log_to_file true`` +
      ``log_to_stderr/log_to_journald false`` moves the mgr log to
      /var/log/ceph/<fsid>/mgr-*.log on the mgr hosts (also inherited by
      the per-zone mgrs via the config store).

    Each knob is best-effort: a baseline build without the option logs the
    miss and keeps going (the upgrade-path suite deploys its small initial
    footprint on 9.2, where the blob stays under 64 KiB). Scale knobs:
    ``mon_config_key_max_entry_size: 0`` / ``mgr_log_to_file: false`` skip.
    Returns a small dict for the case results/report.
    """
    applied: Dict[str, Any] = {}
    timeout = float(scale.get("cmd_timeout") or 1800)

    entry_size = int(scale.get("mon_config_key_max_entry_size") or 0)
    if entry_size > 0:
        cmd = "ceph config set mon mon_config_key_max_entry_size {0}".format(entry_size)
        try:
            shell_t(installer, cmd, timeout)
            log.info("pre-burst config applied: {0}".format(cmd))
            applied["mon_config_key_max_entry_size"] = entry_size
        except Exception as exc:
            log.warning(
                "pre-burst config FAILED: {0} ({1}) — the host-inventory "
                "blob will exceed the mon's 64 KiB config-key entry limit "
                "at fleet scale, the mon will reject it with EFBIG and the "
                "excess hosts will not persist (stray-daemon fallback)".format(cmd, exc)
            )
            applied["mon_config_key_max_entry_size"] = "failed: {0}".format(exc)
    else:
        applied["mon_config_key_max_entry_size"] = "skipped (0)"

    if scale.get("mgr_log_to_file", True):
        mgr_log_opts = {
            "log_to_file": "true",
            "log_to_stderr": "false",
            "log_to_journald": "false",
        }
        for opt, value in mgr_log_opts.items():
            cmd = "ceph config set mgr {0} {1}".format(opt, value)
            try:
                shell_t(installer, cmd, timeout)
                applied[opt] = value
            except Exception as exc:
                log.warning(
                    "pre-burst config FAILED: {0} ({1}) — the mgr keeps "
                    "logging to the journald-captured stderr".format(cmd, exc)
                )
                applied[opt] = "failed: {0}".format(exc)
        log.info(
            "pre-burst config: mgr logs to /var/log/ceph/<fsid>/mgr-*.log "
            "(stderr/journald logging off)"
        )
    else:
        applied["mgr_log_to_file"] = "skipped (false)"

    return applied


# ---------------------------------------------------------------------------
# cluster state helpers
# ---------------------------------------------------------------------------


def service_running_count(
    installer, service_name: str, orch: OrchestrationTimer
) -> int:
    out, _ = orch.timed_orch(
        "ceph orch ls -f json", name="orch_ls_{0}".format(service_name)
    )
    for svc in json.loads(out) if out.strip() else []:
        if svc.get("service_name") == service_name:
            return int((svc.get("status") or {}).get("running", 0))
    return 0


def wait_for_service(
    installer,
    orch: OrchestrationTimer,
    service_name: str,
    expected: int,
    timeout: float,
    interval: float = 30.0,
) -> TimingRecord:
    rec = TimingRecord(
        name="service_running_{0}".format(service_name), started_at=utc_now()
    )
    t0 = time.time()
    last = -1
    while time.time() - t0 < timeout:
        last = service_running_count(installer, service_name, orch)
        log.info("service {0}: {1}/{2} running".format(service_name, last, expected))
        if last >= expected:
            return rec.finish(t0, service=service_name, running=last, expected=expected)
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for {0} daemons of {1} (last={2})".format(
            expected, service_name, last
        )
    )


def running_daemons(
    installer, daemon_type: str, orch: OrchestrationTimer
) -> List[Dict[str, Any]]:
    out, _ = orch.timed_orch(
        "ceph orch ps --daemon-type {0} -f json".format(daemon_type),
        name="orch_ps_{0}".format(daemon_type),
        timeout=600,
    )
    daemons = json.loads(out) if out.strip() else []
    return [d for d in daemons if d.get("status_desc") == "running"]


def mon_quorum_names(installer, orch: OrchestrationTimer) -> List[str]:
    out, _ = orch.timed_orch(
        "ceph quorum_status -f json", name="quorum_status", timeout=600
    )
    # "quorum" is a list of rank integers; monitor names live in "quorum_names".
    return list(json.loads(out).get("quorum_names", []))


def mds_states(installer, fs_name: str, orch: OrchestrationTimer) -> List[str]:
    out, _ = orch.timed_orch("ceph fs dump -f json", name="fs_dump", timeout=600)
    for fs in json.loads(out).get("filesystems", []):
        mdsmap = fs.get("mdsmap", {})
        if mdsmap.get("fs_name") == fs_name:
            return [info.get("state", "") for info in mdsmap.get("info", {}).values()]
    return []


def wait_for_mds_split(
    installer,
    orch: OrchestrationTimer,
    fs_name: str,
    active: int,
    standby_replay: int,
    timeout: float,
    interval: float = 30.0,
) -> TimingRecord:
    """Wait until the fs has exactly `active` up:active and `standby_replay`
    up:standby-replay ranks (half active / half standby-replay requirement)."""
    rec = TimingRecord(name="mds_active_standby_replay", started_at=utc_now())
    t0 = time.time()
    last = ([], [])
    while time.time() - t0 < timeout:
        states = mds_states(installer, fs_name, orch)
        n_active = states.count("up:active")
        n_sr = states.count("up:standby-replay")
        last = (n_active, n_sr)
        log.info(
            "mds {0}: active={1}/{2} standby-replay={3}/{4}".format(
                fs_name, n_active, active, n_sr, standby_replay
            )
        )
        if n_active == active and n_sr == standby_replay:
            return rec.finish(
                t0, active=n_active, standby_replay=n_sr, total=len(states)
            )
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for mds split {0}+{1} on {2} (last active={3} sr={4})".format(
            active, standby_replay, fs_name, last[0], last[1]
        )
    )


def raw_used_stats(installer, orch: OrchestrationTimer) -> Dict[str, float]:
    """Total/raw bytes + percent raw used from `ceph df`."""
    out, _ = orch.timed_orch("ceph df -f json", name="ceph_df", timeout=600)
    stats = json.loads(out).get("stats", {}) or {}
    total = stats.get("total_bytes") or stats.get("total_space") or 0
    used = stats.get("total_used_bytes") or stats.get("total_used") or 0
    pct = (used * 100.0 / total) if total else 0.0
    return {"total_bytes": total, "used_bytes": used, "raw_used_percent": pct}


def pool_size(installer, orch: OrchestrationTimer, pool: str) -> int:
    out, _ = orch.timed_orch(
        "ceph osd pool get {0} size -f json".format(pool),
        name="pool_get_size_{0}".format(pool),
        timeout=600,
    )
    return int(json.loads(out).get("size", 3))


# ---------------------------------------------------------------------------
# client worker control
# ---------------------------------------------------------------------------


def worker_paths(node) -> Dict[str, str]:
    base = WORKER_DIR
    return {
        "script": "{0}/{1}".format(base, WORKER_SCRIPT),
        "config": "{0}/worker.json".format(base),
        "mode": "{0}/mode.json".format(base),
        "stats": "{0}/stats.json".format(base),
        "log": "{0}/worker.log".format(base),
        "pid": "{0}/worker.pid".format(base),
    }


# ---------------------------------------------------------------------------
# detached multi-day soak (HRN-A2): collector on the installer
# ---------------------------------------------------------------------------

SOAK_DIR = "/root/agent_scale_soak"
SOAK_SCRIPT = "soak_collector.py"


def soak_paths() -> Dict[str, str]:
    return {
        "script": "{0}/{1}".format(SOAK_DIR, SOAK_SCRIPT),
        "config": "{0}/soak_config.json".format(SOAK_DIR),
        "control": "{0}/control".format(SOAK_DIR),
        "status": "{0}/status.json".format(SOAK_DIR),
        "samples": "{0}/samples.jsonl".format(SOAK_DIR),
        "agent_stats": "{0}/agent_stats.jsonl".format(SOAK_DIR),
        "state": "{0}/soak_state.json".format(SOAK_DIR),
        "log": "{0}/soak_collector.log".format(SOAK_DIR),
        "pid": "{0}/soak_collector.pid".format(SOAK_DIR),
    }


def push_soak_collector(installer) -> None:
    """Copy soak_collector.py from the repo to the installer."""
    local = os.path.join(os.path.dirname(os.path.abspath(__file__)), SOAK_SCRIPT)
    with open(local, "r", encoding="utf-8") as fh:
        content = fh.read()
    installer.exec_command(sudo=True, cmd="mkdir -p {0}".format(SOAK_DIR))
    write_remote_file(installer, soak_paths()["script"], content)


def active_mgr_hostname(installer) -> str:
    """Hostname of the active mgr (suite-side twin of the collector's
    resolver, for the ssh canary and logging)."""
    out, _ = shell_t(installer, "ceph mgr dump -f json", 300)
    try:
        active = json.loads(out or "{}").get("active_name", "")
    except ValueError:
        return ""
    out, _ = shell_t(installer, "ceph orch ps --daemon-type mgr -f json", 300)
    try:
        mgrs = json.loads(out or "[]")
    except ValueError:
        return ""
    for m in mgrs:
        if m.get("daemon_id") == active or m.get("is_active"):
            return m.get("hostname", "")
    if active:
        for m in mgrs:
            if (
                active.startswith(m.get("hostname", ""))
                or m.get("hostname", "") in active
            ):
                return m.get("hostname", "")
    return ""


def discover_mgr_ssh(installer, scale: Dict[str, Any]) -> Optional[str]:
    """Find an ssh invocation that reaches cluster hosts from the installer.

    Returns a command template with a {host} placeholder, or None. An
    explicit ``soak_ssh_cmd`` in the suite config wins; otherwise the
    cephadm-managed identity (/var/lib/ceph/cephadm/cephadm.ssh_key) is
    tried with the common cephadm users, then plain root ssh. A canary
    echo through the candidate verifies it before the collector relies
    on it for days.
    """
    host = active_mgr_hostname(installer)
    if not host:
        log.warning("soak ssh discovery: cannot resolve the active mgr host")
        return None
    explicit = str(scale.get("soak_ssh_cmd") or "").strip()
    candidates = [explicit] if explicit else []
    for user in ("root", "cephadm"):
        candidates.append(
            "ssh -i /var/lib/ceph/cephadm/cephadm.ssh_key -o StrictHostKeyChecking=no "
            "-o BatchMode=yes -o ConnectTimeout=15 {0}@{{host}}".format(user)
        )
    candidates.append(
        "ssh -o StrictHostKeyChecking=no -o BatchMode=yes -o ConnectTimeout=15 root@{host}"
    )
    for tpl in candidates:
        if not tpl:
            continue
        try:
            out, _ = installer.exec_command(
                sudo=True,
                cmd="{0} 'echo soak-canary-ok'".format(tpl.format(host=host)),
                timeout=60,
                check_ec=False,
            )
        except Exception as exc:
            log.info("soak ssh canary failed ({0}): {1}".format(tpl, exc))
            continue
        if "soak-canary-ok" in (out or ""):
            log.info("soak ssh canary OK: {0}".format(tpl))
            return tpl
        log.info("soak ssh canary rejected: {0}".format(tpl))
    return None


def start_soak_collector(
    installer, scale: Dict[str, Any], ssh_cmd: str
) -> Dict[str, Any]:
    """Deploy + nohup the collector on the installer; wait for the first
    heartbeat (status.json rewritten every sample cycle). Returns it."""
    paths = soak_paths()
    push_soak_collector(installer)
    cfg = {
        "mode": str(scale.get("soak_mode", "remote-ps")),
        "pgrep": str(scale.get("soak_pgrep", "ceph-mgr")),
        "ssh_cmd": ssh_cmd or "",
        "ceph": "cephadm shell -- ceph",
        "out_dir": SOAK_DIR,
        "sample_interval": float(scale.get("soak_sample_interval", 30)),
        "agent_stats": bool(scale.get("soak_agent_stats", True)),
        "agent_stats_interval": float(scale.get("soak_agent_stats_interval", 60)),
        "fsync_every": 10,
    }
    if cfg["mode"] == "remote-ps" and not cfg["ssh_cmd"]:
        raise AssertionError(
            "remote-ps needs a working ssh template: set soak_ssh_cmd in the "
            "suite yaml, or fix the canary discovery (see discover_mgr_ssh)"
        )
    write_remote_file(installer, paths["config"], json.dumps(cfg, indent=2))
    installer.exec_command(sudo=True, cmd="printf 'run' > {0}".format(paths["control"]))
    installer.exec_command(
        sudo=True,
        # < /dev/null: same nohup stdin rule as the IO workers (run 249)
        cmd=(
            "cd {0} && nohup python3 {1} --config {2} < /dev/null > {3} 2>&1 & "
            "echo $! > {4}"
        ).format(
            SOAK_DIR, paths["script"], paths["config"], paths["log"], paths["pid"]
        ),
        timeout=120,
    )
    deadline = time.time() + max(90.0, 3 * cfg["sample_interval"] + 60.0)
    while time.time() < deadline:
        status = read_soak_status(installer)
        if status:
            log.info("soak collector heartbeat: {0}".format(status))
            return status
        time.sleep(10)
    out, _ = installer.exec_command(
        sudo=True, cmd="tail -n 30 {0}".format(paths["log"]), check_ec=False
    )
    raise AssertionError(
        "soak collector did not report a heartbeat; log tail:\n{0}".format(out or "")
    )


def soak_collector_alive(installer) -> bool:
    paths = soak_paths()
    out, _ = installer.exec_command(
        sudo=True,
        cmd='pid=$(cat {0} 2>/dev/null); [ -n "$pid" ] && kill -0 $pid && echo alive'.format(
            paths["pid"]
        ),
        check_ec=False,
    )
    return "alive" in (out or "")


def read_soak_status(installer) -> Dict[str, Any]:
    out, _ = installer.exec_command(
        sudo=True, cmd="cat {0}".format(soak_paths()["status"]), check_ec=False
    )
    try:
        return json.loads(out) if out and out.strip() else {}
    except ValueError:
        return {}


def fetch_soak_text(installer, which: str) -> str:
    out, _ = installer.exec_command(
        sudo=True, cmd="cat {0}".format(soak_paths()[which]), check_ec=False
    )
    return out or ""


def write_soak_state(installer, state: Dict[str, Any]) -> None:
    write_remote_file(installer, soak_paths()["state"], json.dumps(state, indent=2))


def read_soak_state(installer) -> Dict[str, Any]:
    out, _ = installer.exec_command(
        sudo=True, cmd="cat {0}".format(soak_paths()["state"]), check_ec=False
    )
    try:
        return json.loads(out) if out and out.strip() else {}
    except ValueError:
        return {}


def stop_soak_collector(installer, timeout: float = 120.0) -> None:
    """Clean stop via the control file; kill fallback after the timeout."""
    paths = soak_paths()
    installer.exec_command(
        sudo=True, cmd="printf 'stop' > {0}".format(paths["control"])
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not soak_collector_alive(installer):
            log.info("soak collector stopped cleanly")
            return
        time.sleep(5)
    installer.exec_command(
        sudo=True,
        cmd='pid=$(cat {0}); [ -n "$pid" ] && kill -9 $pid || true'.format(
            paths["pid"]
        ),
        check_ec=False,
    )
    log.warning("soak collector did not stop within {0:.0f}s; killed".format(timeout))


def case_metadata(installer, scale: Dict[str, Any]) -> Dict[str, Any]:
    """A6.3: stamp build/conf/environment/engine identity into every case.

    Best effort by design - a metadata field that cannot be read is
    absent, never fatal; the point is that every timing artifact can be
    traced to the exact build and topology that produced it.
    """
    meta: Dict[str, Any] = {
        "ts": utc_now(),
        "suite_scale": {
            k: scale.get(k)
            for k in (
                "expected_hosts",
                "expected_osds",
                "mds_count",
                "rgw_count",
                "nfs_clusters",
            )
            if scale.get(k) is not None
        },
        "engine": {
            "worker_stats_schema": 2,
            "soak_collector": True,
        },
    }
    try:
        out, _ = shell(installer, "ceph versions")
        meta["build"] = (out or "").strip().splitlines()
    except Exception:
        meta["build"] = None
    try:
        meta["fsid"] = get_fsid(installer)
    except Exception:
        meta["fsid"] = None
    return meta


def check_transport_pinned(cfg: Dict[str, Any]) -> None:
    """A1.8 / audit T9: perf-ladder profiles must never run on rados.

    RadosStore shells out to the ``rados`` CLI per op - it measures
    subprocess overhead, not the protocol under test - so a ladder run
    configured for the rados fallback is a config error, not a perf
    result. Suites set ``perf_ladder: true`` in the worker config (or the
    suite-level ``scale.perf_ladder`` knob mapped into it); this fails at
    deployment time, before any worker starts.
    """
    if cfg.get("perf_ladder") and cfg.get("transport") == "rados":
        raise RuntimeError(
            "perf ladder profiles must pin transport s3/nfs (audit T9): "
            "rados shells out per op and measures subprocess overhead, "
            "not the protocol under test"
        )


def transport_gate_from_stats(stats: Dict[str, Any]) -> Optional[str]:
    """Post-run view of the T9 pin for a perf-ladder worker.

    Returns a failure reason when the worker's stats show the rados
    fallback was used despite the pin, else None. The ladder phases (A6)
    call this per worker when collecting step artifacts; the transport is
    recorded in every stats flush.
    """
    if stats.get("transport") == "rados":
        return "rados transport used on a perf-ladder profile (T9 pin)"
    return None


def start_worker(node, cfg: Dict[str, Any]) -> None:
    check_transport_pinned(cfg)
    push_worker_script(node)
    paths = worker_paths(node)
    write_remote_file(node, paths["config"], json.dumps(cfg, indent=2))
    node.exec_command(
        sudo=True,
        cmd="printf 'fill' > {0}".format(paths["mode"]),
    )
    node.exec_command(
        sudo=True,
        # < /dev/null is essential: without it the running worker holds
        # the sshd session's stdin open, so the controller blocks ~120s
        # per worker start (run 249/test5: NFS-client starts took ~123s
        # each — 32 minutes to start 30 workers — while workers that died
        # instantly returned in 0.25s).
        cmd=(
            "cd {0} && nohup python3 {1} --config {2} < /dev/null > {3} 2>&1 & "
            "echo $! > {4}"
        ).format(
            WORKER_DIR, paths["script"], paths["config"], paths["log"], paths["pid"]
        ),
        timeout=120,
    )
    log.info("started IO worker on {0}".format(node.hostname))


def set_worker_mode(node, mode: str) -> None:
    node.exec_command(
        sudo=True, cmd="printf '{0}' > {1}".format(mode, worker_paths(node)["mode"])
    )


def worker_alive(node) -> bool:
    paths = worker_paths(node)
    out, _ = node.exec_command(
        sudo=True,
        cmd='pid=$(cat {0} 2>/dev/null); [ -n "$pid" ] && kill -0 $pid && echo alive'.format(
            paths["pid"]
        ),
        check_ec=False,
    )
    return "alive" in (out or "")


def read_worker_stats(node) -> Dict[str, Any]:
    out, _ = node.exec_command(
        sudo=True, cmd="cat {0}".format(worker_paths(node)["stats"]), check_ec=False
    )
    try:
        return json.loads(out) if out and out.strip() else {}
    except ValueError:
        return {}


def worker_failure_detail(node) -> str:
    """Best-effort per-node failure text: worker stats + worker.log tail.

    TC-B3/TC-B4 only probe liveness (``kill -0``), so a worker that died
    during init used to surface as a bare hostname in "IO workers died
    during fill" — while the real error ("init failed: ...") sat in the
    worker's stats file on the client. Read it, along with the tail of
    the worker log, whenever a worker is dead or misbehaving.
    """
    try:
        stats = read_worker_stats(node)
        interesting = {
            key: stats.get(key)
            for key in (
                "transport",
                "mode",
                "errors",
                "last_error",
                "fill_ops_write",
                "fill_bytes_written",
                "steady_ops_read",
                "steady_ops_write",
            )
            if stats.get(key)
        }
        tail, _ = node.exec_command(
            sudo=True,
            cmd="tail -n 20 {0} 2>/dev/null".format(worker_paths(node)["log"]),
            check_ec=False,
        )
        parts = ["stats: {0}".format(json.dumps(interesting))]
        if (tail or "").strip():
            parts.append(
                "worker.log tail: {0}".format(" | ".join(tail.splitlines()[-20:]))
            )
        return "; ".join(parts)
    except Exception as exc:  # diagnostics must never mask the real failure
        return "worker diagnostics unavailable ({0})".format(exc)


def stop_worker(node, timeout: float = 120.0) -> Dict[str, Any]:
    set_worker_mode(node, "stop")
    end = time.time() + timeout
    while time.time() < end:
        if not worker_alive(node):
            break
        time.sleep(5)
    if worker_alive(node):
        node.exec_command(
            sudo=True,
            cmd="kill $(cat {0}) 2>/dev/null || true".format(worker_paths(node)["pid"]),
            check_ec=False,
        )
    stats = read_worker_stats(node)
    log.info(
        "stopped IO worker on {0}: reads={1} writes={2} errors={3}".format(
            node.hostname,
            stats.get("steady_ops_read", 0),
            stats.get("steady_ops_write", 0),
            stats.get("errors", 0),
        )
    )
    return stats


def _node_label(item: Any) -> str:
    """Best-effort human label for a CephNode or a client-assignment dict.

    run_on_nodes is called with both node objects and assignment dicts
    (e.g. TC-B3 passes dicts with a "node" key), so the failure logger may
    not assume a ``hostname`` attribute.
    """
    hostname = getattr(item, "hostname", None)
    if hostname:
        return str(hostname)
    if isinstance(item, dict):
        node = item.get("node")
        inner = getattr(node, "hostname", None)
        if inner:
            return str(inner)
    return str(item)


def run_on_nodes(nodes: List, fn: Callable, max_workers: int = 16) -> List:
    """Run fn(node) across nodes in parallel, collecting (node, result/exception)."""
    results = []
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        futures = {pool.submit(fn, n): n for n in nodes}
        for future, node in futures.items():
            try:
                results.append((node, future.result()))
            except Exception as exc:  # noqa: per-node failures must not abort
                # NB: this handler must never raise a second exception, or it
                # masks the original per-node failure and aborts the batch.
                log.warning("node {0}: {1}".format(_node_label(node), exc))
                results.append((node, exc))
    return results


# ---------------------------------------------------------------------------
# client allocation (deterministic so TC-B3 and TC-B4 agree without state)
# ---------------------------------------------------------------------------


def nfs_cluster_zone(scale: Dict[str, Any], idx: int) -> str:
    zones = scale["zones"]
    return zones[idx % len(zones)]


def allocate_clients(ceph_cluster, scale: Dict[str, Any]) -> List[Dict[str, Any]]:
    """
    Split clients half/half between RGW and NFS, per zone.

    Within each zone the first half of the (hostname-sorted) clients run the
    RGW transport, the second half NFS. NFS clients are round-robin assigned
    to the NFS clusters of their zone (falling back to all clusters when the
    zone hosts none). Deterministic on the conf alone.

    nfs_clusters == 0 (RGW-only layout): every client runs the rgw
    transport — there is no zone_nfs_clusters list to round-robin over.
    """
    zones = scale["zones"]
    nfs_count = int(scale["nfs_clusters"])
    by_zone: Dict[str, List] = {}
    for client in clients(ceph_cluster):
        by_zone.setdefault(zone_of(client) or zones[0], []).append(client)

    assignments: List[Dict[str, Any]] = []
    for zone in sorted(by_zone):
        nodes = by_zone[zone]
        if nfs_count <= 0:
            assignments.extend(
                {"node": node, "transport": "rgw", "zone": zone} for node in nodes
            )
            continue
        half = len(nodes) // 2
        zone_nfs_clusters = [
            i for i in range(nfs_count) if nfs_cluster_zone(scale, i) == zone
        ] or list(range(nfs_count))
        nfs_i = 0
        for idx, node in enumerate(nodes):
            if idx < half:
                assignments.append({"node": node, "transport": "rgw", "zone": zone})
            else:
                cluster_idx = zone_nfs_clusters[nfs_i % len(zone_nfs_clusters)]
                nfs_i += 1
                assignments.append(
                    {
                        "node": node,
                        "transport": "nfs",
                        "zone": zone,
                        "nfs_cluster_idx": cluster_idx,
                        "nfs_service_id": "{0}{1}".format(
                            scale["nfs_service_prefix"], cluster_idx
                        ),
                    }
                )
    return assignments


def rgw_endpoint_for_zone(
    ceph_cluster, installer, orch: OrchestrationTimer, zone: str, scale: Dict[str, Any]
) -> Optional[str]:
    """An http://ip:port S3 endpoint for the zone's clients.

    When the cluster conf carries haproxy nodes (role ``haproxy``), the
    zone's haproxy VM fronts its rgw daemons, so clients point at the
    load balancer; without haproxy nodes this falls back to a single
    running rgw daemon in the zone (previous behavior).
    """
    for node in nodes_with_role(ceph_cluster, "haproxy"):
        if (zone_of(node) or "") == zone:
            return "http://{0}:{1}".format(node.ip_address, scale["rgw_port"])
    daemons = running_daemons(installer, "rgw", orch)

    def _zone_of_daemon(daemon):
        node = get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
        return zone_of(node) if node is not None else ""

    candidates = [d for d in daemons if _zone_of_daemon(d) == zone] or daemons
    for daemon in candidates:
        node = get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
        if node is not None:
            return "http://{0}:{1}".format(node.ip_address, scale["rgw_port"])
    return None


def haproxy_cfg(backends: List[str], port: int) -> str:
    """haproxy.cfg fronting the zone's rgw daemons (round-robin backend)."""
    servers = "".join(
        "  server rgw{0} {1}:{2} check inter 2s fall 3 rise 2\n".format(
            i, backend, port
        )
        for i, backend in enumerate(backends)
    )
    return (
        "global\n"
        "    maxconn 20000\n"
        "defaults\n"
        "    mode http\n"
        "    timeout connect 5s\n"
        "    timeout client 60s\n"
        "    timeout server 60s\n"
        "frontend rgw_front\n"
        "    bind *:{0}\n"
        "    default_backend rgw_back\n"
        "backend rgw_back\n"
        "    balance roundrobin\n"
        "{1}"
    ).format(port, servers)


def open_firewall_port(node, port: int, timeout: int = 120) -> Dict[str, Any]:
    """Open a TCP port in firewalld on node (runtime + permanent).

    The haproxy VMs are never added to ceph orch, so nothing onboards their
    firewall: the stock RHEL image runs firewalld with only ssh allowed,
    and run-591 TC-B3 lost every S3 client with EndpointConnectionError to
    the balancer while the in-place (127.0.0.1) serving probe passed.
    No-op when firewalld is not active; the caller's external serving gate
    catches a miss.
    """
    info: Dict[str, Any] = {"host": _node_label(node), "port": port}
    out, _ = node.exec_command(
        sudo=True,
        cmd="systemctl is-active firewalld",
        check_ec=False,
        timeout=timeout,
    )
    if (out or "").strip() != "active":
        info["firewalld"] = "inactive"
        log.info(
            "firewalld not active on {0}; port {1} needs no opening".format(
                _node_label(node), port
            )
        )
        return info
    failures = []
    for cmd in (
        "firewall-cmd --add-port={0}/tcp --permanent",
        "firewall-cmd --add-port={0}/tcp",
    ):
        node.exec_command(
            sudo=True, cmd=cmd.format(port), check_ec=False, timeout=timeout
        )
        if getattr(node, "exit_status", 1) != 0:
            failures.append(cmd.format(port))
    if failures:
        info["firewalld"] = "failed: {0}".format(failures)
        log.warning(
            "could not open port {0} on {1} ({2}) — the serving gate below "
            "fails the case if the port stays blocked".format(
                port, _node_label(node), failures
            )
        )
    else:
        info["firewalld"] = "opened"
        log.info("opened firewall port {0}/tcp on {1}".format(port, _node_label(node)))
    return info


def deploy_haproxy(
    ceph_cluster, installer, scale: Dict[str, Any], timings: List, orch
) -> List[Dict[str, Any]]:
    """Plain haproxy per zone (role ``haproxy`` nodes), fronting that zone's
    rgw daemons on the rgw port; TCP serving-gated before TC-B3 uses it.

    Deliberately NOT cephadm's ingress service: its keepalived VIP relies on
    VRRP/gARP, which does not work between IBM VPC instances. Clients point
    at the haproxy node directly (see rgw_endpoint_for_zone). Returns []
    when the conf carries no haproxy nodes (direct-daemon endpoints).

    Idempotent and re-runnable: TC-E3 (rgw expansion) calls it again so the
    backends pick up the newly added rgw daemons.
    """
    lb_nodes = nodes_with_role(ceph_cluster, "haproxy")
    if not lb_nodes:
        return []
    port = int(scale["rgw_port"])
    rgw_by_zone: Dict[str, List[str]] = {}
    for daemon in running_daemons(installer, "rgw", orch):
        node = get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
        if node is not None:
            rgw_by_zone.setdefault(zone_of(node) or "", []).append(node.ip_address)

    deployed = []
    rec = TimingRecord(name="tc_haproxy_deploy", started_at=utc_now())
    t0 = time.time()
    for lb in sorted(lb_nodes, key=lambda n: n.hostname):
        zone = zone_of(lb) or ""
        backends = rgw_by_zone.get(zone) or sorted(
            ip for ips in rgw_by_zone.values() for ip in ips
        )
        if not backends:
            raise AssertionError(
                "no running rgw daemons to front for haproxy {0} (zone {1})".format(
                    lb.hostname, zone
                )
            )
        lb.exec_command(
            sudo=True,
            cmd="dnf install -y haproxy >/dev/null 2>&1 || true",
            timeout=900,
            check_ec=False,
        )
        write_remote_file(lb, "/etc/haproxy/haproxy.cfg", haproxy_cfg(backends, port))
        lb.exec_command(
            sudo=True,
            cmd="systemctl restart haproxy && systemctl enable haproxy",
            timeout=300,
        )
        # the balancer VM is not a ceph host — open the frontend port in
        # firewalld explicitly (run-591: stock firewalld left only ssh
        # allowed, every client probe to :8080 was refused)
        fw = open_firewall_port(lb, port)
        deployed.append(
            {
                "host": lb.hostname,
                "zone": zone,
                "endpoint": "http://{0}:{1}".format(lb.ip_address, port),
                "backends": backends,
                "firewall": fw.get("firewalld"),
            }
        )
    rec.finish(t0, balancers=len(deployed))

    # gate: every frontend must accept connections FROM A CLIENT before
    # TC-B3 points its workers at it. The in-place (127.0.0.1) probe this
    # gate used previously passes even while firewalld blocks the port
    # externally — exactly the run-591 failure, where TC-B2 passed and
    # every TC-B3 client got EndpointConnectionError to the balancer.
    client_nodes = clients(ceph_cluster)
    probes = []
    for lb in lb_nodes:
        same_zone = [
            c for c in client_nodes if (zone_of(c) or "") == (zone_of(lb) or "")
        ]
        probe_node = (same_zone or client_nodes or [lb])[0]
        probes.append((probe_node, lb.ip_address, port))
    gate_rec = TimingRecord(name="tc_haproxy_serving_gate", started_at=utc_now())
    t_gate = time.time()
    elapsed = wait_for_nfs_serving(
        probes, timeout=int(scale["service_timeout"]), poll=15
    )
    gate_rec.finish(t_gate, elapsed_sec=round(elapsed, 1), balancers=len(probes))
    timings.append(rec)
    timings.append(gate_rec)
    return deployed


def staged_initial_nodes(ceph_cluster, scale: Dict[str, Any]) -> List:
    """Initial-deploy subset for the staged (upgrade-path) suites.

    Every mon/mgr node plus, per zone, the first ``initial_osd_hosts_per_zone``
    osd nodes and ``initial_rgw_hosts_per_zone`` rgw nodes in conf order.
    Returns all cluster nodes when the knobs are absent (full single burst).
    """
    n_osd = scale.get("initial_osd_hosts_per_zone")
    n_rgw = scale.get("initial_rgw_hosts_per_zone")
    if n_osd is None and n_rgw is None:
        return cluster_nodes(ceph_cluster)

    selected: List = [
        n for n in cluster_nodes(ceph_cluster) if set(node_roles(n)) & {"mon", "mgr"}
    ]
    osd_taken: Dict[str, int] = {}
    rgw_taken: Dict[str, int] = {}
    for node in cluster_nodes(ceph_cluster):
        roles = set(node_roles(node))
        zone = zone_of(node) or "zone-?"
        if "osd" in roles and "mon" not in roles and "mgr" not in roles:
            if n_osd is None or osd_taken.get(zone, 0) < int(n_osd):
                osd_taken[zone] = osd_taken.get(zone, 0) + 1
                selected.append(node)
        elif "rgw" in roles:
            if n_rgw is None or rgw_taken.get(zone, 0) < int(n_rgw):
                rgw_taken[zone] = rgw_taken.get(zone, 0) + 1
                selected.append(node)
    return selected


def nfs_mount_for_cluster(
    ceph_cluster, installer, orch: OrchestrationTimer, service_id: str
) -> Optional[Tuple[str, str]]:
    """(nfs_server_ip, pseudo_path) for the single daemon of an NFS cluster."""
    daemons = running_daemons(installer, "nfs", orch)
    for daemon in daemons:
        if daemon.get("service_name") == "nfs.{0}".format(service_id):
            node = get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
            if node is not None:
                pseudo = "/{0}".format(service_id)
                return node.ip_address, pseudo
    return None


def nfs_service_port(scale: Dict[str, Any], cluster_idx: int) -> int:
    """TCP port the NFS daemon for cluster_idx serves on (nfs_base_port + idx).

    TC-B2 pins one port per cluster (the port is per-host relevant only when
    several clusters share a host, but the spec always carries it), so any
    client mounting this cluster must pass ``-o port=`` — the default 2049
    only matches cluster 0.
    """
    return int(scale["nfs_base_port"]) + int(cluster_idx)


def _tcp_port_open(node: Any, server: str, port: int, timeout: int = 5) -> bool:
    """True when a TCP connection from node to server:port succeeds."""
    try:
        node.exec_command(
            cmd="timeout {0} bash -c '</dev/tcp/{1}/{2}'".format(timeout, server, port),
            check_ec=False,
        )
        return getattr(node, "exit_status", 1) == 0
    except Exception as exc:
        log.warning(
            "tcp probe {0} -> {1}:{2} raised: {3}".format(
                _node_label(node), server, port, exc
            )
        )
        return False


def wait_for_nfs_serving(
    probes: List[Tuple[Any, str, int]], timeout: int = 600, poll: int = 15
) -> float:
    """Block until every (node, server, port) probe can open a TCP connection.

    ``ceph orch ps`` reporting an NFS daemon "running" only proves the
    container started; ganesha binds its (possibly non-default) port some
    time later, so gate on the port actually accepting connections before
    mounting or running any client IO.

    Args:
        probes: (probe_node, server_ip, port) tuples — probe_node is the node
            the connection is opened from (the client that will mount, or the
            daemon host itself probing 127.0.0.1).
        timeout: maximum seconds to wait for all probes.
        poll: seconds between probe rounds.

    Returns elapsed seconds. Raises AssertionError on timeout.
    """
    if not probes:
        return 0.0
    t0 = time.time()
    pending = list(probes)
    while True:
        pending = [
            (node, server, port)
            for node, server, port in pending
            if not _tcp_port_open(node, server, port)
        ]
        elapsed = time.time() - t0
        if not pending:
            log.info("all nfs serving probes passed in {0:.1f}s".format(elapsed))
            return elapsed
        if elapsed >= timeout:
            detail = ", ".join(
                "{1}:{2} (from {0})".format(_node_label(n), server, port)
                for n, server, port in pending
            )
            raise AssertionError(
                "nfs daemons still not accepting connections after "
                "{0:.0f}s: {1}".format(elapsed, detail)
            )
        log.info(
            "{0} nfs serving probe(s) failing ({1:.0f}s elapsed); "
            "retrying in {2}s".format(len(pending), elapsed, poll)
        )
        time.sleep(min(poll, timeout - elapsed))


# ---------------------------------------------------------------------------
# per-case harness (mirrors scale_regression_ops.run_scale_case, plus the
# orchestration timer)
# ---------------------------------------------------------------------------


def print_burst_report(
    case_id: str,
    timings: List[TimingRecord],
    monitor: BackgroundMonitor,
    orch: OrchestrationTimer,
    agent_stats: AgentStatsSampler,
    results: Dict[str, Any],
    log_dir: Optional[str] = None,
) -> None:
    log.info("=" * 72)
    log.info("CEPHADM AGENT BURST SCALE [{0}] — REPORT".format(case_id))
    log.info("=" * 72)
    for t in timings:
        log.info("  {0:44s} {1:10.2f}s".format(t.name, t.seconds))
    log.info("Orchestration ops: {0}".format(orch.ops_summary()))
    log.info("MGR RSS summary: {0}".format(monitor.rss_summary()))
    spikes = monitor.spike_summary()
    log.info("MGR RSS spike captures: {0}".format(len(spikes)))
    for spike in spikes:
        log.info("  {0}".format(spike))
    log.info("agent-stats summary: {0}".format(agent_stats.summary()))
    downs = monitor.agent_down_events()
    log.info("CEPHADM_AGENT_DOWN samples: {0}".format(len(downs)))
    for d in downs[:20]:
        log.info(
            "  {0} status={1} summary={2}".format(d.ts, d.status, d.agent_down_summary)
        )
    log.info("Results dict: {0}".format(json.dumps(results, indent=2, default=str)))
    log.info("=" * 72)
    if log_dir:
        try:
            case_payload = {
                "case": case_id,
                "started_at": results.get("started_at"),
                "finished_at": results.get("finished_at"),
                "error": results.get("error"),
                "timings": [t.as_dict() for t in timings],
                "orch_ops": [op.as_dict() for op in orch.ops],
                "orch_ops_summary": orch.ops_summary(),
                "mgr_rss": results.get("mgr_rss") or monitor.rss_summary(),
                "mgr_rss_spike_captures": spikes,
                "agent_stats": results.get("agent_stats") or agent_stats.summary(),
                "agent_down_events": results.get("agent_down_events", len(downs)),
                "results": results.get(case_id, {}),
            }
            path = write_case_timings(log_dir, case_payload)
            agg = load_run_timings(log_dir)
            html_path = write_html_report(log_dir, agg)
            log.info(
                "Wrote timing artifacts: {0}, {1}/{2}, {3}".format(
                    path, log_dir, TIMINGS_AGGREGATE_NAME, html_path
                )
            )
        except Exception as exc:
            log.warning("Failed to write timing artifacts: {0}".format(exc))


def run_burst_case(
    ceph_cluster,
    kw: Dict[str, Any],
    *,
    case_id: str,
    execute: ExecuteFn,
    watch_health: bool = True,
    check_agent_down: bool = False,
) -> int:
    """
    Common CephCI entry harness for one burst-scale TC.

    Starts the three suite-wide monitors — BackgroundMonitor (mgr RSS +
    health threads), OrchestrationTimer (per-orch-op durations + orch status
    poller) and AgentStatsSampler (`ceph cephadm agent-stats`) — runs
    execute(...), then reports and enforces the agent-down / RSS-growth /
    agent-stats budget gates.
    """
    config, installer = setup_run(ceph_cluster, kw)
    scale = merge_burst_cfg(config)
    timings: List[TimingRecord] = []
    results: Dict[str, Any] = {"started_at": utc_now(), "case": case_id}
    log_dir = _resolve_log_dir(kw)

    monitor = BackgroundMonitor(
        installer,
        ceph_cluster,
        health_interval=float(scale["health_poll_sec"]),
        rss_interval=float(scale["mgr_rss_poll_sec"]),
        watch_health=True,
        watch_rss=True,
        health_enabled=watch_health,
        spike_threshold_pct=float(scale.get("mgr_rss_spike_threshold_pct") or 0),
        spike_min_samples=int(scale["mgr_rss_spike_min_samples"]),
        spike_cooldown_sec=float(scale["mgr_rss_spike_cooldown_sec"]),
        spike_max_captures=int(scale["mgr_rss_spike_max_captures"]),
        pyspy_record_duration=int(scale["pyspy_record_duration"]),
        artifact_dir=log_dir,
        # HRN-A3: opt-in per-daemon packs (scale.monitor_packs list);
        # absent key -> no packs -> existing suites unchanged
        packs=build_monitor_packs(ceph_cluster, installer, scale),
        # HRN-A4: poll-duration stall alerts (0 disables)
        poll_stall_warn_sec=float(scale.get("poll_stall_warn_sec", 120) or 0),
    )
    orch = OrchestrationTimer(
        installer,
        interval=float(scale["orch_status_poll_sec"]),
        cmd_timeout=float(scale["orch_cmd_timeout"]),
        poll_stall_warn_sec=float(scale.get("poll_stall_warn_sec", 120) or 0),
        # HRN-A4: orch-wedge detection - an op stuck queued-for-module on
        # the active mgr (21431's shape); alert above the age threshold
        wedge_probe=OrchWedgeProbe(
            installer,
            ceph_cluster,
            threshold_sec=float(scale.get("orch_wedge_queue_age_sec", 900) or 0),
            interval=float(scale.get("orch_wedge_poll_sec", 300)),
        ),
    )
    agent_stats = AgentStatsSampler(
        installer,
        interval=float(scale["agent_stats_poll_sec"]),
        poll_stall_warn_sec=float(scale.get("poll_stall_warn_sec", 120) or 0),
    )
    # re-measure per case: zero the mgr-side agent-stats window so the
    # case summary's first->last deltas describe this case, not the whole
    # mgr uptime (no-op warning on builds without the reset subcommand)
    agent_stats.reset()
    monitor.start()
    orch.start()
    agent_stats.start()
    try:
        results[case_id] = execute(
            ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
        )
        results["finished_at"] = utc_now()
        results["mgr_rss"] = monitor.rss_summary()
        results["mgr_rss_spike_captures"] = monitor.spike_summary()
        results["agent_down_events"] = len(monitor.agent_down_events())
        results["orch_ops_summary"] = orch.ops_summary()
        results["agent_stats"] = agent_stats.summary()
        results["pack_summaries"] = monitor.pack_summaries()
        # HRN-A4: poll latency p50/p99/max per command + stall events, and
        # the orch-wedge view - the 83696-83704 / 21431 evidence
        results["poll_latencies"] = {
            "monitor": monitor.poll_summary(),
            "orch": orch.poll_summary(),
            "agent_stats": agent_stats.poll_summary(),
        }
        results["orch_wedge"] = orch.wedge_probe.summary() if orch.wedge_probe else {}
        # A6.3: build/conf/environment/engine identity on every case
        results["metadata"] = case_metadata(installer, scale)
        # A7: package the 83705/83704 dataset next to the case artifacts
        # (best effort - the dataset is evidence, never a gate)
        try:
            case_result = results.get(case_id)
            dataset = assemble_83705_dataset(
                poll_latencies=results["poll_latencies"],
                agent_stats_summary=results["agent_stats"],
                pg_ready_windows=(
                    case_result.get("pg_ready_windows")
                    if isinstance(case_result, dict)
                    else None
                ),
                prom_collect=(
                    case_result.get("prom_collect")
                    if isinstance(case_result, dict)
                    else None
                ),
                metadata=results["metadata"],
            )
            results["upstream_83705_dataset"] = write_dataset(log_dir, case_id, dataset)
        except Exception as exc:
            log.warning("83705 dataset packaging failed: {0}".format(exc))

        # Enforce the gates BEFORE reporting/publishing so a failed case
        # produces exactly one report, carrying error=None only when the
        # case actually passed.
        downs = monitor.agent_down_events()
        if check_agent_down and scale.get("fail_on_agent_down", True) and downs:
            raise AssertionError(
                "CEPHADM_AGENT_DOWN observed {0} time(s). First: {1}".format(
                    len(downs), downs[0]
                )
            )
        max_growth = int(scale.get("max_mgr_rss_growth_kb") or 0)
        rss = monitor.rss_summary()
        if max_growth > 0 and rss.get("rss_kb_delta", 0) > max_growth:
            raise AssertionError(
                "Active mgr RSS grew by {0} kB (limit {1} kB): {2}".format(
                    rss["rss_kb_delta"], max_growth, rss
                )
            )
        stats_summary = agent_stats.summary()
        if stats_summary.get("available"):
            for key, budget_key in (
                ("bad_metadata_delta", "agent_stats_max_bad_metadata"),
                ("handler_errors_delta", "agent_stats_max_handler_errors"),
            ):
                budget = int(scale.get(budget_key) or 0)
                observed = int(stats_summary.get(key) or 0)
                if budget > 0 and observed > budget:
                    raise AssertionError(
                        "agent-stats {0}={1} exceeds budget {2} (full summary: "
                        "{3})".format(key, observed, budget, stats_summary)
                    )

        print_burst_report(
            case_id, timings, monitor, orch, agent_stats, results, log_dir=log_dir
        )
        _publish_share(log_dir, scale)
        log.info("PASS: cephadm agent burst scale [{0}]".format(case_id))
        return 0
    except Exception as exc:
        results["error"] = str(exc)
        try:
            print_burst_report(
                case_id, timings, monitor, orch, agent_stats, results, log_dir=log_dir
            )
            _publish_share(log_dir, scale)
        except Exception:
            pass
        log.error(
            "FAIL: agent burst scale [{0}]: {1}".format(case_id, exc),
            exc_info=True,
        )
        return 1
    finally:
        agent_stats.stop()
        orch.stop()
        monitor.stop()


# re-export the waits used by the TC modules
__all__ = [
    "AgentStatsSampler",
    "BackgroundMonitor",
    "TimingRecord",
    "OrchestrationTimer",
    "summarize_agent_stats",
    "agent_version_known",
    "agent_version_report",
    "allocate_clients",
    "apply_pre_burst_config",
    "assert_agent_versions_known",
    "build_burst_host_spec",
    "check_somaxconn_preflight",
    "restart_storm_sample_size",
    "clients",
    "cluster_nodes",
    "host_labels_for",
    "merge_burst_cfg",
    "mds_states",
    "mon_quorum_names",
    "nfs_cluster_zone",
    "nfs_mount_for_cluster",
    "nfs_service_port",
    "nodes_with_role",
    "online_hostnames",
    "open_firewall_port",
    "osd_up_count",
    "pool_size",
    "print_burst_report",
    "raw_used_stats",
    "retarget_sample_hosts",
    "rgw_endpoint_for_zone",
    "run_burst_case",
    "run_on_nodes",
    "running_agent_hostnames",
    "running_daemons",
    "service_running_count",
    "shell_t",
    "start_worker",
    "stop_worker",
    "wait_for_agents_running",
    "wait_for_hosts_online",
    "wait_for_mds_split",
    "wait_for_osds_up",
    "wait_for_service",
    "wait_for_nfs_serving",
    "worker_alive",
    "worker_paths",
    "write_remote_file",
    "zone_of",
]
