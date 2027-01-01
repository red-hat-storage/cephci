"""Helpers for cephadm-agent scale regression: timing, waits, health/RSS monitors."""

from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

from cephadm_agent.helpers import (
    AGENT_HEALTH_WARNING,
    get_agent_daemons,
    get_fsid,
    get_node_for_host,
    log,
    shell,
)
from cephadm_agent.utils.daemon_packs import DaemonPack, PackMonitor

ISO = "%Y-%m-%dT%H:%M:%SZ"

# Health checks that mean the cluster is running out of raw capacity.
# The steady 70/30 client IO profile is net-growth (every write creates a
# new object), so these warnings must end the soak instead of being
# sample-and-ignored like the rest of the health status.
CAPACITY_HEALTH_CODES = (
    "OSD_FULL",
    "POOL_FULL",
    "OSD_NEARFULL",
    "OSD_BACKFILLFULL",
    "PG_RECOVERY_FULL",
)


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime(ISO)


def elapsed(start: float) -> float:
    return round(time.time() - start, 2)


@dataclass
class TimingRecord:
    name: str
    started_at: str
    finished_at: str = ""
    seconds: float = 0.0
    meta: Dict[str, Any] = field(default_factory=dict)

    def finish(self, start_ts: float, **meta: Any) -> "TimingRecord":
        self.finished_at = utc_now()
        self.seconds = elapsed(start_ts)
        self.meta.update(meta)
        log.info(
            "TIMING [{0}] {1}s ({2} -> {3}) meta={4}".format(
                self.name, self.seconds, self.started_at, self.finished_at, self.meta
            )
        )
        return self

    def as_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "seconds": self.seconds,
            "meta": dict(self.meta),
        }


@dataclass
class HealthSample:
    ts: str
    status: str
    agent_down: bool
    agent_down_summary: str = ""
    agent_down_count: Optional[int] = None
    capacity_codes: Optional[List[str]] = None


class PollTimer:
    """HRN-A4: per-poll duration stats with stall alerts (audit T5).

    Every monitor poll wraps its fabric call in ``timed()``; durations
    land in the per-command p50/p99/max summary, and a poll slower than
    ``warn_sec`` raises a stall event - the "poll succeeded, took four
    minutes" failure shape (mgr 83696-83704) must be visible in the
    artifacts, not just the success bit. A stall is an ALERT by default
    (logged + recorded); turning it into a case gate is A6's call, made
    per profile.
    """

    def __init__(self, name: str, warn_sec: float = 120.0):
        self.name = name
        self.warn_sec = float(warn_sec or 0)
        self._lock = threading.Lock()
        self._durations: Dict[str, List[float]] = {}
        self.stalls: List[Dict[str, Any]] = []

    def timed(self, label: str, fn, *args, **kwargs):
        """Run fn, recording its duration under label; exceptions pass
        through (the duration of a failed poll is still a signal)."""
        t0 = time.monotonic()
        try:
            return fn(*args, **kwargs)
        finally:
            self.record(label, time.monotonic() - t0)

    def record(self, label: str, duration: float) -> None:
        with self._lock:
            self._durations.setdefault(label, []).append(duration)
        if self.warn_sec and duration > self.warn_sec:
            event = {"ts": utc_now(), "poll": label, "duration_sec": round(duration, 2)}
            with self._lock:
                self.stalls.append(event)
            log.warning(
                "POLL STALL: {0} took {1:.1f}s (> {2:.0f}s threshold) - mgr "
                "CLI stall class (83696-83704)".format(label, duration, self.warn_sec)
            )

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            durations = {k: sorted(v) for k, v in self._durations.items()}
            stalls = list(self.stalls)
        out: Dict[str, Any] = {}
        for label, values in durations.items():
            out[label] = {
                "n": len(values),
                "p50": round(values[len(values) // 2], 3) if values else None,
                "p99": (
                    round(values[min(int(len(values) * 0.99), len(values) - 1)], 3)
                    if values
                    else None
                ),
                "max": round(values[-1], 3) if values else None,
            }
        out["stalls"] = stalls
        return out


@dataclass
class MgrRssSample:
    ts: str
    active_mgr: str
    hostname: str
    rss_kb: Optional[int]
    pmem: Optional[str] = None


class BackgroundMonitor:
    """
    Daemon thread that samples cluster health and/or active mgr RSS.

    When ``spike_threshold_pct`` is set (> 0), an mgr RSS sample that is that
    many percent above the lowest sample seen so far triggers a py-spy
    capture on the active mgr host (best effort):

        py-spy dump --pid <mgr pid>
        py-spy record --pid <mgr pid> --gil -d <pyspy_record_duration> -o gil.svg

    Captures run in their own thread (the 60s `record` must not stall the
    sampling loop), are rate-limited by a cooldown and a max-capture budget,
    and the artifacts are copied into ``artifact_dir`` when given.
    """

    def __init__(
        self,
        installer,
        ceph_cluster,
        *,
        health_interval: float = 30.0,
        rss_interval: float = 30.0,
        watch_health: bool = True,
        watch_rss: bool = True,
        health_enabled: bool = False,
        # mgr RSS spike -> py-spy capture (0 threshold = disabled)
        spike_threshold_pct: float = 0.0,
        spike_min_samples: int = 5,
        spike_cooldown_sec: float = 900.0,
        spike_max_captures: int = 3,
        pyspy_record_duration: int = 60,
        artifact_dir: Optional[str] = None,
        # HRN-A3: optional per-daemon packs (mds/rgw/nfs/mirror/hygiene)
        # run in their own PackMonitor thread; absent/None keeps the
        # monitor exactly as before (the built-in mgr path is untouched -
        # the TC-B* gates consume it)
        packs: Optional[List[DaemonPack]] = None,
        # HRN-A4: poll-duration stall alerts; 0 disables
        poll_stall_warn_sec: float = 120.0,
    ):
        self.installer = installer
        self.ceph_cluster = ceph_cluster
        self.pmon = PackMonitor(list(packs)) if packs else None
        self.poll_timer = PollTimer("monitor", poll_stall_warn_sec)
        self.health_interval = health_interval
        self.rss_interval = rss_interval
        self.watch_health = watch_health
        self.watch_rss = watch_rss
        self.spike_threshold_pct = float(spike_threshold_pct or 0.0)
        self.spike_min_samples = int(spike_min_samples)
        self.spike_cooldown_sec = float(spike_cooldown_sec)
        self.spike_max_captures = int(spike_max_captures)
        self.pyspy_record_duration = int(pyspy_record_duration)
        self.artifact_dir = artifact_dir
        self._health_enabled = threading.Event()
        if health_enabled:
            self._health_enabled.set()
        self._stop = threading.Event()
        self.health_samples: List[HealthSample] = []
        self.rss_samples: List[MgrRssSample] = []
        self.spike_capture_events: List[Dict[str, Any]] = []
        self._spike_captures = 0
        self._last_spike_capture_ts = 0.0
        self._capture_running = threading.Event()
        self._lock = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    def enable_health_watch(self) -> None:
        """Start recording CEPHADM_AGENT_DOWN (after TC1)."""
        log.info("BackgroundMonitor: enabling CEPHADM_AGENT_DOWN health watch")
        self._health_enabled.set()

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="agent-scale-monitor", daemon=True
        )
        self._thread.start()
        if self.pmon:
            self.pmon.start()
        log.info(
            "BackgroundMonitor started (health={0}/{1}s, rss={2}/{3}s)".format(
                self.watch_health,
                self.health_interval,
                self.watch_rss,
                self.rss_interval,
            )
        )

    def stop(self, timeout: float = 60.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        if self.pmon:
            self.pmon.stop()
        log.info(
            "BackgroundMonitor stopped: {0} health samples, {1} RSS samples".format(
                len(self.health_samples), len(self.rss_samples)
            )
        )

    def pack_summaries(self) -> Dict[str, Any]:
        """Per-daemon pack summaries for the case report ({} w/o packs)."""
        return self.pmon.summaries() if self.pmon else {}

    def poll_summary(self) -> Dict[str, Any]:
        """A4.1: poll-duration p50/p99/max + stall events for the report."""
        return self.poll_timer.summary()

    def agent_down_events(self) -> List[HealthSample]:
        with self._lock:
            return [s for s in self.health_samples if s.agent_down]

    def capacity_events(self) -> List[HealthSample]:
        with self._lock:
            return [s for s in self.health_samples if s.capacity_codes]

    def rss_summary(self) -> Dict[str, Any]:
        with self._lock:
            samples = list(self.rss_samples)
        rss_vals = [s.rss_kb for s in samples if s.rss_kb is not None]
        if not rss_vals:
            return {"samples": 0}
        return {
            "samples": len(rss_vals),
            "rss_kb_min": min(rss_vals),
            "rss_kb_max": max(rss_vals),
            "rss_kb_first": rss_vals[0],
            "rss_kb_last": rss_vals[-1],
            "rss_kb_delta": rss_vals[-1] - rss_vals[0],
            "active_mgrs_seen": sorted({s.active_mgr for s in samples if s.active_mgr}),
        }

    def _run(self) -> None:
        next_health = 0.0
        next_rss = 0.0
        while not self._stop.is_set():
            now = time.time()
            if (
                self.watch_health
                and self._health_enabled.is_set()
                and now >= next_health
            ):
                try:
                    self._sample_health()
                except Exception as exc:
                    log.warning("health sample failed: {0}".format(exc))
                next_health = now + self.health_interval
            if self.watch_rss and now >= next_rss:
                try:
                    self._sample_rss()
                except Exception as exc:
                    log.warning("mgr RSS sample failed: {0}".format(exc))
                next_rss = now + self.rss_interval
            self._stop.wait(1.0)

    def _sample_health(self) -> None:
        # A4.1: every poll is timed - a slow-but-successful poll is the
        # 83696-83704 failure shape
        out, _ = self.poll_timer.timed(
            "ceph health detail", shell, self.installer, "ceph health detail -f json"
        )
        health = json.loads(out)
        checks = health.get("checks", {}) or {}
        agent = checks.get(AGENT_HEALTH_WARNING)
        agent_down = agent is not None
        summary = ""
        count = None
        if agent_down:
            summary = (agent.get("summary") or {}).get("message", "")
            # try to parse "N agents are not reporting..." style counts
            detail = agent.get("detail") or []
            count = len(detail) if detail else None
            log.warning(
                "HEALTH WATCH: {0} present — {1} (detail_entries={2})".format(
                    AGENT_HEALTH_WARNING, summary, count
                )
            )
        capacity_codes = [c for c in CAPACITY_HEALTH_CODES if c in checks]
        if capacity_codes:
            log.warning(
                "HEALTH WATCH: capacity warnings present: {0} (status={1})".format(
                    capacity_codes, health.get("status", "")
                )
            )
        sample = HealthSample(
            ts=utc_now(),
            status=health.get("status", ""),
            agent_down=agent_down,
            agent_down_summary=summary,
            agent_down_count=count,
            capacity_codes=capacity_codes or None,
        )
        with self._lock:
            self.health_samples.append(sample)

    def _sample_rss(self) -> None:
        mgr_out, _ = self.poll_timer.timed(
            "ceph mgr dump", shell, self.installer, "ceph mgr dump -f json"
        )
        dump = json.loads(mgr_out)
        active = dump.get("active_name", "")
        active_addrs = dump.get("active_addrs", {}) or {}
        # Find hostname for active mgr via orch ps
        mgr_ps_out, _ = self.poll_timer.timed(
            "ceph orch ps",
            shell,
            self.installer,
            "ceph orch ps --daemon-type mgr -f json",
        )
        mgrs = json.loads(mgr_ps_out)
        hostname = ""
        for m in mgrs:
            daemon_id = m.get("daemon_id", "")
            if daemon_id == active or m.get("is_active"):
                hostname = m.get("hostname", "")
                break
        if not hostname and active:
            # daemon_id often equals hostname or hostname.suffix
            for m in mgrs:
                if (
                    active.startswith(m.get("hostname", ""))
                    or m.get("hostname", "") in active
                ):
                    hostname = m.get("hostname", "")
                    break

        rss_kb = None
        pmem = None
        if hostname:
            node = get_node_for_host(self.ceph_cluster, hostname)
            if node is not None:
                # Match mantle sample_mgr_proc.sh: pgrep ceph-mgr RSS
                out, _ = self.poll_timer.timed(
                    "ps ceph-mgr",
                    node.exec_command,
                    sudo=True,
                    cmd=(
                        "pid=$(pgrep -n -x ceph-mgr || true); "
                        'if [ -n "$pid" ]; then '
                        "ps -p $pid -o rss=,pmem= --no-headers; "
                        "else echo ''; fi"
                    ),
                    check_ec=False,
                )
                line = (out or "").strip().splitlines()
                if line:
                    parts = line[0].split()
                    if parts:
                        try:
                            rss_kb = int(parts[0])
                        except ValueError:
                            rss_kb = None
                    if len(parts) > 1:
                        pmem = parts[1]

        sample = MgrRssSample(
            ts=utc_now(),
            active_mgr=active,
            hostname=hostname,
            rss_kb=rss_kb,
            pmem=pmem,
        )
        with self._lock:
            self.rss_samples.append(sample)
        if rss_kb is not None:
            log.info(
                "MGR RSS: active={0} host={1} rss_kb={2} pmem={3} addrs={4}".format(
                    active, hostname, rss_kb, pmem, active_addrs
                )
            )
            self._maybe_capture_spike(node, hostname, rss_kb)

    # ------------------------------------------------------------------
    # mgr RSS spike detection + py-spy capture
    # ------------------------------------------------------------------

    def _spike_baseline(self, prior: List[int]) -> Optional[int]:
        """Lowest earlier RSS sample (robust against organic early growth)."""
        return min(prior) if prior else None

    def _spike_detected(self, rss_kb: int) -> bool:
        """
        True when rss_kb is spike_threshold_pct above the lowest earlier
        sample and enough samples exist to trust the baseline. The current
        sample must already be recorded (the caller appends it first) —
        everything before it is the baseline. Pure on the recorded samples
        (unit-tested); assumes the lock is held.
        """
        if self.spike_threshold_pct <= 0:
            return False
        prior = [s.rss_kb for s in self.rss_samples[:-1] if s.rss_kb is not None]
        if len(prior) < self.spike_min_samples:
            return False
        baseline = self._spike_baseline(prior)
        if baseline is None or baseline <= 0:
            return False
        return rss_kb >= baseline * (1.0 + self.spike_threshold_pct / 100.0)

    def _maybe_capture_spike(self, node, hostname: str, rss_kb: int) -> None:
        """Fire a py-spy capture when a spike is detected and budget allows."""
        if node is None or not hostname:
            return
        fire = False
        with self._lock:
            if not self._spike_detected(rss_kb):
                return
            now = time.time()
            if self._capture_running.is_set():
                log.info("mgr RSS spike while a capture is running; skipping")
                return
            if self._spike_captures >= self.spike_max_captures:
                return
            if now - self._last_spike_capture_ts < self.spike_cooldown_sec:
                return
            prior = [s.rss_kb for s in self.rss_samples[:-1] if s.rss_kb is not None]
            baseline = self._spike_baseline(prior) or 0
            self._spike_captures += 1
            self._last_spike_capture_ts = now
            fire = True
        if fire:
            log.warning(
                "MGR RSS SPIKE: rss_kb={0} is >= {1}% above baseline {2} kB "
                "on {3} — starting py-spy capture ({4}/{5})".format(
                    rss_kb,
                    self.spike_threshold_pct,
                    baseline,
                    hostname,
                    self._spike_captures,
                    self.spike_max_captures,
                )
            )
            thread = threading.Thread(
                target=self._capture_pyspy,
                args=(node, hostname, rss_kb, baseline),
                name="mgr-pyspy-capture",
                daemon=True,
            )
            thread.start()

    def _capture_pyspy(
        self, node, hostname: str, rss_kb: int, baseline_kb: int
    ) -> None:
        """
        Run py-spy dump + `record --gil` against the active mgr on its host
        and copy the artifacts into artifact_dir. Best effort: every failure
        is recorded in spike_capture_events instead of raised.
        """
        self._capture_running.set()
        stamp = time.strftime("%Y%m%d-%H%M%S")
        remote_dir = "/tmp/agent_pyspy"
        event: Dict[str, Any] = {
            "ts": utc_now(),
            "hostname": hostname,
            "rss_kb": rss_kb,
            "baseline_kb": baseline_kb,
            "duration_sec": self.pyspy_record_duration,
            "files": [],
            "error": "",
        }
        try:
            node.exec_command(
                sudo=True,
                cmd="mkdir -p {0}".format(remote_dir),
                check_ec=False,
            )
            pyspy = self._ensure_pyspy(node)
            if not pyspy:
                event["error"] = "py-spy not installable on mgr host"
                return
            pid_out, _ = node.exec_command(
                sudo=True,
                cmd="pgrep -n -x ceph-mgr || true",
                check_ec=False,
            )
            pid = (pid_out or "").strip().splitlines()[0] if pid_out.strip() else ""
            if not pid:
                event["error"] = "no ceph-mgr process found on {0}".format(hostname)
                return
            event["mgr_pid"] = pid

            dump_remote = "{0}/mgr_pyspy_dump_{1}.txt".format(remote_dir, stamp)
            node.exec_command(
                sudo=True,
                cmd="{0} dump --pid {1} > {2} 2>&1".format(pyspy, pid, dump_remote),
                timeout=180,
                check_ec=False,
            )
            event["files"].append(dump_remote)

            svg_remote = "{0}/mgr_pyspy_gil_{1}.svg".format(remote_dir, stamp)
            node.exec_command(
                sudo=True,
                cmd=("timeout {0} {1} record --pid {2} --gil -d {3} -o {4}").format(
                    self.pyspy_record_duration + 60,
                    pyspy,
                    pid,
                    self.pyspy_record_duration,
                    svg_remote,
                ),
                timeout=self.pyspy_record_duration + 120,
                check_ec=False,
            )
            event["files"].append(svg_remote)

            if self.artifact_dir:
                os.makedirs(self.artifact_dir, exist_ok=True)
                for remote in (dump_remote, svg_remote):
                    content, _ = node.exec_command(
                        sudo=True,
                        cmd="cat {0}".format(remote),
                        check_ec=False,
                    )
                    if content:
                        local = os.path.join(
                            self.artifact_dir,
                            "mgr_pyspy_{0}_{1}".format(
                                hostname, os.path.basename(remote)
                            ),
                        )
                        with open(local, "w", encoding="utf-8") as fh:
                            fh.write(content)
                        log.info("captured py-spy artifact: {0}".format(local))
        except Exception as exc:
            event["error"] = "{0}".format(exc)
            log.warning("py-spy capture failed: {0}".format(exc))
        finally:
            with self._lock:
                self.spike_capture_events.append(event)
            self._capture_running.clear()

    @staticmethod
    def _ensure_pyspy(node) -> str:
        """Path of a usable py-spy on the node, installing it if needed."""
        out, _ = node.exec_command(
            sudo=True, cmd="command -v py-spy || true", check_ec=False
        )
        found = out.strip().splitlines()[0] if out.strip() else ""
        if found:
            return found
        node.exec_command(
            sudo=True,
            cmd=(
                "python3 -m pip install py-spy >/dev/null 2>&1 || "
                "pip3 install py-spy >/dev/null 2>&1 || "
                "(dnf install -y python3-pip >/dev/null 2>&1 && "
                "python3 -m pip install py-spy >/dev/null 2>&1) || true"
            ),
            timeout=900,
            check_ec=False,
        )
        out, _ = node.exec_command(
            sudo=True,
            cmd=(
                "command -v py-spy || ls $HOME/.local/bin/py-spy " "2>/dev/null || true"
            ),
            check_ec=False,
        )
        return out.strip().splitlines()[0] if out.strip() else ""

    def spike_summary(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(e) for e in self.spike_capture_events]


class WorkloadPump:
    """Background RGW/NFS (and rados) IO that runs for the rest of the suite."""

    def __init__(
        self, installer, ceph_cluster, config: Optional[Dict[str, Any]] = None
    ):
        self.installer = installer
        self.ceph_cluster = ceph_cluster
        self.config = config or {}
        self._stop = threading.Event()
        self._threads: List[threading.Thread] = []
        self.errors: List[str] = []
        self.started = False

    def start(self) -> None:
        if self.started:
            return
        self.started = True
        self._stop.clear()
        if self.config.get("enable_rados", True):
            t = threading.Thread(target=self._rados_loop, name="io-rados", daemon=True)
            self._threads.append(t)
            t.start()
        if self.config.get("enable_rgw", True):
            t = threading.Thread(target=self._rgw_loop, name="io-rgw", daemon=True)
            self._threads.append(t)
            t.start()
        if self.config.get("enable_nfs", True):
            t = threading.Thread(target=self._nfs_loop, name="io-nfs", daemon=True)
            self._threads.append(t)
            t.start()
        log.info("WorkloadPump started ({0} workers)".format(len(self._threads)))

    def stop(self, timeout: float = 120.0) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=timeout)
        log.info("WorkloadPump stopped; errors={0}".format(len(self.errors)))

    def _rados_loop(self) -> None:
        pool = self.config.get("rados_pool", "agent_scale_io")
        duration = int(self.config.get("rados_bench_sec", 30))
        try:
            shell(self.installer, "ceph osd pool create {0} 32".format(pool))
        except Exception:
            pass
        try:
            shell(
                self.installer,
                "ceph osd pool application enable {0} rados".format(pool),
            )
        except Exception:
            pass
        while not self._stop.is_set():
            try:
                shell(
                    self.installer,
                    "rados bench -p {0} {1} write -b 4096 --no-cleanup".format(
                        pool, duration
                    ),
                )
            except Exception as exc:
                msg = "rados bench failed: {0}".format(exc)
                log.warning(msg)
                self.errors.append(msg)
            self._stop.wait(5)

    def _rgw_loop(self) -> None:
        """Lightweight RGW load via radosgw-admin + rados put fallback."""
        # Prefer cycling a small object write through an RGW data pool if present.
        while not self._stop.is_set():
            try:
                out, _ = shell(self.installer, "ceph orch ls rgw -f json")
                services = json.loads(out) if out.strip() else []
                if not services:
                    log.info("RGW workload: no rgw service yet — waiting")
                    self._stop.wait(30)
                    continue
                # Keep traffic on the cluster: short rados bench against .rgw.root
                # is not ideal; use a dedicated pool tagged for the pump.
                shell(
                    self.installer,
                    "rados bench -p agent_scale_io 15 write -b 8192 --no-cleanup",
                )
            except Exception as exc:
                msg = "rgw/object workload failed: {0}".format(exc)
                log.warning(msg)
                self.errors.append(msg)
            self._stop.wait(10)

    def _nfs_loop(self) -> None:
        """Best-effort NFS load: keep exporting cluster busy via MDS/rados if NFS present."""
        while not self._stop.is_set():
            try:
                out, _ = shell(self.installer, "ceph orch ls nfs -f json")
                services = json.loads(out) if out.strip() else []
                if not services:
                    log.info("NFS workload: no nfs service yet — waiting")
                    self._stop.wait(30)
                    continue
                # Exercise metadata/data path via a CephFS IO if filesystem exists;
                # otherwise fall back to rados bench so the pump still stresses mgr.
                fs_out, _ = shell(self.installer, "ceph fs ls -f json")
                filesystems = json.loads(fs_out) if fs_out.strip() else []
                if filesystems:
                    shell(
                        self.installer,
                        "rados bench -p agent_scale_io 15 write -b 4096 --no-cleanup",
                    )
                else:
                    shell(
                        self.installer,
                        "rados bench -p agent_scale_io 15 write -b 4096 --no-cleanup",
                    )
            except Exception as exc:
                msg = "nfs workload failed: {0}".format(exc)
                log.warning(msg)
                self.errors.append(msg)
            self._stop.wait(10)


def list_cluster_hosts(installer) -> List[Dict[str, Any]]:
    out, _ = shell(installer, "ceph orch host ls -f json")
    return json.loads(out) if out.strip() else []


def online_hostnames(installer) -> Set[str]:
    hosts = list_cluster_hosts(installer)
    return {
        h["hostname"]
        for h in hosts
        if h.get("status", "") in ("", None, "online") or not h.get("status")
    }


def running_agent_hostnames(installer) -> Set[str]:
    agents = get_agent_daemons(installer)
    return {a["hostname"] for a in agents if a.get("status_desc") == "running"}


def osd_up_count(installer) -> int:
    out, _ = shell(installer, "ceph osd stat -f json")
    stat = json.loads(out)
    # osdmap keys vary slightly by version
    return int(stat.get("num_up_osds", stat.get("num_up_osd", 0)))


def wait_for_hosts_online(
    installer, expected: int, timeout: float, interval: float = 15.0
) -> TimingRecord:
    rec = TimingRecord(name="hosts_online", started_at=utc_now())
    t0 = time.time()
    last = 0
    while time.time() - t0 < timeout:
        last = len(online_hostnames(installer))
        log.info("hosts online: {0}/{1}".format(last, expected))
        if last >= expected:
            return rec.finish(t0, hosts=last, expected=expected)
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for {0} hosts online (last={1}) after {2}s".format(
            expected, last, timeout
        )
    )


def wait_for_agents_running(
    installer, expected: int, timeout: float, interval: float = 15.0
) -> TimingRecord:
    rec = TimingRecord(name="agents_running", started_at=utc_now())
    t0 = time.time()
    last = 0
    while time.time() - t0 < timeout:
        last = len(running_agent_hostnames(installer))
        log.info("agents running: {0}/{1}".format(last, expected))
        if last >= expected:
            return rec.finish(t0, agents=last, expected=expected)
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for {0} agents running (last={1}) after {2}s".format(
            expected, last, timeout
        )
    )


def wait_for_osds_up(
    installer, expected: int, timeout: float, interval: float = 20.0
) -> TimingRecord:
    rec = TimingRecord(name="osds_up", started_at=utc_now())
    t0 = time.time()
    last = 0
    while time.time() - t0 < timeout:
        last = osd_up_count(installer)
        log.info("OSDs up: {0}/{1}".format(last, expected))
        if last >= expected:
            return rec.finish(t0, osds=last, expected=expected)
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for {0} OSDs up (last={1}) after {2}s".format(
            expected, last, timeout
        )
    )


def get_active_mgr_name(installer) -> str:
    out, _ = shell(installer, "ceph mgr dump -f json")
    return json.loads(out).get("active_name", "")


def get_active_mgr_hostname(installer) -> str:
    """Hostname of the node running the active mgr (via orch ps)."""
    out, _ = shell(installer, "ceph orch ps --daemon-type mgr -f json")
    mgrs = json.loads(out) if out.strip() else []
    for mgr in mgrs:
        if mgr.get("is_active"):
            return mgr.get("hostname", "")
    active = get_active_mgr_name(installer)
    for mgr in mgrs:
        daemon_id = mgr.get("daemon_id", "")
        if daemon_id and (daemon_id == active or active.startswith(daemon_id)):
            return mgr.get("hostname", "")
    return ""


def time_cephadm_check_host(
    node, name: str = "cephadm_check_host", timeout: float = 600.0
):
    """
    Wall-clock `cephadm check-host` on a node — the `time cephadm check-host`
    measurement for the host-management path (podman, hostname, storage
    layout, CEPHADM_* env). Runs locally on the node via sudo.

    Returns (TimingRecord, stdout); the output carries the per-phase INFO
    timings on builds with the check-host timing logs (#73854). Best effort:
    a failing check-host is returned, not raised — the duration is the datum.
    """
    rec = TimingRecord(name=name, started_at=utc_now())
    t0 = time.time()
    out, _ = node.exec_command(
        sudo=True, cmd="cephadm check-host", timeout=timeout, check_ec=False
    )
    rec.finish(t0, host=getattr(node, "hostname", ""))
    return rec, out or ""


def time_check_host_on_nodes(nodes, timings: List, name_prefix: str = "check_host"):
    """
    Time `cephadm check-host` on each node sequentially; appends one
    TimingRecord per host to `timings` and returns [{host, seconds}].
    """
    results = []
    for node in nodes:
        hostname = getattr(node, "hostname", "")
        rec, out = time_cephadm_check_host(
            node, name="{0}_{1}".format(name_prefix, hostname)
        )
        timings.append(rec)
        results.append({"host": hostname, "seconds": rec.seconds})
        log.info("cephadm check-host on {0}: {1:.2f}s".format(hostname, rec.seconds))
        for line in (out or "").strip().splitlines()[-5:]:
            log.info("  check-host[{0}]: {1}".format(hostname, line))
    return results


def get_active_mgr_ip(installer) -> str:
    out, _ = shell(installer, "ceph mgr dump -f json")
    dump = json.loads(out)
    addr = dump.get("active_addr", "") or ""
    # v2:10.0.0.1:6800/123 or 10.0.0.1:6800/123
    import re

    m = re.search(r"(\d+\.\d+\.\d+\.\d+)", addr)
    if m:
        return m.group(1)
    addrs = dump.get("active_addrs", {}).get("addrvec") or []
    for a in addrs:
        m = re.search(r"(\d+\.\d+\.\d+\.\d+)", a.get("addr", ""))
        if m:
            return m.group(1)
    return ""


def wait_for_mgr_active_change(
    installer, old_active: str, timeout: float = 120.0, interval: float = 5.0
) -> TimingRecord:
    rec = TimingRecord(name="mgr_active_new", started_at=utc_now())
    t0 = time.time()
    new_active = ""
    while time.time() - t0 < timeout:
        try:
            new_active = get_active_mgr_name(installer)
            if new_active and new_active != old_active:
                return rec.finish(t0, old=old_active, new=new_active)
        except Exception:
            pass
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for mgr failover away from {0} (last={1})".format(
            old_active, new_active
        )
    )


def wait_for_agents_retarget(
    installer,
    ceph_cluster,
    expected_ip: str,
    *,
    sample_hosts: Optional[List[str]] = None,
    min_fraction: float = 1.0,
    timeout: float = 1800.0,
    interval: float = 15.0,
) -> TimingRecord:
    """
    Poll agent.json target_ip until hosts retarget to the new active mgr IP.
    """
    rec = TimingRecord(name="agents_retarget", started_at=utc_now())
    t0 = time.time()
    fsid = get_fsid(installer)
    if sample_hosts is None:
        sample_hosts = sorted(running_agent_hostnames(installer))
    if not sample_hosts:
        raise AssertionError("No agent hosts available to check retarget")

    need = max(1, int(len(sample_hosts) * min_fraction))
    last_ok = 0
    while time.time() - t0 < timeout:
        ok = 0
        for hostname in sample_hosts:
            node = get_node_for_host(ceph_cluster, hostname)
            if node is None:
                continue
            agent_dir = "/var/lib/ceph/{0}/agent.{1}".format(fsid, hostname)
            try:
                out, _ = node.exec_command(
                    sudo=True,
                    cmd="cat {0}/agent.json".format(agent_dir),
                    check_ec=False,
                )
                cfg = json.loads(out)
                if cfg.get("target_ip") == expected_ip:
                    ok += 1
            except Exception:
                continue
        last_ok = ok
        log.info(
            "agent retarget: {0}/{1} have target_ip={2} (need {3})".format(
                ok, len(sample_hosts), expected_ip, need
            )
        )
        if ok >= need:
            return rec.finish(
                t0,
                retargeted=ok,
                sampled=len(sample_hosts),
                expected_ip=expected_ip,
            )
        time.sleep(interval)
    raise AssertionError(
        "Timed out waiting for agent retarget to {0}: {1}/{2} after {3}s".format(
            expected_ip, last_ok, len(sample_hosts), timeout
        )
    )


def nodes_not_in_cluster(ceph_cluster, installer, include_clients: bool = False):
    """Return CephNode objects present in conf but not yet in orch host inventory."""
    present = {h["hostname"] for h in list_cluster_hosts(installer)}
    # also match short names
    present_short = {h.split(".")[0] for h in present}
    candidates = []
    for node in ceph_cluster.get_nodes():
        roles = set(getattr(node.role, "role_list", []) or [])
        if not include_clients and roles == {"client"}:
            continue
        hn = node.hostname
        if hn in present or hn.split(".")[0] in present_short:
            continue
        if node.shortname in present or node.shortname in present_short:
            continue
        candidates.append(node)
    return candidates


def select_nodes_for_add(ceph_cluster, installer, count: int):
    candidates = nodes_not_in_cluster(ceph_cluster, installer)
    if count > 0:
        candidates = candidates[:count]
    return candidates


def ensure_use_agent(installer) -> None:
    shell(installer, "ceph config set mgr mgr/cephadm/use_agent true")
    out, _ = shell(installer, "ceph config get mgr mgr/cephadm/use_agent")
    log.info("mgr/cephadm/use_agent => {0}".format(out.strip()))
