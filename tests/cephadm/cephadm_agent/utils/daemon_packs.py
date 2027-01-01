"""Generalized per-daemon monitor packs (HRN-A3 / IBMCEPHQE-27429).

Audit T4: BackgroundMonitor watched only the active mgr, so observability
§5-§7 (MDS, RGW, NFS) had no sampler. This module adds pack-based
sampling that plugs into BackgroundMonitor (``packs=`` kwarg) and runs
in its own runner thread:

    MdsPack         per-rank RSS (ps on the rank's host), rank states via
                    `ceph fs status` (up:resolve is flagged - 22946), MDS
                    slow-op census from health detail, per-rank cache /
                    stray / old_inode counters from `ceph tell mds.X perf
                    dump` (defensive: keys that don't exist on this build
                    are simply absent), and rank-state transition
                    timestamps (the replay-timer evidence for the F-family
                    failover gates).
    RgwPack         per-daemon RSS, GC backlog (`radosgw-admin gc list`,
                    10-min cadence), crash watcher (`ceph crash ls` diff).
    NfsPack         ganesha RSS + thread + FD counts (ps /proc task+fd),
                    grace-event deltas from the ganesha logs (best effort).
    MirrorPack      cephfs-mirror / rbd-mirror daemon RSS; a
                    series-identity watchdog records restarts (pid change)
                    and disappearances - the harness-level half of FM8's
                    reset detection. No-ops when the services aren't
                    deployed (the burst shapes run none).
    HostHygienePack /var/log used-KB trend, journald drop/suppress
                    counts, and a metrics-correctness spot check (the
                    active mgr's :9283 prometheus endpoint - 20055's
                    "available_file_count must not be -1" class).

Every parser is a pure module-level function (unit-tested); every
sampler is failure-tolerant (a missing metric or an ssh hiccup becomes
an "error" field on that sample, never a dead monitor). The monitor's
built-in mgr path is untouched - MgrPack-equivalent behavior lives in
BackgroundMonitor where the TC-B* gates consume it.
"""

from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from cephadm_agent.helpers import get_node_for_host, log, shell
from cephadm_agent.utils.soak_collector import pgrep_safe_pattern


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# pure parsers
# ---------------------------------------------------------------------------


def parse_orch_ps(text: str, daemon_type: str) -> List[Dict[str, Any]]:
    """`ceph orch ps --daemon-type <t> -f json` -> [{daemon_id, hostname}]."""
    try:
        daemons = json.loads(text or "[]")
    except ValueError:
        return []
    out = []
    for d in daemons:
        if str(d.get("daemon_type", "")) != daemon_type:
            continue
        out.append(
            {
                "daemon_id": str(d.get("daemon_id", "")),
                "hostname": str(d.get("hostname", "")),
                "status": str(d.get("status", "")),
            }
        )
    return out


def parse_fs_status(text: str) -> Dict[str, Any]:
    """`ceph fs status -f json` -> {fs, ranks: [{rank, name, state, status}]}.

    Newer builds carry the hosting info under 'mdsmap' with per-rank
    name/state; the rank->hostname join is done against orch ps
    (names match daemon ids or rank numbers).
    """
    try:
        data = json.loads(text or "{}")
    except ValueError:
        return {"fs": "", "ranks": []}
    ranks = []
    for m in data.get("mdsmap", []) or []:
        ranks.append(
            {
                "rank": m.get("rank"),
                "name": str(m.get("name", "")),
                "state": str(m.get("state", "")),
                "status": str(m.get("status", "")),
            }
        )
    return {"fs": data.get("name", ""), "ranks": ranks}


# MDS rank states that must never persist (22946: a rank wedged in
# up:resolve looks "up" to count-based gates)
MDS_BAD_STATES = ("up:resolve", "up:replay", "up:creating", "up:starting", "up:boot")
# states where a rank is in a transition window - entering + leaving
# timestamps are the replay-timer evidence (84505 / 23388)
MDS_TRANSIENT_STATES = (
    "up:resolve",
    "up:replay",
    "up:creating",
    "up:starting",
    "up:boot",
)


def parse_mds_health_census(health_json: Dict[str, Any]) -> Dict[str, int]:
    """Health-detail JSON -> per MDS_* check counts (the slow-op census:
    MDS_SLOW_REQUEST / MDS_SLOW_METADATA_IO episodes per sample)."""
    census: Dict[str, int] = {}
    checks = health_json.get("checks", {}) or {}
    for code, check in checks.items():
        if not str(code).startswith("MDS_"):
            continue
        detail = check.get("detail") or []
        census[str(code)] = len(detail) if detail else 1
    return census


def extract_perf_numbers(perf: Dict[str, Any], key_filter) -> Dict[str, float]:
    """Shallow walk of a perf-dump dict; collect numeric leaves whose dotted
    path matches key_filter(path). Defensive by design: builds differ in
    which counters exist, and an absent counter must never break sampling.
    """
    found: Dict[str, float] = {}

    def walk(obj, prefix):
        if isinstance(obj, dict):
            for k, v in obj.items():
                walk(v, "{0}.{1}".format(prefix, k) if prefix else str(k))
        elif isinstance(obj, (int, float)) and not isinstance(obj, bool):
            if key_filter(prefix):
                found[prefix] = float(obj)

    walk(perf, "")
    return found


def mds_cache_counters(perf: Dict[str, Any]) -> Dict[str, float]:
    """Cache size / LRU / trim-relevant counters from an mds perf dump."""
    return extract_perf_numbers(
        perf,
        lambda p: (p.startswith("mds_cache") or "cache" in p)
        and any(k in p.lower() for k in ("inode", "lru", "bytes", "trim")),
    )


def mds_stray_counters(perf: Dict[str, Any]) -> Dict[str, float]:
    """old_inodes / stray counters (67102 / 12864 series)."""
    return extract_perf_numbers(
        perf,
        lambda p: "stray" in p.lower() or "old_inod" in p.lower(),
    )


def parse_crash_ls(text: str) -> List[Dict[str, Any]]:
    """`ceph crash ls -f json` -> crash entries (newest first per ceph)."""
    try:
        return json.loads(text or "[]")
    except ValueError:
        return []


def diff_new_crashes(
    previous: List[str], entries: List[Dict[str, Any]]
) -> List[Dict[str, Any]]:
    """Crashes not seen in the previous sample (the crash watcher core)."""
    seen = set(previous)
    fresh = []
    for e in entries:
        cid = str(e.get("crash_id", ""))
        if cid and cid not in seen:
            fresh.append(e)
    return fresh


def parse_gc_list(text: str) -> Dict[str, Any]:
    """`radosgw-admin gc list` JSON array -> backlog size stats."""
    try:
        entries = json.loads(text or "[]")
    except ValueError:
        # radosgw-admin prints human text on some failures; treat as absent
        return {"entries": None, "bytes": None, "parse_error": True}
    total = 0
    for e in entries:
        try:
            total += int(e.get("size", 0) or 0)
        except (TypeError, ValueError):
            pass
    return {"entries": len(entries), "bytes": total}


def parse_ps_process(text: str) -> Dict[str, Any]:
    """`ps -p PID -o pid= -o rss= -o %mem= -o %cpu=` output -> fields."""
    line = (text or "").strip().splitlines()
    if not line or line[0].strip() == "none":
        return {"error": "no process"}
    parts = line[0].split()
    if len(parts) < 2:
        return {"error": "unparsable ps output: {0!r}".format(line[0])}
    out: Dict[str, Any] = {"pid": None, "rss_kb": None, "pmem": None, "cpu_pct": None}
    try:
        out["pid"] = int(parts[0])
        out["rss_kb"] = int(parts[1])
    except ValueError:
        return {"error": "unparsable ps output: {0!r}".format(line[0])}
    if len(parts) > 2:
        out["pmem"] = parts[2]
    if len(parts) > 3:
        out["cpu_pct"] = parts[3]
    return out


def parse_host_hygiene(df_text: str, journal_text: str) -> Dict[str, Any]:
    """/var/log df + journald drop counters -> one hygiene sample.

    df -k rows are [filesystem, 1K-blocks, used, available, use%, mount];
    the mount is the last column and used is parts[2].
    """
    used_kb = None
    for line in (df_text or "").splitlines():
        parts = line.split()
        if len(parts) >= 6 and parts[-1] in ("/var/log", "/"):
            try:
                used_kb = int(parts[2])
            except ValueError:
                pass
            if parts[-1] == "/var/log":
                break
    drops = None
    val = (journal_text or "").strip()
    if val.isdigit():
        drops = int(val)
    return {"var_log_used_kb": used_kb, "journald_drops": drops}


def parse_metrics_negatives(metrics_text: str, watch: List[str]) -> Dict[str, Any]:
    """Prometheus text exposition -> count of negative samples and hits on
    the watch list (20055: available_file_count must never be -1)."""
    negative = 0
    hits: Dict[str, float] = {}
    for line in (metrics_text or "").splitlines():
        if line.startswith("#") or not line.strip():
            continue
        parts = line.rsplit(" ", 1)
        if len(parts) != 2:
            continue
        name = parts[0].split("{")[0]
        try:
            value = float(parts[1])
        except ValueError:
            continue
        if value < 0:
            negative += 1
            for w in watch:
                if w in name:
                    hits[name] = value
    return {"negative_samples": negative, "negative_watch_hits": hits}


# ---------------------------------------------------------------------------
# pack plumbing
# ---------------------------------------------------------------------------


class DaemonPack:
    """Base: discover targets, sample each, tolerate every failure."""

    name = "base"
    interval = 30.0

    def __init__(self, installer, ceph_cluster, interval: Optional[float] = None):
        self.installer = installer
        self.ceph_cluster = ceph_cluster
        if interval:
            self.interval = float(interval)
        self.samples: List[Dict[str, Any]] = []
        self.events: List[Dict[str, Any]] = []
        self._lock = threading.Lock()
        self._last_run = 0.0
        self._ceph_error = ""

    # -- fabric helpers ---------------------------------------------------
    def _ceph(self, cmd: str) -> Optional[str]:
        """cephadm-shell CLI -> stdout, or None on failure (the error is
        remembered for run_cycle to record as a sample - a monitor that
        dies mid-soak is worse than a missing observation)."""
        try:
            out, _ = shell(self.installer, cmd)
            return out
        except Exception as exc:
            self._ceph_error = "{0}: {1}".format(cmd.split()[0], exc)
            log.info("{0}: ceph CLI failed: {1}".format(self.name, exc))
            return None

    def _node_for(self, hostname: str):
        return get_node_for_host(self.ceph_cluster, hostname)

    def _record(self, sample: Dict[str, Any]) -> None:
        with self._lock:
            self.samples.append(sample)

    def record_event(self, kind: str, **fields) -> None:
        with self._lock:
            self.events.append({"ts": utc_now(), "kind": kind, **fields})

    # -- overridables -----------------------------------------------------
    def discover(self) -> List[Dict[str, str]]:
        """[{daemon_id, hostname, ...}] every cycle (daemons move)."""
        return []

    def sample_target(self, target: Dict[str, str]) -> Dict[str, Any]:
        """One sample for one target; 'error' key on failure."""
        return {"error": "not implemented"}

    def sample_extras(self) -> None:
        """Cluster-wide pack work (GC backlog, crash watcher, ...)."""

    # -- runner interface ---------------------------------------------------
    def due(self, now: float) -> bool:
        return now - self._last_run >= self.interval

    def run_cycle(self, executor: ThreadPoolExecutor) -> None:
        self._last_run = time.time()
        try:
            targets = self.discover()
        except Exception as exc:
            self._record(
                {"t": time.time(), "error": "discover failed: {0}".format(exc)}
            )
            return
        if self._ceph_error:
            # a dead ceph CLI is a visible sample, not a silent no-op
            self._record(
                {"t": time.time(), "error": "ceph CLI: {0}".format(self._ceph_error)}
            )
            self._ceph_error = ""
        futures = [executor.submit(self._sample_one, t) for t in targets]
        for f in futures:
            try:
                f.result(timeout=120)
            except Exception as exc:
                self._record(
                    {"t": time.time(), "error": "sample failed: {0}".format(exc)}
                )
        try:
            self.sample_extras()
        except Exception as exc:
            self._record({"t": time.time(), "error": "extras failed: {0}".format(exc)})

    def _sample_one(self, target: Dict[str, str]) -> None:
        sample = {"t": time.time(), "ts": utc_now()}
        try:
            sample.update(self.sample_target(target))
        except Exception as exc:
            sample["error"] = str(exc)
            sample["rss_kb"] = None
        sample.setdefault("daemon_id", target.get("daemon_id", ""))
        sample.setdefault("hostname", target.get("hostname", ""))
        self._record(sample)

    def summary(self) -> Dict[str, Any]:
        with self._lock:
            samples = list(self.samples)
            events = list(self.events)
        rss = [s.get("rss_kb") for s in samples if s.get("rss_kb") is not None]
        out: Dict[str, Any] = {
            "pack": self.name,
            "samples": len(samples),
            "errors": sum(1 for s in samples if s.get("error")),
            "events": events,
        }
        if rss:
            out.update(
                rss_kb_min=min(rss),
                rss_kb_max=max(rss),
                rss_kb_first=rss[0],
                rss_kb_last=rss[-1],
            )
        return out


class ProcessPack(DaemonPack):
    """ps-based per-daemon sampling shared by the daemon packs."""

    pgrep_args = "-n -x"
    pgrep_target = ""
    with_threads = False

    PS_CMD = (
        "pid=$(pgrep {pgrep_args} '{pg}' || true); "
        'if [ -n "$pid" ]; then '
        "ps -p $pid -o pid= -o rss= -o %mem= -o %cpu=; "
        "{extra}"
        "else echo none; fi"
    )

    def pgrep_pattern(self, target: Dict[str, str]) -> str:
        """The pgrep pattern for one target.

        Overridable instead of a settable instance attribute: targets are
        sampled concurrently by PackMonitor's thread pool, so a pattern
        that varies per target must be derived from ``target`` here -
        shared instance state would race (last writer wins, and a
        cephfs-mirror sample can record the rbd-mirror process).
        """
        return self.pgrep_target

    def sample_target(self, target: Dict[str, str]) -> Dict[str, Any]:
        hostname = target.get("hostname", "")
        if not hostname:
            return {"error": "no hostname", "rss_kb": None}
        node = self._node_for(hostname)
        if node is None:
            return {"error": "no node for host {0}".format(hostname), "rss_kb": None}
        extra = ""
        if self.with_threads:
            extra = (
                'echo "threads $(ls /proc/$pid/task 2>/dev/null | wc -l) '
                'fds $(ls /proc/$pid/fd 2>/dev/null | wc -l)"; '
            )
        # -f patterns are bracket-escaped: over ssh the remote wrapper's
        # cmdline carries the command, and procps pgrep -n -f would return
        # the just-forked (already dead) substitution subshell on Linux
        # hosts - the same CI-caught lesson as soak_collector
        pattern = self.pgrep_pattern(target)
        if "-f" in self.pgrep_args:
            pattern = pgrep_safe_pattern(pattern)
        cmd = self.PS_CMD.format(pgrep_args=self.pgrep_args, pg=pattern, extra=extra)
        out, _ = node.exec_command(sudo=True, cmd=cmd, timeout=120, check_ec=False)
        fields = parse_ps_process(out or "")
        threads_fds = {}
        for line in (out or "").splitlines():
            parts = line.split()
            # the echo line prints "threads <n> fds <n>" after the ps row
            if len(parts) == 4 and parts[0] == "threads" and parts[2] == "fds":
                try:
                    threads_fds = {"threads": int(parts[1]), "fds": int(parts[3])}
                except ValueError:
                    pass
        fields.update(threads_fds)
        return fields


class MdsPack(ProcessPack):
    """Observability section 5: per-rank RSS, states, cache/stray counters,
    slow-op census, replay-timer transitions."""

    name = "mds"
    pgrep_target = "ceph-mds"
    perf_interval = 60.0

    def __init__(self, installer, ceph_cluster, interval=None, fs_name: str = ""):
        super().__init__(installer, ceph_cluster, interval)
        self.fs_name = fs_name
        self._last_perf = 0.0
        self._rank_states: Dict[str, str] = {}
        self._rank_transitions: List[Dict[str, Any]] = []

    def discover(self) -> List[Dict[str, str]]:
        text = self._ceph("ceph orch ps --daemon-type mds -f json")
        targets = parse_orch_ps(text or "", "mds")
        self._fs_status = parse_fs_status(self._ceph("ceph fs status -f json") or "")
        return targets

    def _watch_rank_states(self) -> None:
        """up:resolve watch + transition timing (replay-timer evidence)."""
        now = time.time()
        for rank in self._fs_status.get("ranks", []):
            key = str(rank.get("rank", rank.get("name", "")))
            state = rank.get("state", "")
            prev = self._rank_states.get(key)
            if prev is None or prev != state:
                self.record_event(
                    "rank_state",
                    rank=key,
                    name=rank.get("name", ""),
                    **{"from": prev or "", "to": state, "t_epoch": now},
                )
                self._rank_states[key] = state
            if state in MDS_BAD_STATES:
                # flagged every cycle while wedged - persistence is visible
                # in the event stream by repetition
                self.record_event("rank_bad_state", rank=key, state=state)

    def _sample_perf(self) -> None:
        """Per-rank cache + stray counters + the slow-op census."""
        health_text = self._ceph("ceph health detail -f json")
        census = {}
        try:
            census = parse_mds_health_census(json.loads(health_text or "{}"))
        except ValueError:
            pass
        if census:
            self._record({"t": time.time(), "ts": utc_now(), "health_census": census})
        for rank in self._fs_status.get("ranks", []):
            name = rank.get("name", "")
            if not name:
                continue
            text = self._ceph("ceph tell {0} perf dump -f json".format(name))
            if not text:
                continue
            try:
                perf = json.loads(text)
            except ValueError:
                continue
            self._record(
                {
                    "t": time.time(),
                    "ts": utc_now(),
                    "daemon_id": name,
                    "cache": mds_cache_counters(perf),
                    "strays": mds_stray_counters(perf),
                }
            )

    def sample_extras(self) -> None:
        self._watch_rank_states()
        if time.time() - self._last_perf >= self.perf_interval:
            self._last_perf = time.time()
            self._sample_perf()

    def summary(self) -> Dict[str, Any]:
        out = super().summary()
        with self._lock:
            out["rank_states"] = dict(self._rank_states)
            out["rank_transitions"] = list(self._rank_transitions)
        bad = [e for e in out["events"] if e["kind"] == "rank_bad_state"]
        out["bad_state_events"] = len(bad)
        return out


class RgwPack(ProcessPack):
    """Observability section 6: per-daemon RSS, GC backlog, crash watcher."""

    name = "rgw"
    pgrep_target = "radosgw"
    gc_interval = 600.0

    def __init__(self, installer, ceph_cluster, interval=None, gc_interval=None):
        super().__init__(installer, ceph_cluster, interval)
        self._last_gc = 0.0
        self._crash_ids: List[str] = []
        self._first_crash_sample = True

    def discover(self) -> List[Dict[str, str]]:
        text = self._ceph("ceph orch ps --daemon-type rgw -f json")
        return parse_orch_ps(text or "", "rgw")

    def _sample_gc(self) -> None:
        # --max-items bounds the listing cost; the count is the signal
        out = self._ceph("radosgw-admin gc list --max-items=4096")
        if out is None:
            return
        stats = parse_gc_list(out)
        self._record({"t": time.time(), "ts": utc_now(), "gc": stats})

    def _sample_crashes(self) -> None:
        text = self._ceph("ceph crash ls -f json")
        entries = parse_crash_ls(text or "")
        fresh = diff_new_crashes(self._crash_ids, entries)
        if fresh and not self._first_crash_sample:
            for e in fresh:
                self.record_event(
                    "crash",
                    entity=e.get("entity", ""),
                    crash_id=e.get("crash_id", ""),
                    ts=e.get("timestamp", ""),
                )
        self._crash_ids = [str(e.get("crash_id", "")) for e in entries]
        self._first_crash_sample = False

    def sample_extras(self) -> None:
        self._sample_crashes()
        if time.time() - self._last_gc >= self.gc_interval:
            self._last_gc = time.time()
            self._sample_gc()


class NfsPack(ProcessPack):
    """Observability section 7: ganesha RSS + threads + FDs, grace events."""

    name = "nfs"
    pgrep_args = "-n -f"
    pgrep_target = "ganesha"
    with_threads = True
    grace_interval = 60.0

    def __init__(self, installer, ceph_cluster, interval=None):
        super().__init__(installer, ceph_cluster, interval)
        self._grace_counts: Dict[str, int] = {}
        self._last_grace = 0.0

    def discover(self) -> List[Dict[str, str]]:
        text = self._ceph("ceph orch ps --daemon-type nfs -f json")
        return parse_orch_ps(text or "", "nfs")

    def _sample_grace(self, targets) -> None:
        """Grace-event deltas from the ganesha logs on each nfs host.

        Best effort by design: the log path depends on the deployment;
        a missing log records nothing (absence is not silence about
        grace - the state table is A5's prometheus job).
        """
        for target in targets:
            hostname = target.get("hostname", "")
            node = self._node_for(hostname) if hostname else None
            if node is None:
                continue
            out, _ = node.exec_command(
                sudo=True,
                cmd=(
                    "grep -h -c 'grace' /var/log/ceph/*ganesha*.log "
                    "2>/dev/null | awk '{s+=$1} END {print s+0}'"
                ),
                timeout=120,
                check_ec=False,
            )
            val = (out or "").strip()
            if not val.isdigit():
                continue
            count = int(val)
            prev = self._grace_counts.get(hostname)
            if prev is not None and count > prev:
                self.record_event(
                    "grace_activity", hostname=hostname, delta=count - prev
                )
            self._grace_counts[hostname] = count

    def sample_extras(self) -> None:
        if time.time() - self._last_grace >= self.grace_interval:
            self._last_grace = time.time()
            self._sample_grace(self.discover())


class MirrorPack(ProcessPack):
    """A3.5: cephfs-mirror / rbd-mirror RSS + the series-identity watchdog."""

    name = "mirror"
    # -f patterns: daemon ids are prefixes of the process cmdline, not the
    # exact -x name (rbd-mirror.node10 -> "rbd-mirror", <fs>.mirror.* ->
    # "<fs>")
    pgrep_args = "-n -f"
    MIRROR_TYPES = ("cephfs-mirror", "rbd-mirror")

    def __init__(self, installer, ceph_cluster, interval=None):
        super().__init__(installer, ceph_cluster, interval)
        self._pids: Dict[str, Optional[int]] = {}

    def discover(self) -> List[Dict[str, str]]:
        targets: List[Dict[str, str]] = []
        for daemon_type in self.MIRROR_TYPES:
            text = self._ceph(
                "ceph orch ps --daemon-type {0} -f json".format(daemon_type)
            )
            targets.extend(parse_orch_ps(text or "", daemon_type))
        return targets

    def pgrep_pattern(self, target: Dict[str, str]) -> str:
        # per-target, never instance state: PackMonitor samples cephfs-
        # mirror and rbd-mirror targets concurrently
        return str(target.get("daemon_id", "")).split(".")[0] or "rbd-mirror"

    def sample_target(self, target: Dict[str, str]) -> Dict[str, Any]:
        fields = super().sample_target(target)
        # series-identity watchdog (FM8's harness half): a pid change or a
        # vanished daemon means the series identity reset - record it, the
        # gate consumers decide whether that is expected
        key = "{0}@{1}".format(target.get("daemon_id", ""), target.get("hostname", ""))
        pid = fields.get("pid")
        prev = self._pids.get(key, False)
        if prev is not False and prev != pid:
            self.record_event("series_reset", daemon=key, **{"from": prev, "to": pid})
        self._pids[key] = pid
        return fields


class HostHygienePack(DaemonPack):
    """A3.6: /var/log growth, journald drops, metrics-correctness spot."""

    name = "host_hygiene"
    interval = 300.0
    METRICS_WATCH = ("available_file_count",)

    def __init__(self, installer, ceph_cluster, interval=None, hosts=None):
        super().__init__(installer, ceph_cluster, interval)
        self._hosts = list(hosts or [])

    def discover(self) -> List[Dict[str, str]]:
        return [{"daemon_id": "hygiene", "hostname": h} for h in self._hosts if h]

    def sample_target(self, target: Dict[str, str]) -> Dict[str, Any]:
        hostname = target.get("hostname", "")
        node = self._node_for(hostname) if hostname else None
        if node is None:
            return {"error": "no node for host {0}".format(hostname), "rss_kb": None}
        df_out, _ = node.exec_command(
            sudo=True,
            cmd="df -k /var/log | tail -1",
            timeout=120,
            check_ec=False,
        )
        journal_out, _ = node.exec_command(
            sudo=True,
            cmd=(
                "journalctl -q --no-pager --since=-{0:.0f}s -p warning "
                "2>/dev/null | grep -c -Ei 'dropped|suppressed' || true"
            ).format(self.interval * 2),
            timeout=120,
            check_ec=False,
        )
        hygiene = parse_host_hygiene(df_out or "", journal_out or "")
        hygiene["rss_kb"] = None
        return hygiene

    def sample_extras(self) -> None:
        """Metrics-correctness spot check on the active mgr's prometheus."""
        text = self._ceph("ceph mgr dump -f json")
        if not text:
            return
        try:
            active = json.loads(text).get("active_name", "")
        except ValueError:
            return
        if not active:
            return
        mgr_ps = parse_orch_ps(
            self._ceph("ceph orch ps --daemon-type mgr -f json") or "", "mgr"
        )
        hostname = ""
        for m in mgr_ps:
            if m["daemon_id"] == active:
                hostname = m["hostname"]
                break
        node = self._node_for(hostname) if hostname else None
        if node is None:
            return
        out, _ = node.exec_command(
            sudo=True,
            cmd=(
                "curl -s --max-time 30 http://localhost:9283/metrics 2>/dev/null "
                "| head -c 4000000"
            ),
            timeout=60,
            check_ec=False,
        )
        if not out:
            return
        metrics = parse_metrics_negatives(out, self.METRICS_WATCH)
        self._record({"t": time.time(), "ts": utc_now(), "metrics": metrics})


class PackMonitor:
    """Runner thread for a list of packs; one thread pool for all targets."""

    def __init__(self, packs: List[DaemonPack], max_workers: int = 8):
        self.packs = packs
        self._stop = threading.Event()
        self._executor = ThreadPoolExecutor(max_workers=max_workers)
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        if not self.packs:
            return
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="daemon-pack-monitor", daemon=True
        )
        self._thread.start()
        log.info(
            "PackMonitor started: {0}".format(
                ["{0}/{1:.0f}s".format(p.name, p.interval) for p in self.packs]
            )
        )

    def stop(self, timeout: float = 30.0) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        log.info(
            "PackMonitor stopped: {0}".format(
                {p.name: p.summary().get("samples", 0) for p in self.packs}
            )
        )

    def _run(self) -> None:
        while not self._stop.is_set():
            now = time.time()
            for pack in self.packs:
                if pack.due(now):
                    pack.run_cycle(self._executor)
            self._stop.wait(5.0)

    def summaries(self) -> Dict[str, Any]:
        return {p.name: p.summary() for p in self.packs}


def build_monitor_packs(
    ceph_cluster, installer, scale: Dict[str, Any]
) -> List[DaemonPack]:
    """Factory keyed by scale.monitor_packs (list of pack names).

    Suites opt in explicitly (absent key -> no packs -> existing suites
    unchanged):
        monitor_packs: [mds, rgw, nfs, mirror, hygiene]
    """
    wanted = list(scale.get("monitor_packs") or [])
    packs: List[DaemonPack] = []
    for name in wanted:
        if name == "mds":
            packs.append(
                MdsPack(
                    installer,
                    ceph_cluster,
                    interval=scale.get("mds_poll_sec", 30),
                    fs_name=scale.get("fs_name", ""),
                )
            )
        elif name == "rgw":
            packs.append(
                RgwPack(
                    installer,
                    ceph_cluster,
                    interval=scale.get("rgw_poll_sec", 30),
                    gc_interval=scale.get("rgw_gc_interval_sec", 600),
                )
            )
        elif name == "nfs":
            packs.append(
                NfsPack(installer, ceph_cluster, interval=scale.get("nfs_poll_sec", 60))
            )
        elif name == "mirror":
            packs.append(
                MirrorPack(
                    installer, ceph_cluster, interval=scale.get("mirror_poll_sec", 60)
                )
            )
        elif name == "hygiene":
            # default: the installer host itself (bounded SSH cost); the
            # suite can list more via hygiene_hosts
            hosts = scale.get("hygiene_hosts") or [getattr(installer, "hostname", "")]
            packs.append(
                HostHygienePack(
                    installer,
                    ceph_cluster,
                    interval=scale.get("hygiene_poll_sec", 300),
                    hosts=hosts,
                )
            )
        else:
            log.warning("unknown monitor pack {0!r}; skipping".format(name))
    return packs
