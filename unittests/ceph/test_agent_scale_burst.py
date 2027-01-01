"""Pure-logic tests for the cephadm agent single-burst scale suites.

Covers the pieces of cephadm_agent/utils/scale_burst_ops.py and
client_io_worker.py that run without a cluster: role->label mapping and the
burst host spec, the deterministic half-RGW/half-NFS client allocation with
zone-pinned NFS clusters, config merging, and the client worker's
fill -> steady -> stop state machine (NFS transport against a temp dir).
"""

import json
import os
import subprocess
import sys
import tempfile
import time

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent.utils import client_io_worker  # noqa: E402
from cephadm_agent.utils.scale_burst_ops import retarget_sample_hosts  # noqa: E402
from cephadm_agent.utils.scale_burst_ops import (  # noqa: E402
    allocate_clients,
    build_burst_host_spec,
    cluster_nodes,
    host_labels_for,
    merge_burst_cfg,
    nfs_cluster_zone,
    staged_initial_nodes,
    summarize_agent_stats,
    zone_of,
)
from cephadm_agent.utils.scale_helpers import (  # noqa: E402
    BackgroundMonitor,
    MgrRssSample,
    time_cephadm_check_host,
    time_check_host_on_nodes,
)


class FakeVMNode:
    def __init__(self, location):
        self.location = location


class FakeNode:
    def __init__(self, hostname, roles, zone):
        self.hostname = hostname
        self.shortname = hostname
        self.role = type("Roles", (), {"role_list": roles})()
        self.vm_node = FakeVMNode(zone)
        self.ip_address = "10.1.2.3"


class FakeCluster:
    def __init__(self, nodes):
        self._nodes = nodes

    def get_nodes(self, role=None):
        return self._nodes


def make_clients(n=30, zones=("zone-1", "zone-2", "zone-3")):
    return [
        FakeNode("client-{0:02d}".format(i), ["client"], zones[i % len(zones)])
        for i in range(n)
    ]


def test_zone_of_and_labels():
    node = FakeNode("n1", ["mds", "nfs", "node-exporter", "crash"], "zone-2")
    assert zone_of(node) == "zone-2"
    assert host_labels_for(node) == ["mds", "nfs", "zone-2"]
    admin = FakeNode("n1", ["_admin", "installer", "mon", "mgr"], "zone-1")
    assert host_labels_for(admin) == ["mon", "mgr", "zone-1"]
    plain = FakeNode("n2", ["osd"], "")
    assert host_labels_for(plain) == ["osd"]


def test_burst_host_spec_single_doc_per_node():
    nodes = [
        FakeNode("node1", ["mon", "mgr"], "zone-1"),
        FakeNode("node2", ["osd"], "zone-1"),
    ]
    spec = build_burst_host_spec(nodes)
    docs = [d for d in spec.split("---") if d.strip()]
    assert len(docs) == 2
    assert "hostname: node1" in docs[0] and "addr: 10.1.2.3" in docs[0]
    assert "- mon" in docs[0] and "- zone-1" in docs[0]
    assert "- osd" in docs[1]
    assert spec.startswith("---\n")


def test_merge_burst_cfg_defaults_and_override():
    cfg = merge_burst_cfg({})
    assert cfg["expected_hosts"] == 249
    assert cfg["mds_max_active"] == cfg["mds_count"] // 2
    assert cfg["read_ratio"] == 0.7
    assert cfg["fill_target_raw_percent"] == 20.0
    cfg = merge_burst_cfg({"scale": {"expected_hosts": 414, "expected_osds": 2400}})
    assert cfg["expected_hosts"] == 414 and cfg["expected_osds"] == 2400
    assert cfg["rgw_count"] == 45  # untouched default


def test_nfs_cluster_zone_round_robin():
    scale = merge_burst_cfg({})
    assert [nfs_cluster_zone(scale, i) for i in range(5)] == [
        "zone-1",
        "zone-2",
        "zone-3",
        "zone-1",
        "zone-2",
    ]


def test_allocate_clients_half_rgW_half_nfs_per_zone():
    scale = merge_burst_cfg({})
    cluster = FakeCluster(make_clients(30))
    first = allocate_clients(cluster, scale)
    assert len(first) == 30

    per_zone = {}
    for a in first:
        key = (a["zone"], a["transport"])
        per_zone[key] = per_zone.get(key, 0) + 1
    # 10 clients per zone -> 5 rgw + 5 nfs in each
    assert per_zone == {
        ("zone-1", "rgw"): 5,
        ("zone-1", "nfs"): 5,
        ("zone-2", "rgw"): 5,
        ("zone-2", "nfs"): 5,
        ("zone-3", "rgw"): 5,
        ("zone-3", "nfs"): 5,
    }

    # nfs clients only mount clusters pinned to their own zone
    for a in first:
        if a["transport"] != "nfs":
            continue
        assert nfs_cluster_zone(scale, a["nfs_cluster_idx"]) == a["zone"]

    # deterministic — TC-B3 and TC-B4 must derive the same allocation
    assert allocate_clients(cluster, scale) == first


def test_allocate_clients_unzoned_conf_falls_back():
    scale = merge_burst_cfg({})
    cluster = FakeCluster(make_clients(4, zones=("", "", "", "")))
    assigned = allocate_clients(cluster, scale)
    assert len(assigned) == 4
    assert sum(1 for a in assigned if a["transport"] == "rgw") == 2


def _run_worker(cfg, mode_sequence):
    """Drive client_io_worker.py as a subprocess; returns final stats."""
    base = tempfile.mkdtemp(prefix="burst-worker-test-")
    cfg = dict(
        cfg,
        mode_file=os.path.join(base, "mode.json"),
        stats_file=os.path.join(base, "stats.json"),
    )
    with open(os.path.join(base, "worker.json"), "w") as fh:
        json.dump(cfg, fh)
    with open(cfg["mode_file"], "w") as fh:
        fh.write(cfg.get("mode", "fill"))

    worker = os.path.join(
        REPO, "tests", "cephadm", "cephadm_agent", "utils", "client_io_worker.py"
    )
    proc = subprocess.Popen(
        [sys.executable, worker, "--config", os.path.join(base, "worker.json")],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        for mode, min_ops in mode_sequence:
            with open(cfg["mode_file"], "w") as fh:
                fh.write(mode)
            deadline = time.time() + 60
            while time.time() < deadline:
                stats = _read_stats(cfg["stats_file"])
                ops = (
                    stats.get("steady_ops_read", 0)
                    + stats.get("steady_ops_write", 0)
                    + stats.get("fill_ops_write", 0)
                )
                if ops >= min_ops and stats.get("mode") == mode.split()[0]:
                    break
                time.sleep(0.2)
        with open(cfg["mode_file"], "w") as fh:
            fh.write("stop")
        proc.wait(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()
    return _read_stats(cfg["stats_file"])


def _read_stats(path):
    try:
        with open(path) as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return {}


def _spawn_worker(cfg):
    """Popen a worker with mode/stats paths wired in; returns (proc, cfg)."""
    base = tempfile.mkdtemp(prefix="burst-worker-test-")
    cfg = dict(
        cfg,
        mode_file=os.path.join(base, "mode.json"),
        stats_file=os.path.join(base, "stats.json"),
    )
    with open(os.path.join(base, "worker.json"), "w") as fh:
        json.dump(cfg, fh)
    with open(cfg["mode_file"], "w") as fh:
        fh.write(cfg.get("mode", "fill"))
    worker = os.path.join(
        REPO, "tests", "cephadm", "cephadm_agent", "utils", "client_io_worker.py"
    )
    proc = subprocess.Popen(
        [sys.executable, worker, "--config", os.path.join(base, "worker.json")],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return proc, cfg


def _wait_for_stats(cfg, predicate, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        stats = _read_stats(cfg["stats_file"])
        if predicate(stats):
            return stats
        time.sleep(0.2)
    raise AssertionError("worker phase timed out")


def _stop_worker(proc, cfg):
    with open(cfg["mode_file"], "w") as fh:
        fh.write("stop")
    proc.wait(timeout=60)


def test_client_io_worker_hot_object_mode():
    """A1.3: shared_read_target is provisioned at init and every steady
    read hits it (G6's same-large-object amplification), independent of
    the local object index."""
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    proc, cfg = _spawn_worker(
        {
            "transport": "nfs",
            "dir": workdir,
            "mode": "steady",
            "read_ratio": 0.8,
            "object_size": 4096,
            "stats_interval": 0.2,
            "start_jitter_max": 0,
            "index_cap": 100,
            "shared_read_target": "hot-blob",
            "shared_read_size": 65536,
        }
    )
    try:
        _wait_for_stats(cfg, lambda s: s.get("steady_ops_read_hot", 0) >= 30)
        _stop_worker(proc, cfg)
    finally:
        if proc.poll() is None:
            proc.kill()
    stats = _read_stats(cfg["stats_file"])
    assert stats["errors"] == 0, stats.get("last_error")
    assert stats["shared_read_target"] == "hot-blob"
    assert stats["shared_read_target_provisioned"] is True
    assert stats["steady_ops_read_hot"] == stats["steady_ops_read"] >= 30
    assert os.path.exists(os.path.join(workdir, "hot-blob"))
    assert stats["steady_bytes_read"] == stats["steady_ops_read"] * 65536
    assert stats["latency"]["read"]["n"] >= stats["steady_ops_read"]


def test_client_io_worker_listing_mode():
    """A1.4: steady list=1.0 turns every iteration into a prefix-filtered
    streaming listing timed under the 'list' op type; read/write ops stop."""
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    proc, cfg = _spawn_worker(
        {
            "transport": "nfs",
            "dir": workdir,
            "mode": "fill",
            "read_ratio": 0.5,
            "object_size": 4096,
            "fill_bytes_limit": 3 * 4096,
            "stats_interval": 0.2,
            "start_jitter_max": 0,
            "index_cap": 100,
        }
    )
    try:
        _wait_for_stats(cfg, lambda s: s.get("fill_ops_write") == 3)
        with open(cfg["mode_file"], "w") as fh:
            fh.write("steady list=1.0")
        stats = _wait_for_stats(cfg, lambda s: s.get("steady_ops_list", 0) >= 20)
        assert stats["last_list_entries"] == 3
        _stop_worker(proc, cfg)
    finally:
        if proc.poll() is None:
            proc.kill()
    stats = _read_stats(cfg["stats_file"])
    assert stats["errors"] == 0, stats.get("last_error")
    assert stats["list_ratio"] == 1.0
    assert stats["steady_ops_list"] >= 20
    assert stats["steady_list_entries"] == stats["steady_ops_list"] * 3
    assert stats["latency"]["list"]["n"] >= stats["steady_ops_list"]
    assert stats["steady_ops_read"] == 0
    assert stats["steady_ops_write"] == 0


def test_client_io_worker_burst_duty_cycle():
    """A1.7: steady burst=<on>/<off> runs ops for the on-window then
    idles - with off=1000 s the op counters freeze after the first
    on-window and stay frozen."""
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    proc, cfg = _spawn_worker(
        {
            "transport": "nfs",
            "dir": workdir,
            "mode": "steady",
            "read_ratio": 0.5,
            "object_size": 4096,
            "stats_interval": 0.2,
            "start_jitter_max": 0,
            "index_cap": 100,
        }
    )
    try:
        # plain steady first so the read mix has a live index
        with open(cfg["mode_file"], "w") as fh:
            fh.write("steady")
        _wait_for_stats(cfg, lambda s: s.get("steady_ops_write", 0) >= 20)
        # 1 s burst then effectively-forever idle
        with open(cfg["mode_file"], "w") as fh:
            fh.write("steady burst=1/1000")
        _wait_for_stats(cfg, lambda s: s.get("burst_on_s") == 1.0)
        time.sleep(2.5)  # the <=1.2 s on-window ends; the off-window freezes ops
        frozen = _read_stats(cfg["stats_file"])
        ops_frozen = (
            frozen["steady_ops_read"]
            + frozen["steady_ops_write"]
            + frozen["steady_ops_delete"]
        )
        time.sleep(1.5)
        stats = _read_stats(cfg["stats_file"])
        ops_now = (
            stats["steady_ops_read"]
            + stats["steady_ops_write"]
            + stats["steady_ops_delete"]
        )
        assert ops_now == ops_frozen
        assert stats["burst_on_s"] == 1.0 and stats["burst_off_s"] == 1000.0
        _stop_worker(proc, cfg)
    finally:
        if proc.poll() is None:
            proc.kill()
    stats = _read_stats(cfg["stats_file"])
    assert stats["errors"] == 0, stats.get("last_error")


def test_transport_pin_gate():
    """A1.8/T9: perf-ladder configs refuse the rados fallback at deploy
    time; the stats-side gate reports it for post-run checks."""
    from cephadm_agent.utils.scale_burst_ops import (
        check_transport_pinned,
        transport_gate_from_stats,
    )

    # non-ladder configs are never gated
    check_transport_pinned({"transport": "rados"})
    check_transport_pinned({"transport": "s3", "perf_ladder": True})
    check_transport_pinned({"transport": "nfs", "perf_ladder": True})
    with pytest.raises(RuntimeError):
        check_transport_pinned({"transport": "rados", "perf_ladder": True})
    assert transport_gate_from_stats({"transport": "rados"}) is not None
    assert transport_gate_from_stats({"transport": "s3"}) is None
    assert transport_gate_from_stats({}) is None


def test_client_io_worker_state_machine():
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    stats = _run_worker(
        {
            "transport": "nfs",
            "dir": workdir,
            "mode": "fill",
            "read_ratio": 0.7,
            "object_size": 4096,
            "fill_bytes_limit": 3 * 4096,
            "stats_interval": 0.2,
            "start_jitter_max": 0,
            "index_cap": 100,
        },
        [("fill", 3), ("steady", 150)],
    )
    assert stats["errors"] == 0, stats.get("last_error")
    assert stats["fill_ops_write"] == 3
    assert stats["fill_bytes_written"] == 3 * 4096
    ops = stats["steady_ops_read"] + stats["steady_ops_write"]
    assert ops >= 150
    # 70/30 mix over >=150 ops should stay well inside 0.7 +/- 0.2
    ratio = stats["steady_ops_read"] / ops
    assert 0.5 < ratio < 0.9, ratio
    assert stats["mode"] == "stop"
    assert len(os.listdir(workdir)) >= 3
    # stats v2: latency + error-taxonomy blocks ride along on every flush
    assert stats["version"] == 2
    latency = stats["latency"]
    assert latency["bucket_ms"] == client_io_worker.LATENCY_BUCKETS_MS
    assert latency["write"]["n"] == (
        stats["fill_ops_write"] + stats["steady_ops_write"]
    ), latency["write"]
    assert latency["write"]["p50"] > 0
    assert latency["read"]["n"] == stats["steady_ops_read"], latency["read"]
    for op in client_io_worker.OP_TYPES:
        block = latency[op]
        assert sum(block["bucket_counts"]) == block["n"]
        assert len(block["bucket_counts"]) == len(latency["bucket_ms"]) + 1
    error_stats = stats["error_stats"]
    assert error_stats["total"] == stats["errors"] == 0
    assert sum(error_stats["classes"].values()) == 0
    assert error_stats["recent"] == []
    # default concurrency keeps the serial op-ordering guarantees
    assert stats["concurrency"] == 1


def test_client_io_worker_concurrency():
    """concurrency=4: same state machine, ops from 4 op threads.

    The fill limit may overshoot by up to one object per thread (documented
    semantics), steady mixes read/write across threads, and the accounting
    invariants (errors=0, byte counts, latency n >= successful ops) hold.
    """
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    stats = _run_worker(
        {
            "transport": "nfs",
            "dir": workdir,
            "mode": "fill",
            "read_ratio": 0.7,
            "object_size": 4096,
            "fill_bytes_limit": 8 * 4096,
            "stats_interval": 0.2,
            "start_jitter_max": 0,
            "index_cap": 100,
            "concurrency": 4,
        },
        # cumulative thresholds: 8 fill + >=204 steady ops
        [("fill", 8), ("steady", 212)],
    )
    assert stats["errors"] == 0, stats.get("last_error")
    assert stats["concurrency"] == 4
    assert 8 <= stats["fill_ops_write"] <= 12, stats["fill_ops_write"]
    assert stats["fill_bytes_written"] == stats["fill_ops_write"] * 4096
    ops = stats["steady_ops_read"] + stats["steady_ops_write"]
    assert ops >= 200
    assert stats["mode"] == "stop"
    # latency: every attempt timed (n can exceed the success counters)
    latency = stats["latency"]
    assert latency["write"]["n"] >= stats["fill_ops_write"] + stats["steady_ops_write"]
    assert latency["read"]["n"] >= stats["steady_ops_read"]
    assert latency["write"]["p50"] > 0
    for op in client_io_worker.OP_TYPES:
        block = latency[op]
        assert sum(block["bucket_counts"]) == block["n"]


def test_summarize_agent_stats_deltas():
    """First/last summary over the real agent-stats snapshot schema."""
    first = {
        "mgr": "mgr.a",
        "since": "2026-12-06T00:00:00",
        "reports": {
            "total": 1000,
            "unique_hosts": 249,
            "bad_metadata": 0,
            "handler_errors": 0,
            "stale_dropped": 2,
            "clock_skew_samples": 0,
        },
        "pacing": {"avg_concurrency": 8, "refresh_rate": 76},
        "request_latency": {"count": 1000, "avg_ms": 12.5, "p99_bucket_upper_ms": 50},
        "persistence": {
            "agent_request": {
                "host": {"count": 10, "total_ms": 5, "skipped": 100},
                "devices": {"count": 10, "total_ms": 5, "skipped": 200},
            },
            "background": {"misc": {"count": 1, "total_ms": 1, "skipped": 3}},
        },
        "http_pool": {"queue_current": 0, "queue_max_observed": 4, "idle_min": 2},
        "ack_fanout": {
            "events": 5,
            "max_hosts": 249,
            "config_push_events": 2,
            "config_push_hosts_total": 498,
        },
    }
    last = json.loads(json.dumps(first))  # same shape, bumped counters
    last["reports"].update(
        total=2500,
        unique_hosts=249,
        bad_metadata=1,
        handler_errors=2,
        stale_dropped=9,
        clock_skew_samples=4,
    )
    last["persistence"]["agent_request"]["devices"]["skipped"] = 700
    last["http_pool"]["queue_max_observed"] = 17
    last["ack_fanout"]["config_push_events"] = 3
    last["request_latency"]["avg_ms"] = 15.0

    summary = summarize_agent_stats(first, last)
    assert summary["available"] is True
    assert summary["mgr"] == "mgr.a"
    assert summary["reports_delta"] == 1500
    assert summary["unique_hosts"] == 249
    assert summary["bad_metadata_delta"] == 1
    assert summary["handler_errors_delta"] == 2
    assert summary["stale_dropped_delta"] == 7
    assert summary["http_pool_queue_max_observed"] == 17
    assert summary["config_push_events"] == 3
    # skipped counters are summed across store categories per scope
    assert summary["persistence_skipped_agent_request"] == 100 + 700
    assert summary["persistence_skipped_background"] == 3
    assert summary["pacing"] == {"avg_concurrency": 8, "refresh_rate": 76}


def test_summarize_agent_stats_unavailable():
    assert summarize_agent_stats({}, {}) == {"available": False}
    assert summarize_agent_stats({"mgr": "x"}, {}) == {"available": False}


def _monitor_with_samples(samples, **kwargs):
    """BackgroundMonitor with recorded RSS samples and spike capture armed."""
    monitor = BackgroundMonitor(
        None,
        None,
        spike_threshold_pct=kwargs.pop("spike_threshold_pct", 20.0),
        spike_min_samples=kwargs.pop("spike_min_samples", 5),
        **kwargs,
    )
    for i, rss in enumerate(samples):
        monitor.rss_samples.append(
            MgrRssSample(
                ts="t{0}".format(i),
                active_mgr="mgr.a",
                hostname="mgrhost",
                rss_kb=rss,
            )
        )
    return monitor


def test_mgr_rss_spike_detection():
    # the current sample is already recorded; earlier ones are the baseline
    # steady samples then a +55% jump -> spike
    monitor = _monitor_with_samples([100, 102, 101, 100, 103, 155])
    assert monitor._spike_detected(155) is True
    # within threshold -> no spike
    assert monitor._spike_detected(118) is False
    # not enough samples yet -> no spike even at +200%
    few = _monitor_with_samples([100, 101, 300])
    assert few._spike_detected(300) is False
    # threshold 0 disables detection
    off = _monitor_with_samples([100, 100, 100, 100, 100, 1000], spike_threshold_pct=0)
    assert off._spike_detected(1000) is False
    # baseline is the lowest earlier sample, not the first
    dipped = _monitor_with_samples([120, 100, 101, 100, 103, 121])
    assert dipped._spike_detected(121) is True  # 121 >= min(prior)=100 * 1.2


def test_mgr_rss_spike_capture_guards(monkeypatch):
    fired = []

    def fake_capture(self, node, hostname, rss_kb, baseline_kb):
        fired.append((hostname, rss_kb, baseline_kb))

    monkeypatch.setattr(BackgroundMonitor, "_capture_pyspy", fake_capture)
    node = type("N", (), {"hostname": "mgrhost"})()

    monitor = _monitor_with_samples(
        [100, 100, 100, 100, 100, 150], spike_max_captures=2
    )
    # spike fires a capture
    monitor._maybe_capture_spike(node, "mgrhost", 150)
    assert fired == [("mgrhost", 150, 100)]
    # cooldown suppresses an immediate second capture
    monitor._maybe_capture_spike(node, "mgrhost", 160)
    assert len(fired) == 1
    # after the cooldown, budget allows another one
    monitor._last_spike_capture_ts = 0.0
    monitor._maybe_capture_spike(node, "mgrhost", 170)
    assert len(fired) == 2
    # max-captures budget exhausted -> no more
    monitor._last_spike_capture_ts = 0.0
    monitor._maybe_capture_spike(node, "mgrhost", 180)
    assert len(fired) == 2
    # non-spike RSS never fires
    quiet = _monitor_with_samples([100, 100, 100, 100, 100, 105])
    quiet._maybe_capture_spike(node, "mgrhost", 105)
    assert len(fired) == 2


def test_time_cephadm_check_host():
    """`time cephadm check-host` wrapper: wall-clock + host in the record."""

    class CheckHostNode:
        hostname = "mgrhost-1"

        def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
            assert cmd == "cephadm check-host"
            assert sudo is True
            return "cephadm checks PASSED", ""

    rec, out = time_cephadm_check_host(CheckHostNode())
    assert out == "cephadm checks PASSED"
    assert rec.meta["host"] == "mgrhost-1"
    assert rec.seconds >= 0.0

    timings = []
    results = time_check_host_on_nodes([CheckHostNode()], timings, "tcX_check_host")
    assert results == [{"host": "mgrhost-1", "seconds": results[0]["seconds"]}]
    assert len(timings) == 1
    assert timings[0].name == "tcX_check_host_mgrhost-1"


def test_retarget_sample_hosts_zone_spread():
    """Sample spreads retarget_sample_limit across zones, topping up."""
    scale = {"zones": ["zone-1", "zone-2", "zone-3"], "retarget_sample_limit": 6}
    agents = []
    nodes = []
    for i in range(30):
        zone = "zone-{0}".format(i % 3 + 1)
        hostname = "agent-{0:02d}".format(i)
        agents.append(hostname)
        nodes.append(FakeNode(hostname, ["osd"], zone))

    class AgentCluster:
        def get_nodes(self):
            return nodes

    class AgentInstaller:
        pass

    # running_agent_hostnames hits the cluster via shell; patch it out by
    # building the sample from a stubbed module function
    import cephadm_agent.utils.scale_burst_ops as ops

    original = ops.running_agent_hostnames
    try:
        ops.running_agent_hostnames = lambda installer: set(agents)
        sample = retarget_sample_hosts(AgentCluster(), AgentInstaller(), scale)
    finally:
        ops.running_agent_hostnames = original

    assert len(sample) == 6
    zones = [zone_of(n) for n in nodes if n.hostname in sample]
    assert set(zones) == {"zone-1", "zone-2", "zone-3"}
    assert len(set(sample)) == 6
    # limit 0 or >= fleet -> all agents
    for limit in (0, 30, 100):
        scale_all = dict(scale, retarget_sample_limit=limit)
        try:
            ops.running_agent_hostnames = lambda installer: set(agents)
            assert retarget_sample_hosts(
                AgentCluster(), AgentInstaller(), scale_all
            ) == sorted(agents)
        finally:
            ops.running_agent_hostnames = original


def test_client_io_worker_read_mode_falls_back():
    """A mode file with garbage keeps the previous mode (no crash)."""
    base = tempfile.mkdtemp(prefix="burst-worker-test-")
    mode_file = os.path.join(base, "mode.json")
    assert client_io_worker.read_mode(mode_file, "steady") == "steady"
    with open(mode_file, "w") as fh:
        fh.write("fill")
    assert client_io_worker.read_mode(mode_file, "steady") == "fill"
    with open(mode_file, "w") as fh:
        fh.write("garbage")
    assert client_io_worker.read_mode(mode_file, "steady") == "steady"


class RecordingNode:
    """Fake node capturing the commands it is asked to run."""

    def __init__(self):
        self.commands = []

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        self.commands.append(cmd)
        return "out", ""


def test_write_remote_file_terminates_heredoc():
    """Content without a trailing newline must not glue the delimiter on."""
    from cephadm_agent.utils.scale_burst_ops import write_remote_file

    node = RecordingNode()
    write_remote_file(node, "/tmp/agent_burst/worker.json", '{"a": 1}')
    cmd = node.commands[0]
    # json.dumps() emits no trailing newline; without the fix the remote
    # file would end in '...}CEPHCI_EOF' and fail json.load
    assert cmd.endswith('{"a": 1}\nCEPHCI_EOF')
    # content that already ends in a newline is passed through unchanged
    write_remote_file(node, "/tmp/agent_burst/spec.yaml", "a: 1\n")
    assert node.commands[1].endswith("a: 1\nCEPHCI_EOF")


def test_orchestration_timer_command_prefixing():
    """timed_orch prefixes `cephadm shell -- `; timed_exec runs the raw command."""
    from cephadm_agent.utils.scale_burst_ops import OrchestrationTimer

    node = RecordingNode()
    orch = OrchestrationTimer(node)
    orch.timed_orch("ceph orch ls -f json", name="probe")
    orch.timed_exec(
        "cephadm shell --mount /tmp/s.yaml:/tmp/s.yaml -- ceph orch apply -i /tmp/s.yaml",
        name="apply",
    )
    assert node.commands[0] == "cephadm shell -- ceph orch ls -f json"
    assert (
        node.commands[1] == "cephadm shell --mount /tmp/s.yaml:/tmp/s.yaml"
        " -- ceph orch apply -i /tmp/s.yaml"
    )
    assert len(orch.ops) == 2
    assert orch.ops[0].meta["command"] == "ceph orch ls -f json"


def test_svc_doc_omits_service_id_for_mon_mgr():
    """mon/mgr service specs carry no service_id (ceph orch rejects it)."""
    from cephadm_agent.test_agent_scale_burst_deploy import _svc_doc

    mon = _svc_doc("mon", None, {"hosts": ["mon-1", "mon-2"]})
    assert "service_id" not in mon
    assert mon.startswith("service_type: mon\nplacement:\n")
    assert "  hosts:\n    - mon-1\n    - mon-2\n" in mon
    osd = _svc_doc("osd", "burst-all-devices", {"label": "osd"})
    assert "service_id: burst-all-devices\n" in osd


def test_client_io_worker_init_failure_records_error():
    """An init that keeps failing must exit non-zero with the reason in stats.

    Run 249/test5: all 15 s3 workers died at init and the controller could
    only report hostnames. The worker now retries init, records each
    failure in the stats file and writes the traceback to its log.
    """
    base = tempfile.mkdtemp(prefix="burst-worker-init-")
    blocker = os.path.join(base, "not-a-dir")
    with open(blocker, "w") as fh:
        fh.write("file so makedirs() below it must fail")
    cfg = {
        "transport": "nfs",
        "dir": os.path.join(blocker, "sub", "dir"),
        "mode": "fill",
        "read_ratio": 0.7,
        "object_size": 4096,
        "init_retries": 2,
        "init_retry_delay": 0,
        "stats_interval": 0.2,
        "start_jitter_max": 0,
    }
    cfg_file = os.path.join(base, "worker.json")
    with open(cfg_file, "w") as fh:
        json.dump(
            dict(
                cfg,
                mode_file=os.path.join(base, "mode.json"),
                stats_file=os.path.join(base, "stats.json"),
            ),
            fh,
        )
    worker = os.path.join(
        REPO, "tests", "cephadm", "cephadm_agent", "utils", "client_io_worker.py"
    )
    proc = subprocess.run(
        [sys.executable, worker, "--config", cfg_file],
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 1, proc.stderr
    assert "init failed" in proc.stderr, proc.stderr
    stats = _read_stats(os.path.join(base, "stats.json"))
    assert stats["errors"] >= 1
    assert stats["last_error"].startswith("init failed (attempt 2/2):"), stats


def test_start_worker_detaches_stdin():
    """nohup must redirect stdin or each worker start blocks ~2 minutes.

    A running worker holds the sshd session's stdin open, so the
    controller stall-per-start observed in run 249/test5 (30 workers, 32
    minutes) only ends when the exec times out.
    """
    from cephadm_agent.utils.scale_burst_ops import start_worker

    node = RecordingNode()
    node.hostname = "client-01"
    start_worker(node, {"transport": "nfs", "dir": "/mnt/x"})
    # the last command is the spawn (earlier ones push the script/config)
    nohup = node.commands[-1]
    assert "nohup python3" in nohup, node.commands
    assert "< /dev/null" in nohup, nohup


def test_worker_failure_detail_reads_stats_and_log_tail():
    """Dead-worker reports carry the error the worker recorded, not just a name."""
    from cephadm_agent.utils.scale_burst_ops import worker_failure_detail

    class Node:
        hostname = "client-02"

        def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
            if "stats.json" in cmd:
                return (
                    '{"transport": "s3", "errors": 1, "last_error": '
                    '"init failed (attempt 3/3): boom"}',
                    "",
                )
            if "worker.log" in cmd:
                return ("Traceback (most recent call last):\nboom", "")
            raise AssertionError(cmd)

    detail = worker_failure_detail(Node())
    assert "init failed (attempt 3/3)" in detail
    assert "boom" in detail
    assert "worker.log tail" in detail

    # a node that is gone must not break diagnostics
    class DeadNode:
        hostname = "client-03"

        def exec_command(self, **kw):
            raise RuntimeError("ssh unreachable")

    assert "unavailable" in worker_failure_detail(DeadNode())


def test_s3_probe_script_is_valid_python():
    """The prep-time S3 smoke probe must at least compile (it is a string)."""
    from cephadm_agent.test_agent_scale_burst_fill import _S3_PROBE_SCRIPT

    compile(_S3_PROBE_SCRIPT, "s3_probe.py", "exec")


def test_parse_mode_line_directives():
    # bare words: no overrides
    assert client_io_worker.parse_mode_line("fill") == ("fill", {})
    assert client_io_worker.parse_mode_line("steady") == ("steady", {})
    assert client_io_worker.parse_mode_line("stop") == ("stop", {})
    # garbage stays invalid so the worker keeps its previous mode
    assert client_io_worker.parse_mode_line("garbage") == (None, {})
    assert client_io_worker.parse_mode_line("") == (None, {})
    # fill bump
    assert client_io_worker.parse_mode_line("fill +1048576") == (
        "fill",
        {"fill_delta": 1048576},
    )
    # steady knobs, order-free, tolerate junk tokens
    assert client_io_worker.parse_mode_line("steady delete=0.3") == (
        "steady",
        {"delete_ratio": 0.3},
    )
    assert client_io_worker.parse_mode_line("steady read=0.8 delete=0.2") == (
        "steady",
        {"read_ratio": 0.8, "delete_ratio": 0.2},
    )
    assert client_io_worker.parse_mode_line("steady delete=oops")[1] == {}
    # A1.4/A1.7: listing ratio and burst duty cycle
    assert client_io_worker.parse_mode_line("steady list=0.1") == (
        "steady",
        {"list_ratio": 0.1},
    )
    assert client_io_worker.parse_mode_line("steady burst=2/3") == (
        "steady",
        {"burst_on": 2.0, "burst_off": 3.0},
    )
    assert client_io_worker.parse_mode_line("steady read=0.5 list=0.1 burst=1/0.5") == (
        "steady",
        {"read_ratio": 0.5, "list_ratio": 0.1, "burst_on": 1.0, "burst_off": 0.5},
    )
    # junk values are dropped, not fatal
    assert client_io_worker.parse_mode_line("steady list=oops")[1] == {}
    assert client_io_worker.parse_mode_line("steady burst=bogus")[1] == {}
    # a one-sided burst line stores NEITHER half: burst_on without
    # burst_off would KeyError the director's apply block and kill the
    # worker mid-soak
    assert client_io_worker.parse_mode_line("steady burst=300")[1] == {}
    assert client_io_worker.parse_mode_line("steady burst=300/x")[1] == {}
    # it=<n> ladder iteration tag: parsed (so the grammar is explicit and
    # testable) but inert - the director has no handler for it
    assert client_io_worker.parse_mode_line("steady reset size=4096 read=0.5 it=2") == (
        "steady",
        {
            "write_size": 4096,
            "read_ratio": 0.5,
            "reset_latency": True,
            "ladder_iteration": 2,
        },
    )
    assert client_io_worker.parse_mode_line("steady it=oops")[1] == {}


def test_client_io_worker_fill_bump_and_delete_stream():
    """fill -> steady with deletes -> in-place fill bump -> stop.

    Driven with explicit per-phase predicates (the shared _run_worker helper
    counts cumulative ops, which cannot await the bumped fill writes).
    """
    workdir = tempfile.mkdtemp(prefix="burst-worker-dir-")
    base = tempfile.mkdtemp(prefix="burst-worker-test-")
    cfg = {
        "transport": "nfs",
        "dir": workdir,
        "mode": "fill",
        "read_ratio": 0.7,
        "object_size": 4096,
        "fill_bytes_limit": 3 * 4096,
        "stats_interval": 0.2,
        "start_jitter_max": 0,
        "index_cap": 100,
        "mode_file": os.path.join(base, "mode.json"),
        "stats_file": os.path.join(base, "stats.json"),
    }
    with open(os.path.join(base, "worker.json"), "w") as fh:
        json.dump(cfg, fh)
    with open(cfg["mode_file"], "w") as fh:
        fh.write("fill")

    worker = os.path.join(
        REPO, "tests", "cephadm", "cephadm_agent", "utils", "client_io_worker.py"
    )
    proc = subprocess.Popen(
        [sys.executable, worker, "--config", os.path.join(base, "worker.json")],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def wait_for(predicate, timeout=60):
        deadline = time.time() + timeout
        while time.time() < deadline:
            stats = _read_stats(cfg["stats_file"])
            if predicate(stats):
                return stats
            time.sleep(0.2)
        raise AssertionError("worker phase timed out")

    try:
        # 1. initial fill: exactly its limit (3 x 4096)
        wait_for(lambda s: s.get("fill_ops_write") == 3 and s.get("mode") == "fill")
        # 2. steady with a delete after every iteration
        with open(cfg["mode_file"], "w") as fh:
            fh.write("steady delete=1.0")
        wait_for(
            lambda s: (s.get("steady_ops_read", 0) + s.get("steady_ops_write", 0)) >= 40
        )
        # 3. in-place fill bump: +8192 lets the SAME worker write 2 more
        #    objects (no restart: the accumulated stats carry over)
        with open(cfg["mode_file"], "w") as fh:
            fh.write("fill +{}".format(2 * 4096))
        wait_for(lambda s: s.get("fill_ops_write") == 5)
        with open(cfg["mode_file"], "w") as fh:
            fh.write("stop")
        proc.wait(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()

    stats = _read_stats(cfg["stats_file"])
    assert stats["errors"] == 0, stats.get("last_error")
    assert stats["fill_ops_write"] == 5
    assert stats["fill_bytes_written"] == 5 * 4096
    assert stats["steady_ops_delete"] >= 30
    assert stats["last_fill_bump_bytes"] == 2 * 4096
    assert stats["delete_ratio"] == 1.0
    assert stats["mode"] == "stop"


def test_staged_initial_nodes_and_haproxy_exclusion():
    """cluster_nodes excludes client/haproxy VMs; the staged knobs shrink
    the deploy set to mon/mgr + first-N osd + first-M rgw per zone."""
    nodes = []
    for zone in ("zone-1", "zone-2", "zone-3"):
        nodes.append(FakeNode("mon-{0}".format(zone), ["mon", "mgr"], zone))
        for i in range(5):
            nodes.append(FakeNode("osd-{0}-{1}".format(zone, i), ["osd"], zone))
        for i in range(3):
            nodes.append(FakeNode("rgw-{0}-{1}".format(zone, i), ["rgw"], zone))
        nodes.append(FakeNode("hap-{0}".format(zone), ["haproxy"], zone))
        nodes.append(FakeNode("cli-{0}".format(zone), ["client"], zone))
    cluster = FakeCluster(nodes)

    # haproxy/client VMs never count as cluster hosts
    assert len(cluster_nodes(cluster)) == 3 * (1 + 5 + 3)

    scale = merge_burst_cfg(
        {"scale": {"initial_osd_hosts_per_zone": 2, "initial_rgw_hosts_per_zone": 1}}
    )
    initial = staged_initial_nodes(cluster, scale)
    per_zone = {}
    for n in initial:
        zone = zone_of(n)
        roles = n.role.role_list
        kind = "mon-mgr" if "mon" in roles else ("osd" if "osd" in roles else "rgw")
        per_zone[(zone, kind)] = per_zone.get((zone, kind), 0) + 1
    assert per_zone == {
        ("zone-1", "mon-mgr"): 1,
        ("zone-1", "osd"): 2,
        ("zone-1", "rgw"): 1,
        ("zone-2", "mon-mgr"): 1,
        ("zone-2", "osd"): 2,
        ("zone-2", "rgw"): 1,
        ("zone-3", "mon-mgr"): 1,
        ("zone-3", "osd"): 2,
        ("zone-3", "rgw"): 1,
    }

    # without the knobs the full burst set is returned
    full = staged_initial_nodes(cluster, merge_burst_cfg({}))
    assert len(full) == 3 * (1 + 5 + 3)


# ---------------------------------------------------------------------------
# agent version gate (B8), somaxconn pre-flight, cert-store parsing/gates,
# restart-storm sampling
# ---------------------------------------------------------------------------


def test_agent_version_known():
    from cephadm_agent.utils.scale_burst_ops import agent_version_known

    assert agent_version_known("19.2.1-123.el9cp")
    assert agent_version_known("18.2.4")
    assert not agent_version_known("<unknown>")
    assert not agent_version_known("")
    assert not agent_version_known(None)
    assert not agent_version_known("unknown")
    assert not agent_version_known("-")


def test_agent_version_report_and_gate():
    """unknown running-agent versions fail the gate after the retries."""
    import cephadm_agent.utils.scale_burst_ops as ops

    class FakeOrch:
        def __init__(self, daemons):
            self.daemons = daemons
            self.calls = 0

        def timed_orch(self, cmd, name=None, timeout=None):
            self.calls += 1
            return json.dumps(self.daemons), ""

    ok = [
        {"hostname": "h1", "status_desc": "running", "version": "19.2.1-1.el9cp"},
        {"hostname": "h2", "status_desc": "running", "version": "19.2.1-1.el9cp"},
    ]
    report = ops.agent_version_report(None, FakeOrch(ok))
    assert report == {"running": 2, "unknown_versions": []}

    mixed = [
        {"hostname": "h1", "status_desc": "running", "version": "19.2.1-1.el9cp"},
        {"hostname": "h2", "status_desc": "running", "version": "<unknown>"},
        {"hostname": "h3", "status_desc": "stopped", "version": "<unknown>"},
    ]
    orch = FakeOrch(mixed)
    report = ops.agent_version_report(None, orch)
    # only RUNNING daemons are gated
    assert report["running"] == 2
    assert report["unknown_versions"] == [{"hostname": "h2", "version": "<unknown>"}]

    import pytest

    gate_orch = FakeOrch(mixed)
    with pytest.raises(AssertionError, match="Run-5"):
        ops.assert_agent_versions_known(None, gate_orch, attempts=2, interval=0)
    assert gate_orch.calls == 2  # retries actually re-polled


def test_retarget_sample_hosts_explicit_limit():
    """The limit override beats the config knob (restart-storm sampling)."""
    scale = {"zones": ["zone-1", "zone-2", "zone-3"], "retarget_sample_limit": 6}
    agents = []
    nodes = []
    for i in range(30):
        zone = "zone-{0}".format(i % 3 + 1)
        hostname = "agent-{0:02d}".format(i)
        agents.append(hostname)
        nodes.append(FakeNode(hostname, ["osd"], zone))

    class AgentCluster:
        def get_nodes(self):
            return nodes

    class AgentInstaller:
        pass

    import cephadm_agent.utils.scale_burst_ops as ops

    original = ops.running_agent_hostnames
    try:
        ops.running_agent_hostnames = lambda installer: set(agents)
        sample = retarget_sample_hosts(AgentCluster(), AgentInstaller(), scale, limit=9)
    finally:
        ops.running_agent_hostnames = original
    assert len(sample) == 9
    zones = {zone_of(n) for n in nodes if n.hostname in sample}
    assert zones == {"zone-1", "zone-2", "zone-3"}


def test_storm_sample_size_knobs():
    from cephadm_agent.utils.scale_burst_ops import restart_storm_sample_size

    base = {
        "restart_storm_percent": 10.0,
        "restart_storm_min_hosts": 5,
        "restart_storm_max_hosts": 0,
    }
    assert restart_storm_sample_size(base, 528) == 52
    assert restart_storm_sample_size(base, 30) == 5  # 10% floor -> min_hosts
    assert restart_storm_sample_size(base, 2) == 2  # never exceeds the fleet
    assert restart_storm_sample_size(base, 0) == 0
    capped = dict(base, restart_storm_max_hosts=20)
    assert restart_storm_sample_size(capped, 528) == 20
    disabled = dict(base, restart_storm_percent=0, restart_storm_min_hosts=0)
    assert restart_storm_sample_size(disabled, 528) == 0


def test_parse_cert_store_state():
    from cephadm_agent.utils.scale_cert_store import parse_cert_store_state

    dump = {
        # unrelated config-key entries are ignored
        "mgr/cephadm/ssh_identity_key": "-----BEGIN...",
        "mon.<something>": "x",
        # legacy per-name entry carrying 3 agent targets
        "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": json.dumps(
            {"host-a": {"cert": "x"}, "host-b": {"cert": "x"}, "host-c": {"cert": "x"}}
        ),
        # legacy per-name entry already drained (empty tombstone)
        "mgr/cephadm/cert_store.key.cephadm-signed_agent_key": "{}",
        # per-target entries (post-PR366 layout)
        "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-a": '{"cert": "x"}',
        "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-a": '{"key": "x"}',
        # non-agent scoped per-target entries are parsed too
        "mgr/cephadm/cert_store.target.cert.cephadm-signed_ingress_cert/rgw.x": '{"cert": "x"}',
        # malformed
        "mgr/cephadm/cert_store.target.no-separator": "x",
        "mgr/cephadm/cert_store.weird/with/slash": "x",
    }
    state = parse_cert_store_state(dump)
    assert state["legacy"] == {
        "cert.cephadm-signed_agent_cert": ["host-a", "host-b", "host-c"],
        # the drained tombstone stays visible, just without targets
        "key.cephadm-signed_agent_key": [],
    }
    assert state["target"] == {
        "cert.cephadm-signed_agent_cert": ["host-a"],
        "key.cephadm-signed_agent_key": ["host-a"],
        "cert.cephadm-signed_ingress_cert": ["rgw.x"],
    }
    assert sorted(state["malformed"]) == [
        "mgr/cephadm/cert_store.target.no-separator",
        "mgr/cephadm/cert_store.weird/with/slash",
    ]

    # an empty tombstone alone parses to a legacy entry with no targets
    legacy_names = parse_cert_store_state(
        {"mgr/cephadm/cert_store.key.cephadm-signed_agent_key": "{}"}
    )
    assert legacy_names["legacy"] == {"key.cephadm-signed_agent_key": []}


def test_agent_cert_store_layout_gate():
    from cephadm_agent.utils.scale_cert_store import (
        assert_agent_cert_store_layout,
        parse_cert_store_state,
    )

    dump = {
        "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": "{}",
        "mgr/cephadm/cert_store.key.cephadm-signed_agent_key": "{}",
        "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-a": '{"cert": "x"}',
        "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-a": '{"key": "x"}',
        "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-b": '{"cert": "x"}',
        "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-b": '{"key": "x"}',
    }
    state = parse_cert_store_state(dump)
    assert_agent_cert_store_layout(state, ["host-a", "host-b"])  # clean: passes

    import pytest

    # a running agent without its own per-target entry fails the gate
    with pytest.raises(AssertionError, match="A14"):
        assert_agent_cert_store_layout(state, ["host-a", "host-b", "host-c"])

    # an agent per-name entry still carrying targets fails the gate
    legacy = parse_cert_store_state(
        {
            "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": json.dumps(
                {"host-a": {"cert": "x"}}
            ),
            "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-a": '{"key": "x"}',
        }
    )
    with pytest.raises(AssertionError, match="migration incomplete"):
        assert_agent_cert_store_layout(legacy, ["host-a"])


def test_cert_store_migration_delta_and_gate():
    from cephadm_agent.utils.scale_cert_store import (
        assert_cert_store_migration,
        cert_store_migration_delta,
        parse_cert_store_state,
    )

    pre = parse_cert_store_state(
        {
            "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": json.dumps(
                {"host-a": {"cert": "x"}, "host-b": {"cert": "x"}}
            ),
            "mgr/cephadm/cert_store.key.cephadm-signed_agent_key": json.dumps(
                {"host-a": {"key": "x"}, "host-b": {"key": "x"}}
            ),
        }
    )
    post = parse_cert_store_state(
        {
            # drained per-name tombstones + per-target entries
            "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": "{}",
            "mgr/cephadm/cert_store.key.cephadm-signed_agent_key": "{}",
            "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-a": '{"cert": "x"}',
            "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-b": '{"cert": "x"}',
            "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-a": '{"key": "x"}',
            "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-b": '{"key": "x"}',
        }
    )
    delta = cert_store_migration_delta(pre, post)
    assert delta["moved"] == {
        "cert.cephadm-signed_agent_cert": ["host-a", "host-b"],
        "key.cephadm-signed_agent_key": ["host-a", "host-b"],
    }
    assert delta["still_legacy"] == {}
    assert delta["lost"] == {}
    assert assert_cert_store_migration(pre, post) == delta

    import pytest

    # unmigrated: targets still in the per-name entry
    with pytest.raises(AssertionError, match="A15"):
        assert_cert_store_migration(pre, pre)

    # lost: a pre-upgrade target vanished entirely
    partial = parse_cert_store_state(
        {
            "mgr/cephadm/cert_store.cert.cephadm-signed_agent_cert": "{}",
            "mgr/cephadm/cert_store.key.cephadm-signed_agent_key": "{}",
            "mgr/cephadm/cert_store.target.cert.cephadm-signed_agent_cert/host-a": '{"cert": "x"}',
            "mgr/cephadm/cert_store.target.key.cephadm-signed_agent_key/host-a": '{"key": "x"}',
        }
    )
    with pytest.raises(AssertionError, match="vanished"):
        assert_cert_store_migration(pre, partial)
