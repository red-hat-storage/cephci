"""HRN-A3 tests: the per-daemon monitor packs' pure parsers and the
pack plumbing (discover/sample/summary, the crash watcher, the MDS
rank-state watch, the mirror series-identity watchdog).

Fabric-touching paths run against fake installer/cluster nodes (the
RecordingNode pattern from test_agent_scale_burst): the packs must
tolerate absent metrics, CLI failures and missing hosts without dying -
a monitor that crashes mid-soak is worse than a missing sample.
"""

import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent.utils import daemon_packs as dp  # noqa: E402

# ---------------------------------------------------------------------------
# pure parsers
# ---------------------------------------------------------------------------


def test_parse_orch_ps_filters_and_extracts():
    text = json.dumps(
        [
            {"daemon_id": "burst-rgw-1", "daemon_type": "rgw", "hostname": "node59"},
            {"daemon_id": "burstfs-0", "daemon_type": "mds", "hostname": "node47"},
        ]
    )
    rgws = dp.parse_orch_ps(text, "rgw")
    assert rgws == [{"daemon_id": "burst-rgw-1", "hostname": "node59", "status": ""}]
    assert dp.parse_orch_ps("garbage", "rgw") == []
    assert dp.parse_orch_ps("", "rgw") == []


def test_parse_fs_status_ranks():
    text = json.dumps(
        {
            "name": "burstfs",
            "mdsmap": [
                {"rank": 0, "name": "mds.0", "state": "up:active"},
                {"rank": 1, "name": "mds.1", "state": "up:resolve"},
            ],
        }
    )
    status = dp.parse_fs_status(text)
    assert status["fs"] == "burstfs"
    assert [r["state"] for r in status["ranks"]] == ["up:active", "up:resolve"]
    assert dp.parse_fs_status("not json") == {"fs": "", "ranks": []}


def test_parse_mds_health_census():
    health = {
        "checks": {
            "MDS_SLOW_REQUEST": {"summary": {}, "detail": [{"a": 1}, {"b": 2}]},
            "MDS_SLOW_METADATA_IO": {"summary": {}},
            "OSD_SLOW_OPS": {"summary": {}, "detail": [{"x": 1}]},
        }
    }
    census = dp.parse_mds_health_census(health)
    assert census == {"MDS_SLOW_REQUEST": 2, "MDS_SLOW_METADATA_IO": 1}


def test_extract_perf_counters():
    perf = {
        "mds_cache": {"inodes": {"lru": 1000}, "bytes": 4096},
        "mds_server": {"strays": {"created": 12}},
        "old_inodes_dir": 3,
        "unrelated": "text",
    }
    cache = dp.mds_cache_counters(perf)
    assert cache["mds_cache.inodes.lru"] == 1000
    assert cache["mds_cache.bytes"] == 4096
    strays = dp.mds_stray_counters(perf)
    assert strays["mds_server.strays.created"] == 12
    assert strays["old_inodes_dir"] == 3
    # absent counters are simply absent, never an error
    assert dp.mds_stray_counters({"mds_cache": {"inodes": 1}}) == {}


def test_crash_watcher_diffs():
    entries = [{"crash_id": "c1"}, {"crash_id": "c2"}]
    assert dp.diff_new_crashes(["c1"], entries) == [{"crash_id": "c2"}]
    assert dp.diff_new_crashes([], entries) == entries
    assert dp.diff_new_crashes(["c1", "c2"], entries) == []
    assert dp.parse_crash_ls("oops") == []


def test_parse_gc_list():
    text = json.dumps([{"size": 100}, {"size": "x"}, {"size": 50}])
    assert dp.parse_gc_list(text) == {"entries": 3, "bytes": 150}
    broken = dp.parse_gc_list("some radosgw-admin error text")
    assert broken["parse_error"] is True and broken["entries"] is None


def test_parse_ps_process():
    ok = dp.parse_ps_process("1234  500000  2.1  12.3\n")
    assert ok["pid"] == 1234 and ok["rss_kb"] == 500000
    assert ok["pmem"] == "2.1" and ok["cpu_pct"] == "12.3"
    assert "error" in dp.parse_ps_process("none")
    assert "error" in dp.parse_ps_process("")


def test_parse_host_hygiene():
    sample = dp.parse_host_hygiene(
        "/dev/vdb 20961280 1234567 19726713 6% /var/log\n",
        "7\n",
    )
    assert sample["var_log_used_kb"] == 1234567
    assert sample["journald_drops"] == 7
    assert dp.parse_host_hygiene("", "not-a-number")["journald_drops"] is None


def test_parse_metrics_negatives():
    text = (
        "# HELP ceph_available_file_count\n"
        'ceph_available_file_count{fs="x"} -1\n'
        'ceph_available_file_count{fs="y"} 42\n'
        "ceph_pool_ops 100\n"
    )
    out = dp.parse_metrics_negatives(text, ["available_file_count"])
    assert out["negative_samples"] == 1
    assert "ceph_available_file_count" in out["negative_watch_hits"]
    assert out["negative_watch_hits"]["ceph_available_file_count"] == -1.0


# ---------------------------------------------------------------------------
# pack plumbing with fake fabric
# ---------------------------------------------------------------------------


class FakeInstaller:
    """Dispatches cephadm-shell commands to canned outputs."""

    def __init__(self, responses):
        self.responses = dict(responses)
        self.commands = []

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        self.commands.append(cmd)
        for needle, out in self.responses.items():
            if needle in cmd:
                return out, ""
        return "", ""


class FakeNodeFactory:
    """ceph_cluster stand-in whose get_nodes() returns per-host fakes."""

    def __init__(self, nodes):
        self.nodes = nodes

    def get_nodes(self):
        return self.nodes


class FakeNode:
    def __init__(self, hostname, outputs):
        self.hostname = hostname
        self.shortname = hostname
        self.outputs = dict(outputs)
        self.commands = []

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        self.commands.append(cmd)
        for needle, out in self.outputs.items():
            if needle in cmd:
                return out, ""
        return "", ""


def test_mds_pack_rank_state_watch():
    """up:resolve is flagged every cycle and transitions are timed."""
    installer = FakeInstaller(
        {
            "ceph orch ps --daemon-type mds": json.dumps(
                [
                    {
                        "daemon_id": "burstfs-0",
                        "daemon_type": "mds",
                        "hostname": "node47",
                    }
                ]
            ),
            "ceph fs status": json.dumps(
                {
                    "name": "burstfs",
                    "mdsmap": [
                        {"rank": 0, "name": "mds.0", "state": "up:resolve"},
                    ],
                }
            ),
        }
    )
    node = FakeNode("node47", {"pgrep": "4321  700000  1.0  3.0\n"})
    cluster = FakeNodeFactory([node])
    pack = dp.MdsPack(installer, cluster, interval=1)
    executor = ThreadPoolExecutor(max_workers=2)
    pack.run_cycle(executor)
    events = pack.summary()
    assert events["bad_state_events"] >= 1
    assert any(
        e["kind"] == "rank_state" and e["to"] == "up:resolve" for e in events["events"]
    )
    assert events["samples"] == 1
    assert events["rss_kb_first"] == 700000


def test_mds_pack_tolerates_cli_failures():
    """A dead ceph CLI becomes an error sample, never an exception."""

    class DeadInstaller:
        def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
            raise RuntimeError("connection refused")

    pack = dp.MdsPack(DeadInstaller(), FakeNodeFactory([]), interval=1)
    pack.run_cycle(ThreadPoolExecutor(max_workers=1))
    summary = pack.summary()
    assert summary["samples"] >= 1  # the CLI failure is recorded, not raised
    assert summary["errors"] >= 1
    assert any(s.get("error") for s in pack.samples)


def test_rgw_pack_crash_watcher_fires_once():
    """New crashes between cycles are events; repeats are not."""
    crashes = json.dumps([{"crash_id": "2027-01:1", "entity": "rgw.node59"}])
    installer = FakeInstaller(
        {
            "ceph orch ps --daemon-type rgw": json.dumps(
                [
                    {
                        "daemon_id": "burst-rgw-1",
                        "daemon_type": "rgw",
                        "hostname": "node59",
                    }
                ]
            ),
            "ceph crash ls": crashes,
        }
    )
    node = FakeNode("node59", {"pgrep": "900  100000  0.5  1.0\n"})
    pack = dp.RgwPack(installer, FakeNodeFactory([node]), interval=1)
    executor = ThreadPoolExecutor(max_workers=2)
    pack.run_cycle(executor)  # baseline crash sample
    pack.run_cycle(executor)  # same crash -> no new event
    summary = pack.summary()
    assert summary["events"] == [] or all(
        e["kind"] != "crash" for e in summary["events"]
    )
    # a second crash id appears
    installer.responses["ceph crash ls"] = json.dumps(
        [
            {"crash_id": "2027-01:1", "entity": "rgw.node59"},
            {"crash_id": "2027-01:2", "entity": "osd.12"},
        ]
    )
    pack.run_cycle(executor)
    summary = pack.summary()
    crash_events = [e for e in summary["events"] if e["kind"] == "crash"]
    assert len(crash_events) == 1
    assert crash_events[0]["crash_id"] == "2027-01:2"


def test_nfs_pack_samples_threads_and_fds():
    installer = FakeInstaller(
        {
            "ceph orch ps --daemon-type nfs": json.dumps(
                [
                    {
                        "daemon_id": "burst-nfs-1",
                        "daemon_type": "nfs",
                        "hostname": "node47",
                    }
                ]
            ),
        }
    )
    node = FakeNode(
        "node47",
        {"pgrep": ("555  300000  1.1  2.2\n" "threads 18 fds 94\n")},
    )
    pack = dp.NfsPack(installer, FakeNodeFactory([node]), interval=1)
    pack.run_cycle(ThreadPoolExecutor(max_workers=2))
    summary = pack.summary()
    assert summary["rss_kb_first"] == 300000
    sample = pack.samples[0]
    assert sample["threads"] == 18
    assert sample["fds"] == 94


def test_mirror_pack_pattern_is_per_target():
    """The pgrep pattern is derived per target, never from shared
    instance state: PackMonitor samples cephfs-mirror and rbd-mirror
    targets concurrently, and a shared attr would hand one daemon the
    other's pattern (last writer wins - misattributed RSS and spurious
    series_reset events in the FM8 watchdog)."""
    installer = FakeInstaller(
        {
            "ceph orch ps --daemon-type rbd-mirror": json.dumps(
                [
                    {
                        "daemon_id": "rbd-mirror.node10",
                        "daemon_type": "rbd-mirror",
                        "hostname": "node10",
                    }
                ]
            ),
            "ceph orch ps --daemon-type cephfs-mirror": json.dumps(
                [
                    {
                        "daemon_id": "cephfs.mirror.node10",
                        "daemon_type": "cephfs-mirror",
                        "hostname": "node10",
                    }
                ]
            ),
        }
    )
    # one node serving a different ps row per bracket-escaped pattern
    node = FakeNode(
        "node10",
        {
            "[c]ephfs": "111  50000  0.1  0.2\n",
            "[r]bd-mirror": "222  70000  0.1  0.2\n",
        },
    )
    pack = dp.MirrorPack(installer, FakeNodeFactory([node]), interval=1)
    executor = ThreadPoolExecutor(max_workers=2)
    pack.run_cycle(executor)
    by_daemon = {s.get("daemon_id"): s for s in pack.samples if s.get("rss_kb")}
    assert by_daemon["cephfs.mirror.node10"]["rss_kb"] == 50000
    assert by_daemon["rbd-mirror.node10"]["rss_kb"] == 70000
    assert by_daemon["rbd-mirror.node10"]["pid"] == 222
    # no shared instance state was mutated along the way
    assert pack.pgrep_target == ""


def test_mirror_pack_series_identity_watchdog():
    """A pid change across samples is a series_reset event (FM8's
    harness-side reset detection)."""
    installer = FakeInstaller(
        {
            "ceph orch ps --daemon-type rbd-mirror": json.dumps(
                [
                    {
                        "daemon_id": "rbd-mirror.node10",
                        "daemon_type": "rbd-mirror",
                        "hostname": "node10",
                    }
                ]
            ),
        }
    )
    node = FakeNode("node10", {"pgrep": "111  50000  0.1  0.2\n"})
    pack = dp.MirrorPack(installer, FakeNodeFactory([node]), interval=1)
    executor = ThreadPoolExecutor(max_workers=2)
    pack.run_cycle(executor)
    assert pack.summary()["events"] == []
    node.outputs["pgrep"] = "222  50000  0.1  0.2\n"  # restarted: new pid
    pack.run_cycle(executor)
    resets = [e for e in pack.summary()["events"] if e["kind"] == "series_reset"]
    assert len(resets) == 1
    assert resets[0]["from"] == 111 and resets[0]["to"] == 222


def test_host_hygiene_pack_samples_and_metrics_spot():
    installer = FakeInstaller(
        {
            "ceph mgr dump": json.dumps({"active_name": "mgr.node1"}),
            "ceph orch ps --daemon-type mgr": json.dumps(
                [{"daemon_id": "mgr.node1", "daemon_type": "mgr", "hostname": "node1"}]
            ),
        }
    )
    node = FakeNode(
        "node1",
        {
            "df -k /var/log": "/dev/vdb 20961280 999 19726713 1% /var/log",
            "journalctl": "3",
            "curl": "ceph_available_file_count 42\n",
        },
    )
    pack = dp.HostHygienePack(
        installer, FakeNodeFactory([node]), interval=1, hosts=["node1"]
    )
    executor = ThreadPoolExecutor(max_workers=2)
    pack.run_cycle(executor)
    sample = pack.samples[0]
    assert sample["var_log_used_kb"] == 999
    assert sample["journald_drops"] == 3
    metrics = [s for s in pack.samples if "metrics" in s]
    assert metrics and metrics[0]["metrics"]["negative_samples"] == 0


def test_build_monitor_packs_factory():
    class FakeInst:
        pass

    scale = {"monitor_packs": ["mds", "rgw", "bogus"]}
    packs = dp.build_monitor_packs(FakeNodeFactory([]), FakeInst(), scale)
    assert [p.name for p in packs] == ["mds", "rgw"]
    assert dp.build_monitor_packs(None, FakeInst(), {}) == []


def test_background_monitor_accepts_packs():
    """The A3.1 integration point: BackgroundMonitor(packs=...) wires the
    PackMonitor lifecycle into start/stop and exposes summaries."""
    from cephadm_agent.utils.scale_helpers import BackgroundMonitor

    installer = FakeInstaller({})
    cluster = FakeNodeFactory([])
    pack = dp.RgwPack(installer, cluster, interval=60)
    monitor = BackgroundMonitor(
        installer, cluster, watch_health=False, watch_rss=False, packs=[pack]
    )
    assert monitor.pmon is not None
    monitor.start()
    try:
        assert monitor.pmon._thread is not None and monitor.pmon._thread.is_alive()
        assert monitor.pack_summaries() == {"rgw": pack.summary()}
    finally:
        monitor.stop()
    assert not monitor.pmon._thread.is_alive()
    # no packs -> identical behavior to before A3
    plain = BackgroundMonitor(installer, cluster, watch_health=False, watch_rss=False)
    assert plain.pmon is None and plain.pack_summaries() == {}
