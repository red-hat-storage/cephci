"""HRN-A5/A6/A7 tests: prometheus source + divergence, perf-model gates,
the 83705 dataset assembler, and the worker's ladder knobs (size=, reset).

Pure logic runs directly; fabric paths use fake installer/cluster nodes.
"""

import json
import os
import sys
import tempfile

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent.utils import client_io_worker as w  # noqa: E402
from cephadm_agent.utils import perf_model as pm  # noqa: E402
from cephadm_agent.utils import prom_source as ps  # noqa: E402
from cephadm_agent.utils import upstream_dataset as ud  # noqa: E402

# ---------------------------------------------------------------------------
# A5: prometheus source + divergence
# ---------------------------------------------------------------------------


def test_parse_query_response():
    ok = json.dumps(
        {
            "status": "success",
            "data": {
                "result": [
                    {"metric": {"pool_id": "1"}, "value": [123.0, "12.5"]},
                    {"metric": {"pool_id": "2"}, "value": [123.0, "3.25"]},
                ]
            },
        }
    )
    parsed = ps.parse_query_response(ok)
    assert parsed["status"] == "success"
    assert [s["value"] for s in parsed["samples"]] == [12.5, 3.25]
    assert ps.parse_query_response("not json")["status"] == "error"
    assert (
        ps.parse_query_response(json.dumps({"status": "error", "error": "x"}))["status"]
        == "error"
    )
    assert ps.parse_query_response("")["samples"] == []


def test_prom_scalar():
    assert ps.prom_scalar({"status": "success", "samples": [{"value": 4.5}]}) == 4.5
    assert ps.prom_scalar({"status": "success", "samples": []}) is None
    assert ps.prom_scalar({"status": "error", "samples": []}) is None


class FakeInstaller:
    def __init__(self, responses):
        self.responses = dict(responses)

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        for needle, out in self.responses.items():
            if needle in cmd:
                return out, ""
        return "", ""


class FakeCluster:
    def __init__(self, nodes):
        self.nodes = nodes

    def get_nodes(self):
        return self.nodes


class FakeNode:
    def __init__(self, hostname, responses):
        self.hostname = hostname
        self.shortname = hostname
        self.responses = dict(responses)

    def exec_command(self, sudo=True, cmd=None, timeout=None, check_ec=False):
        for needle, out in self.responses.items():
            if needle in cmd:
                return out, ""
        return "", ""


def test_snapshot_prom_bounded_and_tolerant():
    installer = FakeInstaller(
        {
            "orch ps --daemon-type prometheus": json.dumps(
                [{"daemon_type": "prometheus", "hostname": "node1"}]
            )
        }
    )
    node = FakeNode(
        "node1",
        {
            "query=sum(rate": json.dumps(
                {
                    "status": "success",
                    "data": {"result": [{"metric": {}, "value": [0, "7"]}]},
                }
            )
        },
    )
    cluster = FakeCluster([node])
    snap = ps.snapshot_prom(installer, cluster, {"pool_rd_mbps": "sum(rate(x[2m]))"})
    assert snap["pool_rd_mbps"]["samples"][0]["value"] == 7.0
    # a query the fake never answers -> error entry, no exception
    snap = ps.snapshot_prom(installer, cluster, {"missing": "whatever"})
    assert snap["missing"]["status"] == "error"


def test_divergence_check_flags_client_side_climb():
    client_steps = [
        {"name": "step1", "p99_ms": 10.0},
        {"name": "step2", "p99_ms": 12.0},  # +20% -> at the boundary, not over
        {"name": "step3", "p99_ms": 30.0},  # +200% while cluster flat -> flag
    ]
    cluster_steps = [
        {"name": "step1", "cluster_mbps": 500.0},
        {"name": "step2", "cluster_mbps": 495.0},
        {"name": "step3", "cluster_mbps": 502.0},
    ]
    out = ps.divergence_check(client_steps, cluster_steps)
    assert len(out["flags"]) == 1
    assert out["flags"][0]["name"] == "step3"
    assert out["flags"][0]["p99_growth_pct"] == 200.0
    # cluster-side decline explains the client climb -> no flag
    cluster_declining = [
        {"name": "step1", "cluster_mbps": 500.0},
        {"name": "step2", "cluster_mbps": 100.0},
        {"name": "step3", "cluster_mbps": 50.0},
    ]
    out2 = ps.divergence_check(client_steps, cluster_declining)
    assert out2["flags"] == []


def test_divergence_check_requires_cluster_data():
    """A missing cluster-side rate is absence, not evidence: with
    prometheus down, a client p99 climb can never be flagged as
    'cluster stayed flat' - the flag fabricates divergence the cluster
    data neither supports nor contradicts."""
    client_steps = [
        {"name": "step1", "p99_ms": 10.0},
        {"name": "step2", "p99_ms": 40.0},  # +300% with no cluster data
    ]
    # cluster rates entirely absent (prometheus unreachable)
    out = ps.divergence_check(client_steps, [{"name": "step1"}, {"name": "step2"}])
    assert out["flags"] == []
    # baseline rate present but this step's rate missing
    out2 = ps.divergence_check(
        client_steps,
        [
            {"name": "step1", "cluster_mbps": 500.0},
            {"name": "step2", "cluster_mbps": None},
        ],
    )
    assert out2["flags"] == []


# ---------------------------------------------------------------------------
# A6: perf models + worker ladder knobs
# ---------------------------------------------------------------------------


def test_perf_model_fit_and_gate():
    models = {}
    # first points: record
    d1 = pm.record_or_gate(models, "m1_replay", 100, 50.0)
    assert d1["decision"] == "record"
    d2 = pm.record_or_gate(models, "m1_replay", 200, 90.0)
    assert (
        d2["decision"] == "record"
    )  # fit exists now but no previous fit to gate against
    model = models["m1_replay"]
    assert model["a"] is not None and model["b"] is not None
    # within tolerance of prediction (a=10, b=0.4 -> n=300 predicts 130)
    d3 = pm.record_or_gate(models, "m1_replay", 300, 128.0, tolerance_pct=10.0)
    assert d3["decision"] == "pass"
    # drift: 300 should be ~130; 200 is way off
    d4 = pm.record_or_gate(models, "m1_replay", 300, 200.0, tolerance_pct=10.0)
    assert d4["decision"] == "drift"
    assert d4["drift_pct"] > 50
    # the drifting point must NOT redefine the stored fit: it lands in
    # drift_points (triage) while points/(a, b) keep the passing history
    assert len(model["points"]) == 3  # d1, d2, d3 only
    assert len(model["drift_points"]) == 1
    assert model["drift_points"][0]["n"] == 300.0
    expected = model["a"] + model["b"] * 300.0
    assert abs(expected - 128.0) < 20.0  # prediction unaffected by the wild point
    # and the next healthy point gates against the unpolluted model
    d5 = pm.record_or_gate(models, "m1_replay", 400, 168.0, tolerance_pct=10.0)
    assert d5["decision"] == "pass"


def test_perf_model_io_roundtrip(tmp_path):
    path = os.path.join(str(tmp_path), "models.json")
    models = {}
    pm.record_or_gate(models, "v4_knee", 8, 20.0)
    pm.record_or_gate(models, "v4_knee", 12, 24.0)
    pm.save_models(path, models)
    loaded = pm.load_models(path)
    assert loaded["v4_knee"]["points"] == models["v4_knee"]["points"]
    assert pm.load_models(os.path.join(str(tmp_path), "absent.json")) == {}


def test_parse_mode_line_ladder_knobs():
    assert w.parse_mode_line("steady size=67108864 read=0.7") == (
        "steady",
        {"write_size": 67108864, "read_ratio": 0.7},
    )
    assert w.parse_mode_line("steady reset list=1.0") == (
        "steady",
        {"list_ratio": 1.0, "reset_latency": True},
    )
    assert w.parse_mode_line("steady size=oops")[1] == {}


def test_latency_reset_clears_rings_only():
    stats = w.OpLatencyStats(ring_size=16)
    for i in range(8):
        stats.record("read", 0.01 * (i + 1))
    stats.reset()
    snap = stats.snapshot()["read"]
    assert snap["p50"] == 0.0  # ring cleared
    assert snap["n"] == 8  # lifetime counter kept
    assert sum(snap["bucket_counts"]) == 8  # lifetime buckets kept


def test_worker_size_override_e2e():
    """size= changes subsequent write sizes; reset clears the ring."""
    import shutil

    from unittests.ceph.test_agent_scale_burst import _spawn_worker, _wait_for_stats

    workdir = tempfile.mkdtemp(prefix="ladder-worker-")
    try:
        proc, cfg = _spawn_worker(
            {
                "transport": "nfs",
                "dir": workdir,
                "mode": "steady",
                "read_ratio": 0.0,
                "object_size": 4096,
                "stats_interval": 0.2,
                "start_jitter_max": 0,
                "index_cap": 100,
            }
        )
        try:
            _wait_for_stats(cfg, lambda s: s.get("steady_ops_write", 0) >= 10)
            with open(cfg["mode_file"], "w") as fh:
                fh.write("steady reset size=1024")
            # wait for the size override to reach the stats, then settle one
            # flush so the (up to) concurrency-many in-flight pre-change ops
            # drain - they are 4096-byte stragglers completing after the
            # switch instant, which is documented ladder-step behavior
            import time as _t

            _wait_for_stats(cfg, lambda s: s.get("write_size") == 1024)
            _t.sleep(0.4)
            before = json.load(open(cfg["stats_file"]))
            ops_before = before["steady_ops_write"]
            bytes_before = before["steady_bytes_written"]
            _t.sleep(1.5)
            with open(cfg["mode_file"], "w") as fh:
                fh.write("stop")
            proc.wait(timeout=60)
        finally:
            if proc.poll() is None:
                proc.kill()
        stats = json.load(open(cfg["stats_file"]))
        d_ops = stats["steady_ops_write"] - ops_before
        d_bytes = stats["steady_bytes_written"] - bytes_before
        assert d_ops > 0
        assert d_bytes == d_ops * 1024  # the size= override took effect
        assert stats["write_size"] == 1024
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# A7: the 83705 dataset
# ---------------------------------------------------------------------------


def test_parse_pg_stat():
    ready = json.dumps({"pg_info": {"pg_ready": True}, "num_pgs": 100})
    assert ud.parse_pg_stat(ready) == {"pg_ready": True}
    not_ready = json.dumps({"pg_info": {"pg_ready": False}})
    assert ud.parse_pg_stat(not_ready) == {"pg_ready": False}
    assert ud.parse_pg_stat("garbage") == {"pg_ready": None}
    assert ud.parse_pg_stat("") == {"pg_ready": None}


def test_assemble_and_write_dataset(tmp_path):
    dataset = ud.assemble_83705_dataset(
        poll_latencies={
            "monitor": {
                "ceph health detail": {"n": 10, "p50": 0.2, "p99": 4.1, "max": 5.0},
                "stalls": [],
            }
        },
        agent_stats_summary={
            "pacing": {"avg_concurrency": 8, "refresh_rate": 76},
            "reports_delta": 1500,
        },
        pg_ready_windows=[{"window_sec": 12.3, "exhausted": False, "polls": 2}],
        prom_collect={"scrape_duration_max": 4.2},
        metadata={"build": ["ceph version 21.1.1-31"], "fsid": "abc"},
    )
    assert dataset["cli_p99_sec"]["monitor"]["ceph health detail"] == 4.1
    assert dataset["agent_report_cadence"]["pacing_refresh_rate"] == 76
    assert dataset["pg_ready_windows"][0]["window_sec"] == 12.3
    assert dataset["dataset"] == "ceph-mgr-stats-pipeline-83705"
    path = ud.write_dataset(str(tmp_path), "tcX", dataset)
    assert os.path.basename(path) == "tcX_83705_dataset.json"
    loaded = json.load(open(path))
    assert loaded["case_metadata"]["fsid"] == "abc"


def test_cli_p99_extracts_only_percentiles():
    out = ud._cli_p99(
        {
            "orch": {
                "ceph orch status": {"n": 5, "p99": 1.5, "max": 2.0},
                "stalls": [{"x": 1}],
            }
        }
    )
    # entries carry ONLY the p99 values (n/max are not dataset fields)
    assert out["orch"]["ceph orch status"] == 1.5
    assert out["orch"]["stalls"] == 1
    assert list(out["orch"].keys()) == ["ceph orch status", "stalls"] or set(
        out["orch"]
    ) == {"ceph orch status", "stalls"}
