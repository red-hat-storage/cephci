"""Pure-logic tests for client_io_worker.py stats v2 (HRN-A1).

Covers the pieces added for the unified workload engine that run without a
cluster (IBMCEPHQE-27460 latency percentiles, -27465 error taxonomy,
-27468 unit tests): per-op ring percentiles (nearest-rank math, eviction,
bucket edges, op-type isolation, thread safety), the classify_error matrix,
the error detail ring, and timed_op's latency-even-on-failure contract.
"""

import os
import random
import shutil
import socket
import sys
import tempfile
import threading

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(REPO, "tests", "cephadm"))

from cephadm_agent.utils import client_io_worker as w  # noqa: E402


def test_latency_snapshot_empty():
    snap = w.OpLatencyStats().snapshot()
    assert snap["bucket_ms"] == w.LATENCY_BUCKETS_MS
    for op in w.OP_TYPES:
        block = snap[op]
        assert block["n"] == 0
        assert block["p50"] == block["p95"] == block["p99"] == block["max"] == 0.0
        assert sum(block["bucket_counts"]) == 0


def test_latency_percentiles_nearest_rank():
    stats = w.OpLatencyStats()
    for i in range(100):
        stats.record("write", 0.001 * (i + 1))  # 1 ms .. 100 ms
    snap = stats.snapshot()["write"]
    samples = sorted(0.001 * (i + 1) for i in range(100))
    assert snap["n"] == 100
    assert snap["p50"] == round(samples[50], 6)
    assert snap["p95"] == round(samples[95], 6)
    assert snap["p99"] == round(samples[99], 6)
    assert snap["max"] == 0.1


def test_latency_ring_evicts_old_samples():
    stats = w.OpLatencyStats(ring_size=4)
    for i in range(8):
        stats.record("read", float(i))
    snap = stats.snapshot()["read"]
    # percentiles follow only the last 4 samples (4.0 .. 7.0): nearest-rank
    # p50 of [4,5,6,7] is samples[int(4*0.5)] = samples[2] = 6.0
    assert snap["p50"] == 6.0
    assert snap["p95"] == 7.0
    assert snap["p99"] == 7.0
    # ... while n and the buckets keep the lifetime view
    assert snap["n"] == 8
    assert sum(snap["bucket_counts"]) == 8


def test_latency_bucket_edges():
    stats = w.OpLatencyStats()
    stats.record("read", 0.0005)  # 0.5 ms -> bucket 0 (< 1 ms)
    stats.record("read", 0.0025)  # 2.5 ms -> bucket 2 (< 4 ms)
    stats.record("read", 0.5)  # 500 ms -> bucket 9 (< 512 ms)
    stats.record("read", 120.0)  # beyond the last edge -> overflow bucket
    counts = stats.snapshot()["read"]["bucket_counts"]
    assert len(counts) == len(w.LATENCY_BUCKETS_MS) + 1
    assert counts[0] == 1
    assert counts[2] == 1
    assert counts[9] == 1
    assert counts[-1] == 1
    assert sum(counts) == 4


def test_latency_op_types_are_independent():
    stats = w.OpLatencyStats()
    stats.record("write", 0.01)
    stats.record("delete", 0.02)
    snap = stats.snapshot()
    assert snap["write"]["n"] == 1 and snap["write"]["max"] == 0.01
    assert snap["delete"]["n"] == 1 and snap["delete"]["max"] == 0.02
    assert snap["read"]["n"] == 0
    assert snap["list"]["n"] == 0


def test_latency_record_is_thread_safe():
    stats = w.OpLatencyStats(ring_size=1024)

    def hammer():
        for _ in range(200):
            stats.record("write", 0.001)

    threads = [threading.Thread(target=hammer) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    snap = stats.snapshot()["write"]
    assert snap["n"] == 1600
    assert sum(snap["bucket_counts"]) == 1600


class FakeHttpError(Exception):
    """client_io_worker classify_error never imports botocore, so fake the
    one attribute it introspects: response.ResponseMetadata.HTTPStatusCode."""

    def __init__(self, status):
        super(FakeHttpError, self).__init__("http {0}".format(status))
        self.response = {"ResponseMetadata": {"HTTPStatusCode": status}}


def test_classify_error_matrix():
    assert w.classify_error(FakeHttpError(500)) == "server_error"
    assert w.classify_error(FakeHttpError(503)) == "server_error"
    assert w.classify_error(FakeHttpError(403)) == "auth"
    assert w.classify_error(FakeHttpError(401)) == "auth"
    assert w.classify_error(FakeHttpError(404)) == "client_error"
    assert w.classify_error(socket.timeout("timed out")) == "timeout"
    assert w.classify_error(ConnectionRefusedError("refused")) == "conn_refused"
    assert (
        w.classify_error(
            Exception("EndpointConnectionError: could not connect to endpoint")
        )
        == "conn_refused"
    )
    assert w.classify_error(OSError("connection reset by peer")) == "conn_refused"
    assert w.classify_error(RuntimeError("weird failure")) == "other"


def test_classify_error_http_status_wins():
    class NoisyTimeout(Exception):
        def __init__(self):
            super(NoisyTimeout, self).__init__("timed out-ish")
            self.response = {"ResponseMetadata": {"HTTPStatusCode": 502}}

    # a 503-class status outranks timeout-shaped names/messages: upgrades
    # and failovers produce both, and the class decides the triage action
    assert w.classify_error(NoisyTimeout()) == "server_error"


def test_error_stats_counts_and_ring():
    stats = w.ErrorStats(ring_size=3)
    stats.record(socket.timeout("t"), "read")
    stats.record(ConnectionRefusedError("r"), "write")
    stats.record(FakeHttpError(500), "read")
    stats.record(RuntimeError("boom"), "delete")
    snap = stats.snapshot()
    assert snap["total"] == 4
    assert snap["classes"]["timeout"] == 1
    assert snap["classes"]["conn_refused"] == 1
    assert snap["classes"]["server_error"] == 1
    assert snap["classes"]["other"] == 1
    assert sum(snap["classes"].values()) == snap["total"]
    # the ring keeps the last 3 entries; the oldest (the timeout) evicts
    assert [e["op"] for e in snap["recent"]] == ["write", "read", "delete"]
    assert snap["recent"][0]["class"] == "conn_refused"
    for entry in snap["recent"]:
        assert set(entry) == {"t", "op", "class", "error"}


def test_timed_op_records_latency_even_on_failure():
    stats = w.OpLatencyStats()

    def boom():
        raise RuntimeError("boom")

    try:
        w.timed_op(stats, "write", boom)
    except RuntimeError:
        pass
    else:
        raise AssertionError("the exception must propagate")

    assert stats.snapshot()["write"]["n"] == 1

    assert w.timed_op(stats, "read", lambda: "blob") == "blob"
    assert stats.snapshot()["read"]["n"] == 1


def test_nfs_store_names_unique_under_threads():
    """Concurrent op threads must never generate the same object name
    (A1.2): 4 threads x 100 writes -> 400 unique files on disk."""
    d = tempfile.mkdtemp(prefix="worker-store-")
    try:
        store = w.NfsStore({"dir": d})
        store.setup()
        names = []
        lock = threading.Lock()

        def writer(count):
            got = [store.write(b"x" * 8) for _ in range(count)]
            with lock:
                names.extend(got)

        threads = [threading.Thread(target=writer, args=(100,)) for _ in range(4)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert len(names) == 400
        assert len(set(names)) == 400
        assert len(os.listdir(d)) == 400
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_s3_store_pool_sized_to_concurrency():
    """The boto3 client mirrors test_rgw_scale_pressure's intent: no SDK
    retries (each attempt surfaces once in the error/latency stats) and a
    connection pool sized to the concurrency knob. NOTE: botocore's
    standard mode normalizes max_attempts: 1 to total_max_attempts: 2
    (one hidden retry) - max_attempts: 0 is the true single-attempt
    config, which is what this asserts."""
    pytest.importorskip("boto3")
    store = w.S3Store(
        {
            "s3": {
                "endpoint": "http://127.0.0.1:1",
                "access_key": "x",
                "secret_key": "y",
                "bucket": "b",
            },
            "concurrency": 4,
        }
    )
    config = store.client.meta.config
    assert config.max_pool_connections == 8  # max(8, concurrency)
    assert config.retries == {"total_max_attempts": 1, "mode": "standard"}


def test_skewed_choice_distribution():
    """A1.7: alpha=1 is uniform; larger alpha concentrates picks on the
    head (alpha=7 -> the top decile takes roughly half the draws)."""
    rng = random.Random(1234)
    items = list(range(100))
    assert w.skewed_choice(rng, [], 7.0) is None
    head_uniform = sum(1 for _ in range(5000) if w.skewed_choice(rng, items, 1.0) < 10)
    assert 300 <= head_uniform <= 700  # ~500 expected
    head_skew = sum(1 for _ in range(5000) if w.skewed_choice(rng, items, 7.0) < 10)
    assert head_skew >= 2000  # 1 - 0.9**7 ~= 0.52 expected
    # bounds hold at extreme alpha
    for _ in range(100):
        pick = w.skewed_choice(rng, items, 50.0)
        assert 0 <= pick < 100


def test_build_payload():
    """A1.5: small payloads (<= 64 KiB) stay os.urandom; larger ones
    repeat the seed block with a per-op salt header."""
    seed = os.urandom(65536)
    small = w.build_payload(seed, 4096)
    assert len(small) == 4096
    size = 3 * 65536 + 5  # above the seed-block threshold
    large1 = w.build_payload(seed, size)
    large2 = w.build_payload(seed, size)
    assert len(large1) == size
    # body repeats the seed; only the 32-byte salt differs per op
    assert large1[32:] == large2[32:]
    assert large1[:32] != large2[:32]
    # the second full seed copy (past the salted first copy) is intact
    assert large1[65536 : 2 * 65536] == seed


def test_nfs_store_list_op_prefix_and_cap():
    """A1.4: streaming listing honours the prefix filter and the cap
    without materializing the directory."""
    d = tempfile.mkdtemp(prefix="worker-list-")
    try:
        store = w.NfsStore({"dir": d})
        store.setup()
        for i in range(5):
            store.put_named("obj-{0}".format(i), b"x")
        store.put_named("other-1", b"x")
        assert store.list_op("obj-", "", 0) == 5
        assert store.list_op("obj-", "", 3) == 3
        assert store.list_op("other-", "", 0) == 1
        assert store.list_op("missing-", "", 0) == 0
    finally:
        shutil.rmtree(d, ignore_errors=True)


class _FakeS3Pages:
    """Minimal list_objects_v2 stand-in serving preloaded pages."""

    def __init__(self, pages):
        self._pages = pages

    def list_objects_v2(self, **kwargs):
        return self._pages.pop(0)


def test_s3_store_list_op_pagination_and_delimiter():
    """A1.4: the listing op counts keys + common prefixes across pages
    and stops early at the cap."""
    store = object.__new__(w.S3Store)
    store.bucket = "b"
    store.client = _FakeS3Pages(
        [
            {
                "Contents": [{"Key": "obj-1"}, {"Key": "obj-2"}],
                "CommonPrefixes": [{"Prefix": "dir/"}],
                "IsTruncated": True,
                "NextContinuationToken": "t",
            },
            {"Contents": [], "CommonPrefixes": [], "IsTruncated": False},
        ]
    )
    assert store.list_op("obj-", "/", 0) == 3
    store.client = _FakeS3Pages(
        [
            {
                "Contents": [{"Key": "obj-1"}, {"Key": "obj-2"}],
                "CommonPrefixes": [],
                "IsTruncated": True,
                "NextContinuationToken": "t",
            },
        ]
    )
    # cap reached on the first page: pagination stops
    assert store.list_op("obj-", "", 2) == 2
