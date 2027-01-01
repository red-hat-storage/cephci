#!/usr/bin/env python3
"""Client IO worker for the cephadm agent single-burst scale suites.

Runs on each client node under nohup; controlled by the controller through a
mode file (plain text):

    fill            - write objects/files until ``fill_bytes_limit`` logical
                      bytes are written by this worker, then idle awaiting a
                      mode change
    fill +<bytes>   - same, after bumping this worker's fill limit by
                      <bytes> (delta fill without a worker restart: the
                      accumulated ``fill_bytes_written`` carries over)
    steady          - mixed IO: ``read_ratio`` (default 0.7) reads of
                      previously written objects, the rest new writes
    steady read=<r> delete=<d> list=<l> burst=<on>/<off> size=<bytes> it=<n>
                    - same, applying the read/write mix, the delete ratio
                      (per steady iteration, after the read/write op, a
                      previously written object is deleted with probability
                      <d>), the listing ratio (with probability <l> the
                      iteration lists the namespace instead of a
                      read/write, timed under the "list" op type), a
                      burst/idle duty cycle (<on> seconds of ops then <off>
                      seconds idle, per op thread; both halves required),
                      and/or the write size for subsequent writes (the
                      ladder's small/large-file profiles) until the next
                      directive line; it=<n> is the ladder's iteration tag
                      (parsed but inert - it makes each iteration's raw
                      line distinct so the apply-once contract re-applies
                      `reset`)
    steady reset ...
                    - the bare `reset` token clears the rolling latency
                      rings so the following step's p99 describes that
                      step alone (A6 ladder; lifetime n/max/buckets kept)
    stop            - exit cleanly after writing final stats

Bare mode words keep the previous knob values; a line is applied once (when
the file content changes), so ``fill +<bytes>`` never double-adds.

Transports (selected by the controller via the config JSON):

    nfs     - plain file IO below a mounted NFS export (Ganesha -> CephFS)
    s3      - RGW via boto3 (installed by the suite when available)
    rados   - rados CLI fallback against the RGW EC data pool

The worker keeps a rolling stats JSON so the controller can watch progress
and verify the read/write/delete mix. Only the Python standard library is
required, except boto3 for the s3 transport.

Stats JSON v2 adds two blocks, refreshed at every ``stats_interval`` flush:

    latency      per op type (read/write/delete/list): rolling p50/p95/p99
                 over the last ``latency_ring_size`` samples plus a lifetime
                 log-bucket histogram (``bucket_ms`` edges; counts[i] = ops
                 faster than bucket_ms[i], the last entry = everything at or
                 above the final edge). Every op attempt is timed, failed
                 ones included - an op that dies on a 60 s timeout IS the
                 p99 signal, and excluding failures would keep percentiles
                 pristine through the outages the gates exist to catch.
    error_stats  per-class counters (timeout / conn_refused / auth /
                 client_error / server_error / other) and a last-N ring of
                 {t, op, class, error} entries for triage.

The v1 keys (``errors``, ``last_error``) stay; ``errors`` now mirrors
``error_stats.total`` so existing readers keep working. "list" ops carry no
traffic yet (they arrive with the listing mode) but the op type is declared
now so consumers can be written against one schema shape.

Concurrency (``concurrency`` config key, default 1): N op threads per
worker, each running the fill/steady op loop against the shared store. The
s3 transport sizes its boto3 connection pool to match and disables SDK
retries (``max_attempts=0`` - one total attempt; note botocore's standard
mode normalizes test_rgw_scale_pressure's ``max_attempts=1`` to
total_max_attempts=2, i.e. one hidden retry) so every attempt surfaces in
the latency/error stats exactly once - SDK retries would hide the transient
errors and distort the p99 the ladder gates watch. The main thread stays the director (mode file, apply-once
knob overrides, stats flush), so the mode-file contract and the v1 stats
keys behave identically at any concurrency, and ``concurrency`` is
recorded in the stats JSON. At concurrency=1 op ordering matches the old
inline loop (exact fill limits, no read/delete races); above 1, the fill
limit may overshoot by up to one object per thread, and a racing read can
surface a just-deleted object as a NoSuchKey error - documented
concurrency semantics, not bugs.

Workload profile knobs (config JSON, all optional):

    object_size / object_size_range
                    fixed or [lo, hi] random write sizes. Large payloads
                    (> 64 KiB) are built from a repeating 1 MiB random
                    seed block with a per-op salt instead of os.urandom
                    per op, so 64 MiB large-file streams (the ladder's
                    large-file profile is object_size=67108864) stay cheap
                    in CPU and RAM. NOTE: such payloads are compressible -
                    a pool with compression enabled would overstate
                    throughput (none of our shapes use one).
    shared_read_target / shared_read_size
                    hot-object mode (G6): every steady read targets this
                    one object instead of the random index. The worker
                    provisions it at init if missing (idempotent; across
                    the fleet the last writer wins) with shared_read_size
                    bytes (default 64 MiB). Reads of it count as steady
                    reads and additionally in ``steady_ops_read_hot`` so
                    the per-step amplification is visible.
    access_skew_alpha
                    Pareto rank-skew over the steady read index (A1.7):
                    1.0 (default) is uniform; larger values concentrate
                    reads on the head of the index (alpha ~= 7 gives an
                    80/20 split). Applies to reads only - delete victims
                    stay uniform.
    list_prefix / list_delimiter / list_cap
                    filters for the listing op: key/directory prefix
                    (default "obj-", the worker's own namespace), S3
                    delimiter for common-prefix grouping (ignored on
                    nfs/rados), and a per-op entry cap (0 = unbounded,
                    which is the G7 full-listing measurement).

Architecture (thread model, locking, stats pipeline, suite workflow) is
documented in tests/cephadm/cephadm_agent/CONTEXT.md, section "client_io_
worker architecture and workflow"; the semantics above are the contract.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import random
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from collections import deque

STATS_VERSION = 2

# stats v2: log2 bucket edges (ms) for the lifetime latency histogram.
# bucket_counts[i] counts ops faster than LATENCY_BUCKETS_MS[i]; the final
# count is everything at/above the last edge, so memory stays bounded over
# multi-day soaks. Module-level (not an attribute) so consumers can validate
# snapshots against the same edges the worker used.
LATENCY_BUCKETS_MS = [
    1,
    2,
    4,
    8,
    16,
    32,
    64,
    128,
    256,
    512,
    1024,
    2048,
    4096,
    8192,
    16384,
    32768,
    65536,
]

# op types carrying latency/error stats. "list" carries no traffic yet (it
# arrives with the listing mode) but declaring the schema now means
# consumers are written against one shape.
OP_TYPES = ("read", "write", "delete", "list")


class OpLatencyStats(object):
    """Per-op-type latency percentiles over a bounded ring of samples.

    Percentiles describe the last ``ring_size`` samples: a rolling view, so
    the multi-day soak trend gate sees degradation instead of a cumulative
    average frozen on early samples. The bucket histogram keeps the
    lifetime distribution shape at constant memory. Thread-safe for the
    upcoming per-worker concurrency knob.
    """

    def __init__(self, ring_size=4096):
        self._lock = threading.Lock()
        self._ring = {op: deque(maxlen=ring_size) for op in OP_TYPES}
        self._buckets = {op: [0] * (len(LATENCY_BUCKETS_MS) + 1) for op in OP_TYPES}
        self._n = {op: 0 for op in OP_TYPES}
        self._max = {op: 0.0 for op in OP_TYPES}

    def _bucket_index(self, seconds):
        ms = seconds * 1000.0
        for i, edge in enumerate(LATENCY_BUCKETS_MS):
            if ms < edge:
                return i
        return len(LATENCY_BUCKETS_MS)

    def record(self, op, seconds):
        with self._lock:
            self._ring[op].append(seconds)
            self._buckets[op][self._bucket_index(seconds)] += 1
            self._n[op] += 1
            if seconds > self._max[op]:
                self._max[op] = seconds

    @staticmethod
    def _pct(sorted_values, p):
        """Nearest-rank percentile - the convention the RGW suite's
        per-scenario percentiles already use, so client-side and RGW-suite
        numbers compare like for like."""
        if not sorted_values:
            return 0.0
        idx = min(int(len(sorted_values) * p), len(sorted_values) - 1)
        return sorted_values[idx]

    def snapshot(self):
        """Stats-JSON block: bucket edges once, per-op n/p50/p95/p99/max."""
        out = {"bucket_ms": list(LATENCY_BUCKETS_MS)}
        with self._lock:
            for op in OP_TYPES:
                samples = sorted(self._ring[op])
                out[op] = {
                    "n": self._n[op],
                    "p50": round(self._pct(samples, 0.50), 6),
                    "p95": round(self._pct(samples, 0.95), 6),
                    "p99": round(self._pct(samples, 0.99), 6),
                    "max": round(self._max[op], 6),
                    "bucket_counts": list(self._buckets[op]),
                }
        return out

    def reset(self):
        """Clear the rolling rings only (A6): the workload ladder needs
        per-step percentiles, and a ring holding the previous profile's
        last 4096 samples would smear p99 across steps. Lifetime counters
        (n, max, buckets) are kept - they are the drift-triage view."""
        with self._lock:
            for op in OP_TYPES:
                self._ring[op].clear()


# Error taxonomy (stats v2): audit T7 named timeout / conn-refused / 5xx /
# auth; client_error (other 4xx) and "other" keep the classes exhaustive so
# error_stats.total always equals the sum of the class counters.
ERROR_CLASSES = (
    "timeout",
    "conn_refused",
    "auth",
    "client_error",
    "server_error",
    "other",
)


def classify_error(exc):
    """Map an exception to an ERROR_CLASSES member.

    Introspection only (type name, message, HTTP status attributes) so
    classification works without botocore installed - the worker stays
    stdlib-only on nfs/rados transports - and stays unit-testable with
    plain fake exceptions. HTTP status, when present, wins: a 503 from a
    proxied RGW is a server error even when wrapped in a generic socket
    exception.
    """
    name = type(exc).__name__
    text = str(exc)
    code = None
    response = getattr(exc, "response", None)
    if isinstance(response, dict):
        meta = response.get("ResponseMetadata") or {}
        code = meta.get("HTTPStatusCode")
    if code is None:
        code = getattr(exc, "status", None)
    if code is None:
        code = getattr(exc, "status_code", None)
    if isinstance(code, int):
        if code in (401, 403):
            return "auth"
        if code >= 500:
            return "server_error"
        if code >= 400:
            return "client_error"
    lowered = name.lower()
    if "timeout" in lowered or "timed out" in text.lower():
        return "timeout"
    if "refused" in lowered or "refused" in text.lower():
        return "conn_refused"
    if "connection" in lowered or "connection" in text.lower():
        return "conn_refused"
    if "auth" in lowered:
        return "auth"
    return "other"


class ErrorStats(object):
    """Per-class error counters plus a last-N detail ring for triage."""

    def __init__(self, ring_size=16):
        self._lock = threading.Lock()
        self._classes = dict.fromkeys(ERROR_CLASSES, 0)
        self._recent = deque(maxlen=ring_size)
        self.total = 0

    def record(self, exc, op=""):
        """Count and ring-buffer one error; returns its class."""
        cls = classify_error(exc)
        entry = {
            "t": round(time.time(), 3),
            "op": op,
            "class": cls,
            "error": "{0}: {1}".format(type(exc).__name__, exc)[:200],
        }
        with self._lock:
            self._classes[cls] += 1
            self.total += 1
            self._recent.append(entry)
        return cls

    def snapshot(self):
        with self._lock:
            return {
                "total": self.total,
                "classes": dict(self._classes),
                "recent": list(self._recent),
            }


def timed_op(latency, op_type, fn, *args):
    """Run one store op, recording its latency whether it fails or not.

    Failed attempts are timed too: an op that dies on a 60 s timeout is
    precisely the p99 signal, and excluding failures would keep percentiles
    pristine through exactly the outages the gates exist to catch.
    """
    start = time.monotonic()
    try:
        return fn(*args)
    finally:
        latency.record(op_type, time.monotonic() - start)


def skewed_choice(rng, items, alpha):
    """Pick from ``items`` with a Pareto rank skew (A1.7); head is hottest.

    ``alpha`` = 1.0 is uniform; larger values concentrate picks on the
    head of the list (alpha ~= 7 gives an 80/20 split over the first 20%
    of the index). Bounded and pure, so the unit tests can pin the
    distribution with a seeded rng.
    """
    if not items:
        return None
    if alpha > 1.0:
        idx = int(len(items) * (1.0 - rng.random() ** (1.0 / alpha)))
        return items[min(idx, len(items) - 1)]
    return rng.choice(items)


def build_payload(seed_block, size):
    """Payload of exactly ``size`` bytes for one write (A1.5).

    Small payloads (<= 64 KiB, the small-file ladder profile) keep
    os.urandom per op. Larger ones repeat the 1 MiB random seed block with
    a per-op 32-byte salt - os.urandom at 64 MiB per op costs ~0.5 s of
    client CPU and RAM that the measured protocol path never sees. The
    repeating content is compressible; none of our shapes enable pool
    compression (docstring notes this).
    """
    if size <= 65536:
        return os.urandom(size)
    reps, rem = divmod(size, len(seed_block))
    blob = bytearray(seed_block * reps + seed_block[:rem])
    blob[:32] = os.urandom(32)
    return bytes(blob)


def load_json(path, default):
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return default


def atomic_json(path, data):
    tmp = "{0}.tmp".format(path)
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh)
        fh.write("\n")
    os.replace(tmp, path)


def parse_mode_line(value):
    """Parse one mode-file line -> (mode, overrides) (None, {} when invalid).

    Grammar (all knobs optional, order-free after the mode word):

        fill [ +<bytes> ]
        steady [ read=<ratio> ] [ delete=<ratio> ] [ list=<ratio> ]
               [ burst=<on_seconds>/<off_seconds> ] [ it=<n> ]
        stop

    Override keys: fill_delta (bytes added to this worker's fill limit),
    read_ratio, delete_ratio, list_ratio, burst_on, burst_off,
    write_size (bytes; the ladder's small/large-file profiles),
    ladder_iteration (the it=<n> tag - carried but ignored by the
    director: it exists so each ladder iteration's raw line differs and
    the apply-once contract re-applies `reset` per iteration), and
    reset_latency (the bare `reset` token clears the rolling latency
    rings so each ladder step's p99 describes that step alone). A bare
    mode word carries no overrides, so the worker keeps its current
    knob values. burst_on/burst_off are stored only when BOTH halves
    parse: a one-sided burst=<on> must never leave the director with
    burst_on but no burst_off.
    """
    parts = value.split()
    if not parts or parts[0] not in ("fill", "steady", "stop"):
        return None, {}
    mode = parts[0]
    overrides = {}
    i = 1
    while i < len(parts):
        token = parts[i]
        if mode == "fill":
            # "fill +<bytes>" (single token, what set_worker_mode writes)
            # and "fill + <bytes>" are both accepted
            if token.startswith("+") and len(token) > 1:
                try:
                    overrides["fill_delta"] = int(token[1:])
                except ValueError:
                    pass
                i += 1
                continue
            if token == "+" and i + 1 < len(parts):
                try:
                    overrides["fill_delta"] = int(parts[i + 1])
                except ValueError:
                    pass
                i += 2
                continue
        if mode == "steady" and token == "reset":
            overrides["reset_latency"] = True
            i += 1
            continue
        if mode == "steady" and "=" in token:
            key, _, raw = token.partition("=")
            if key == "burst":
                # both halves must parse before either is stored: a
                # one-sided burst=<on> would KeyError the director's
                # unconditional overrides["burst_off"] read and kill
                # every worker mid-soak
                on_raw, _, off_raw = raw.partition("/")
                try:
                    burst_on = float(on_raw)
                    burst_off = float(off_raw)
                except ValueError:
                    burst_on = burst_off = None
                if burst_on is not None and burst_off is not None:
                    overrides["burst_on"] = burst_on
                    overrides["burst_off"] = burst_off
            else:
                try:
                    if key == "read":
                        overrides["read_ratio"] = float(raw)
                    elif key == "delete":
                        overrides["delete_ratio"] = float(raw)
                    elif key == "list":
                        overrides["list_ratio"] = float(raw)
                    elif key == "size":
                        overrides["write_size"] = int(raw)
                    elif key == "it":
                        # ladder iteration tag - see the grammar note
                        overrides["ladder_iteration"] = int(raw)
                except ValueError:
                    pass
        i += 1
    return mode, overrides


def read_directives(path, current_mode):
    """(raw_line, mode, overrides); raw_line None keeps the previous mode.

    The raw line is returned so the caller can apply the overrides exactly
    once per distinct line (fill_delta must not double-add on re-reads).
    """
    try:
        with open(path, "r", encoding="utf-8") as fh:
            value = fh.read().strip()
    except OSError:
        return None, current_mode, {}
    mode, overrides = parse_mode_line(value)
    if mode is None:
        return None, current_mode, {}
    return value, mode, overrides


def read_mode(path, current):
    """Bare mode word (backward-compatible view of the mode file)."""
    _, mode, _ = read_directives(path, current)
    return mode


class NfsStore(object):
    """File-per-object IO below an NFS mount."""

    def __init__(self, cfg):
        self.dir = cfg["dir"]
        # itertools.count: next() is atomic, so concurrent op threads can
        # never generate the same object name (A1.2)
        self.seq = itertools.count()

    def setup(self):
        os.makedirs(self.dir, exist_ok=True)

    def write(self, data):
        name = "obj-{0:08d}".format(next(self.seq))
        tmp = os.path.join(self.dir, ".{0}.tmp".format(name))
        final = os.path.join(self.dir, name)
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, final)
        return name

    def put_named(self, name, data):
        """Write a caller-chosen name (hot-object provisioning)."""
        tmp = os.path.join(self.dir, ".{0}.tmp".format(name))
        final = os.path.join(self.dir, name)
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, final)
        return name

    def read(self, name):
        with open(os.path.join(self.dir, name), "rb") as fh:
            return fh.read()

    def delete(self, name):
        os.unlink(os.path.join(self.dir, name))

    def list_names(self, cap):
        try:
            names = [n for n in os.listdir(self.dir) if n.startswith("obj-")]
        except OSError:
            names = []
        return sorted(names)[:cap]

    def list_op(self, prefix, delimiter, cap):
        """Streaming listing (A1.4): count matching entries, never
        materializing the directory (G7's 1M/10M/100M axis). The
        delimiter argument is ignored on this transport."""
        count = 0
        try:
            with os.scandir(self.dir) as entries:
                for entry in entries:
                    if entry.name.startswith(prefix):
                        count += 1
                        if cap and count >= cap:
                            break
        except OSError:
            pass
        return count


class S3Store(object):
    """Object IO through RGW (boto3)."""

    def __init__(self, cfg):
        import boto3  # noqa: imported here so other transports need no boto3
        from botocore.config import Config

        s3cfg = cfg["s3"]
        # concurrency-sized pool, SDK retries fully off: the worker counts
        # and times every attempt itself (A1.2, mirroring the intent of
        # test_rgw_scale_pressure's client). NOTE: botocore's standard
        # retry mode normalizes that suite's max_attempts: 1 to
        # total_max_attempts: 2 - one hidden retry per op; max_attempts: 0
        # is the true single-attempt config, which is what an engine that
        # gates on per-attempt latency/error stats needs.
        max_pool = max(8, int(cfg.get("concurrency", 1)))
        self.client = boto3.client(
            "s3",
            endpoint_url=s3cfg["endpoint"],
            aws_access_key_id=s3cfg["access_key"],
            aws_secret_access_key=s3cfg["secret_key"],
            region_name=s3cfg.get("region", "us-east-1"),
            config=Config(
                connect_timeout=30,
                read_timeout=600,
                retries={"max_attempts": 0},
                max_pool_connections=max_pool,
            ),
        )
        self.bucket = s3cfg["bucket"]
        self.seq = itertools.count()

    def setup(self):
        self.setup_error = ""
        try:
            self.client.create_bucket(Bucket=self.bucket)
        except Exception as exc:
            # Do not fail here: re-runs hit an already-existing bucket too.
            # Remember the error for triage — if the S3 path is genuinely
            # broken (auth/endpoint/placement) list_names() below raises
            # with the real API error and init fails with that message.
            self.setup_error = str(exc)

    def write(self, data):
        name = "obj-{0:08d}".format(next(self.seq))
        self.client.put_object(Bucket=self.bucket, Key=name, Body=data)
        return name

    def put_named(self, name, data):
        self.client.put_object(Bucket=self.bucket, Key=name, Body=data)
        return name

    def read(self, name):
        resp = self.client.get_object(Bucket=self.bucket, Key=name)
        return resp["Body"].read()

    def delete(self, name):
        self.client.delete_object(Bucket=self.bucket, Key=name)

    def list_names(self, cap):
        names = []
        kwargs = {"Bucket": self.bucket}
        while len(names) < cap:
            resp = self.client.list_objects_v2(**kwargs)
            names.extend(obj["Key"] for obj in resp.get("Contents", []))
            if not resp.get("IsTruncated"):
                break
            kwargs["ContinuationToken"] = resp.get("NextContinuationToken")
        return names[:cap]

    def list_op(self, prefix, delimiter, cap):
        """Streaming listing (A1.4): paginate list_objects_v2 with the
        prefix/delimiter filters, counting entries across pages without
        materializing them. With a delimiter, rolled-up CommonPrefixes
        count as entries too (G7's prefix/delimiter axis)."""
        count = 0
        kwargs = {"Bucket": self.bucket, "Prefix": prefix}
        if delimiter:
            kwargs["Delimiter"] = delimiter
        while True:
            resp = self.client.list_objects_v2(**kwargs)
            count += len(resp.get("Contents", []))
            if delimiter:
                count += len(resp.get("CommonPrefixes", []))
            if not resp.get("IsTruncated"):
                return count
            if cap and count >= cap:
                return count
            kwargs["ContinuationToken"] = resp.get("NextContinuationToken")


class RadosStore(object):
    """rados CLI fallback (used when boto3 is unavailable on the client)."""

    def __init__(self, cfg):
        rcfg = cfg["rados"]
        self.pool = rcfg["pool"]
        self.prefix = rcfg.get("prefix", "")
        self.seq = itertools.count()

    def setup(self):
        pass

    def _rados(self, args):
        subprocess.run(
            ["rados", "-p", self.pool] + args,
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

    def write(self, data):
        name = "{0}obj-{1:08d}".format(self.prefix, next(self.seq))
        fd, path = tempfile.mkstemp(prefix="burst-")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            self._rados(["put", name, path])
        finally:
            os.unlink(path)
        return name

    def put_named(self, name, data):
        fd, path = tempfile.mkstemp(prefix="burst-")
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(data)
            self._rados(["put", name, path])
        finally:
            os.unlink(path)
        return name

    def read(self, name):
        fd, path = tempfile.mkstemp(prefix="burst-")
        os.close(fd)
        try:
            self._rados(["get", name, path])
            with open(path, "rb") as fh:
                return fh.read()
        finally:
            os.unlink(path)

    def delete(self, name):
        self._rados(["rm", name])

    def list_op(self, prefix, delimiter, cap):
        """Streaming listing (A1.4) over ``rados ls`` output, filtered by
        prefix client-side (the CLI has no server-side prefix flag) and
        never materialized. Delimiter is ignored on this transport."""
        count = 0
        try:
            proc = subprocess.Popen(
                ["rados", "-p", self.pool, "ls"],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
            )
        except OSError as exc:
            raise RuntimeError(
                "rados CLI unavailable on this client ({0}); install "
                "ceph-common on the client or use the s3 transport".format(exc)
            )
        try:
            for line in proc.stdout:
                if line.strip().startswith(prefix):
                    count += 1
                    if cap and count >= cap:
                        break
        finally:
            if proc.poll() is None:
                proc.terminate()
            proc.wait()
        return count

    def list_names(self, cap):
        try:
            out = subprocess.run(
                ["rados", "-p", self.pool, "ls"],
                check=True,
                capture_output=True,
                text=True,
            ).stdout
        except subprocess.CalledProcessError:
            return []
        except OSError as exc:
            # raise a self-explaining error instead of a bare
            # FileNotFoundError that hides the actual problem (the rados
            # CLI is not installed on bare client VMs)
            raise RuntimeError(
                "rados CLI unavailable on this client ({0}); install "
                "ceph-common on the client or use the s3 transport".format(exc)
            )
        names = [ln for ln in out.splitlines() if ln.startswith(self.prefix)]
        return sorted(names)[:cap]


def make_store(cfg):
    transport = cfg.get("transport", "nfs")
    if transport == "nfs":
        return NfsStore(cfg)
    if transport == "s3":
        return S3Store(cfg)
    if transport == "rados":
        return RadosStore(cfg)
    raise ValueError("unknown transport {0}".format(transport))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="worker config JSON")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    mode_file = cfg["mode_file"]
    stats_file = cfg["stats_file"]
    mode = cfg.get("mode", "fill")
    read_ratio = float(cfg.get("read_ratio", 0.7))
    delete_ratio = float(cfg.get("delete_ratio", 0.0))
    object_size = int(cfg.get("object_size", 4 * 1024 * 1024))
    # optional [min, max] byte range: every write picks a random size within
    # it (varied-size fills); ignored when absent, so existing configs that
    # set only object_size keep the fixed-size behaviour
    size_range = cfg.get("object_size_range")
    if size_range and len(size_range) == 2:
        size_lo = int(size_range[0])
        size_hi = int(size_range[1])
    else:
        size_lo = size_hi = object_size
    fill_limit = int(cfg.get("fill_bytes_limit", 0))
    index_cap = int(cfg.get("index_cap", 20000))
    stats_interval = float(cfg.get("stats_interval", 10))
    # stats v2 knobs: per-op-type latency ring and error-detail ring sizes
    # (bounded memory for multi-day soaks)
    latency = OpLatencyStats(int(cfg.get("latency_ring_size", 4096)))
    error_stats = ErrorStats(int(cfg.get("error_ring_size", 16)))
    # A1.2: op threads per worker (1 = the historical serial worker)
    concurrency = max(1, int(cfg.get("concurrency", 1)))
    # A1.3: hot-object mode (G6) - all steady reads target this object
    shared_target = str(cfg.get("shared_read_target") or "")
    shared_size = int(cfg.get("shared_read_size", 64 * 1024 * 1024))
    # A1.4: listing-op knobs (G7's 1M/10M/100M axis)
    list_prefix = str(cfg.get("list_prefix", "obj-"))
    list_delimiter = str(cfg.get("list_delimiter", ""))
    list_cap = int(cfg.get("list_cap", 0))
    # A1.7: Pareto rank-skew over the read index (1.0 = uniform)
    skew_alpha = float(cfg.get("access_skew_alpha", 1.0))
    # A1.5: large payloads repeat this 1 MiB random seed block instead of
    # paying os.urandom per op
    seed_block = os.urandom(min(max(size_hi, 1024), 1024 * 1024))
    # steady mix knobs settable from the mode file (director owns rebinding)
    list_ratio = 0.0
    burst_on = 0.0
    burst_off = 0.0
    # A6: write-size override for the ladder's small/large-file profiles
    # (0 = use the config's object_size / object_size_range)
    write_size = int(cfg.get("write_size", 0) or 0)

    def next_blob(rng):
        size = write_size if write_size else rng.randint(size_lo, size_hi)
        return build_payload(seed_block, size)

    stats = {
        "version": STATS_VERSION,
        "transport": cfg.get("transport", "nfs"),
        "concurrency": concurrency,
        "pid": os.getpid(),
        "mode": mode,
        "started_at": time.time(),
        "updated_at": time.time(),
        "read_ratio": read_ratio,
        "delete_ratio": delete_ratio,
        "list_ratio": list_ratio,
        "burst_on_s": burst_on,
        "burst_off_s": burst_off,
        "write_size": write_size,
        "fill_ops_write": 0,
        "fill_bytes_written": 0,
        "steady_ops_read": 0,
        "steady_ops_read_hot": 0,
        "steady_ops_write": 0,
        "steady_ops_delete": 0,
        "steady_ops_list": 0,
        "steady_list_entries": 0,
        "last_list_entries": 0,
        "steady_bytes_read": 0,
        "steady_bytes_written": 0,
        "errors": 0,
        "last_error": "",
        "objects": 0,
        "shared_read_target": shared_target,
        "shared_read_target_provisioned": False,
        "access_skew_alpha": skew_alpha,
        "latency": latency.snapshot(),
        "error_stats": error_stats.snapshot(),
    }

    def record_error(exc, op):
        """Count one op error in the taxonomy; keep the v1 keys in sync."""
        error_stats.record(exc, op)
        stats["errors"] = error_stats.total
        stats["last_error"] = "{0}: {1}".format(type(exc).__name__, exc)

    # Transport init can fail transiently right after a mass deployment
    # (ganesha still binding, rgw still picking up the period, ...), so
    # retry a bounded number of times before giving up. Whatever the
    # failure, record it in the stats file where the controller's failure
    # report can read it — an init-crash must never be silent (run
    # 249/test5 lost all 15 s3 workers this way).
    init_attempts = max(1, int(cfg.get("init_retries", 3)))
    init_retry_delay = float(cfg.get("init_retry_delay", 10))
    names = []
    store = None
    for attempt in range(1, init_attempts + 1):
        try:
            store = make_store(cfg)
            store.setup()
            names = store.list_names(index_cap)
            break
        except Exception as exc:
            error_stats.record(exc, "init")
            stats["errors"] = error_stats.total
            stats["last_error"] = "init failed (attempt {0}/{1}): {2}".format(
                attempt, init_attempts, exc
            )
            stats["latency"] = latency.snapshot()
            stats["error_stats"] = error_stats.snapshot()
            atomic_json(stats_file, stats)
            if attempt == init_attempts:
                sys.stderr.write(
                    "worker init failed after {0} attempt(s): {1}\n{2}".format(
                        init_attempts, exc, traceback.format_exc()
                    )
                )
                return 1
            time.sleep(init_retry_delay)
    stats["objects"] = len(names)
    setup_error = getattr(store, "setup_error", "")
    if setup_error:
        # non-fatal (usually 'bucket already exists'), kept for triage
        stats["last_error"] = "bucket setup: {0}".format(setup_error)

    if shared_target:
        # A1.3: provision the shared read target if missing. Idempotent:
        # across the fleet every worker that finds it absent writes it,
        # last writer wins. A provisioning failure is not fatal here - the
        # per-op read will surface it in the error taxonomy.
        try:
            store.read(shared_target)
        except Exception:
            try:
                store.put_named(shared_target, build_payload(seed_block, shared_size))
                stats["shared_read_target_provisioned"] = True
            except Exception as exc:
                record_error(exc, "init")

    # Stagger worker starts so 15-30 clients do not act in lockstep.
    time.sleep(random.uniform(0, float(cfg.get("start_jitter_max", 10))))

    # Concurrency (A1.2): op threads do the store IO while the main thread
    # stays the director - mode file, apply-once knob overrides, stats
    # flush - so the mode-file contract and the v1 stats keys behave
    # identically at any concurrency. At concurrency=1 the single op
    # thread keeps the old inline loop's ordering guarantees (exact fill
    # limits, no read/delete races).
    stats_lock = threading.Lock()
    index_lock = threading.Lock()
    stop_event = threading.Event()

    def fill_unit(rng):
        if fill_limit and stats["fill_bytes_written"] >= fill_limit:
            time.sleep(5)  # share written; wait for mode change
            return
        data = next_blob(rng)
        try:
            name = timed_op(latency, "write", store.write, data)
        except Exception as exc:
            record_error(exc, "write")
            time.sleep(1)
            return
        with stats_lock:
            stats["fill_ops_write"] += 1
            stats["fill_bytes_written"] += len(data)
        if name:
            with index_lock:
                # cap the index in fill mode too: names are only needed
                # for the steady-mode read mix, and a long fill
                # (fleet-scale suite: ~460k objects) would grow the list
                # without bound
                names.append(name)
                if len(names) > index_cap:
                    names.pop(0)
            with stats_lock:
                stats["objects"] = len(names)

    def steady_unit(rng):
        # A1.4: with probability list_ratio the iteration is a namespace
        # listing instead of a read/write (G7's admin/listing axis)
        if list_ratio and rng.random() < list_ratio:
            try:
                count = timed_op(
                    latency,
                    "list",
                    store.list_op,
                    list_prefix,
                    list_delimiter,
                    list_cap,
                )
            except Exception as exc:
                record_error(exc, "list")
                time.sleep(1)
                return
            with stats_lock:
                stats["steady_ops_list"] += 1
                stats["steady_list_entries"] += count
                stats["last_list_entries"] = count
            return
        with index_lock:
            if shared_target:
                # A1.3: hot-object mode - every read targets the shared
                # object, independent of the local index
                do_read = rng.random() < read_ratio
                target = shared_target
            else:
                do_read = bool(names) and rng.random() < read_ratio
                # A1.7: Pareto rank-skew over the read index
                target = skewed_choice(rng, names, skew_alpha) if do_read else None
        if do_read:
            try:
                blob = timed_op(latency, "read", store.read, target)
            except Exception as exc:
                record_error(exc, "read")
                time.sleep(1)
                return
            with stats_lock:
                stats["steady_ops_read"] += 1
                stats["steady_bytes_read"] += len(blob)
                if shared_target:
                    stats["steady_ops_read_hot"] += 1
        else:
            data = next_blob(rng)
            try:
                name = timed_op(latency, "write", store.write, data)
            except Exception as exc:
                record_error(exc, "write")
                time.sleep(1)
                return
            with stats_lock:
                stats["steady_ops_write"] += 1
                stats["steady_bytes_written"] += len(data)
            if name:
                with index_lock:
                    names.append(name)
                    if len(names) > index_cap:
                        names.pop(0)
                with stats_lock:
                    stats["objects"] = len(names)
        # delete stream: after the read/write op, with probability
        # delete_ratio retire one previously written object (the read mix
        # only ever targets live objects this way). The victim is removed
        # from the index before the op and restored if the delete fails,
        # so at concurrency > 1 two threads can never delete the same
        # name; a racing read may still surface a just-deleted object as
        # a NoSuchKey error - documented concurrency semantics.
        if delete_ratio and rng.random() < delete_ratio:
            with index_lock:
                if names:
                    victim = rng.choice(names)
                    names.remove(victim)
                else:
                    victim = None
            if victim is None:
                return
            try:
                timed_op(latency, "delete", store.delete, victim)
            except Exception as exc:
                with index_lock:
                    names.append(victim)
                record_error(exc, "delete")
                time.sleep(1)
                return
            with stats_lock:
                stats["steady_ops_delete"] += 1
                stats["objects"] = len(names)

    def op_thread():
        # own RNG: threads share nothing random, so concurrent draws never
        # interleave on one generator
        rng = random.Random()
        # A1.7: burst/idle duty-cycle state (steady only) - <on> seconds of
        # ops, then <off> seconds idle, repeating; 0/0 disables it
        burst_on_phase = True
        burst_deadline = None
        while not stop_event.is_set():
            current = mode
            if current == "stop":
                break
            if current == "steady" and (burst_on or burst_off):
                now = time.monotonic()
                if burst_deadline is None:
                    burst_deadline = now + (burst_on if burst_on_phase else burst_off)
                elif now >= burst_deadline:
                    burst_on_phase = not burst_on_phase
                    burst_deadline = now + (burst_on if burst_on_phase else burst_off)
                if not burst_on_phase:
                    stop_event.wait(min(0.5, burst_deadline - now))
                    continue
            else:
                burst_deadline = None
            try:
                if current == "fill":
                    fill_unit(rng)
                elif current == "steady":
                    steady_unit(rng)
                else:
                    time.sleep(0.5)
            except Exception as exc:
                # a bug in a unit, not an op error: keep the thread alive
                # but make it visible in the error taxonomy
                record_error(exc, "loop")
                time.sleep(1)

    threads = [
        threading.Thread(target=op_thread, name="client-io-op-%d" % i, daemon=True)
        for i in range(concurrency)
    ]
    for t in threads:
        t.start()

    last_stats = 0.0
    last_raw = None
    try:
        while True:
            raw, new_mode, overrides = read_directives(mode_file, mode)
            # apply a directive line exactly once: the fill bump must not
            # double-add while the same line sits in the mode file. Knobs
            # are rebound BEFORE the mode so an op thread can never see
            # the new mode with the previous step's mix (e.g. steady with
            # list_ratio still 0 would run read/write ops mid-listing-step).
            if raw is not None and raw != last_raw:
                last_raw = raw
                if "fill_delta" in overrides:
                    fill_limit += overrides["fill_delta"]
                    stats["last_fill_bump_bytes"] = overrides["fill_delta"]
                if "read_ratio" in overrides:
                    read_ratio = overrides["read_ratio"]
                    stats["read_ratio"] = read_ratio
                if "delete_ratio" in overrides:
                    delete_ratio = overrides["delete_ratio"]
                    stats["delete_ratio"] = delete_ratio
                if "list_ratio" in overrides:
                    list_ratio = overrides["list_ratio"]
                    stats["list_ratio"] = list_ratio
                if "burst_on" in overrides:
                    burst_on = overrides["burst_on"]
                    burst_off = overrides["burst_off"]
                    stats["burst_on_s"] = burst_on
                    stats["burst_off_s"] = burst_off
                if "write_size" in overrides:
                    write_size = overrides["write_size"]
                    stats["write_size"] = write_size
                if overrides.get("reset_latency"):
                    # A6 ladder: per-step p99 - clear the rolling rings
                    # (lifetime n/max/buckets are kept for drift triage)
                    latency.reset()
                mode = new_mode
            stats["mode"] = mode
            if mode == "stop":
                break
            now = time.time()
            if now - last_stats >= stats_interval:
                with stats_lock:
                    stats["updated_at"] = now
                    stats["latency"] = latency.snapshot()
                    stats["error_stats"] = error_stats.snapshot()
                    atomic_json(stats_file, stats)
                last_stats = now
            time.sleep(0.2)  # mode-file poll cadence
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=30)

    stats["updated_at"] = time.time()
    with stats_lock:
        stats["latency"] = latency.snapshot()
        stats["error_stats"] = error_stats.snapshot()
        atomic_json(stats_file, stats)
    return 0


if __name__ == "__main__":
    sys.exit(main())
