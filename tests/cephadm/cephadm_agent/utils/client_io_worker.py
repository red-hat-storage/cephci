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
    steady read=<r> delete=<d>
                    - same, applying the read/write mix and/or the delete
                      ratio (per steady iteration, after the read/write op,
                      a previously written object is deleted with
                      probability <d>) until the next directive line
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
"""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
import time
import traceback

STATS_VERSION = 1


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
        steady [ read=<ratio> ] [ delete=<ratio> ]
        stop

    Override keys: fill_delta (bytes added to this worker's fill limit),
    read_ratio, delete_ratio. A bare mode word carries no overrides, so the
    worker keeps its current knob values.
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
        if mode == "steady" and "=" in token:
            key, _, raw = token.partition("=")
            try:
                if key == "read":
                    overrides["read_ratio"] = float(raw)
                elif key == "delete":
                    overrides["delete_ratio"] = float(raw)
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
        self.seq = 0

    def setup(self):
        os.makedirs(self.dir, exist_ok=True)

    def write(self, data):
        name = "obj-{0:08d}".format(self.seq)
        self.seq += 1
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


class S3Store(object):
    """Object IO through RGW (boto3)."""

    def __init__(self, cfg):
        import boto3  # noqa: imported here so other transports need no boto3

        s3cfg = cfg["s3"]
        self.client = boto3.client(
            "s3",
            endpoint_url=s3cfg["endpoint"],
            aws_access_key_id=s3cfg["access_key"],
            aws_secret_access_key=s3cfg["secret_key"],
            region_name=s3cfg.get("region", "us-east-1"),
        )
        self.bucket = s3cfg["bucket"]
        self.seq = 0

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
        name = "obj-{0:08d}".format(self.seq)
        self.seq += 1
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


class RadosStore(object):
    """rados CLI fallback (used when boto3 is unavailable on the client)."""

    def __init__(self, cfg):
        rcfg = cfg["rados"]
        self.pool = rcfg["pool"]
        self.prefix = rcfg.get("prefix", "")
        self.seq = 0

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
        name = "{0}obj-{1:08d}".format(self.prefix, self.seq)
        self.seq += 1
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

    def next_blob():
        return os.urandom(random.randint(size_lo, size_hi))

    stats = {
        "version": STATS_VERSION,
        "transport": cfg.get("transport", "nfs"),
        "pid": os.getpid(),
        "mode": mode,
        "started_at": time.time(),
        "updated_at": time.time(),
        "read_ratio": read_ratio,
        "delete_ratio": delete_ratio,
        "fill_ops_write": 0,
        "fill_bytes_written": 0,
        "steady_ops_read": 0,
        "steady_ops_write": 0,
        "steady_ops_delete": 0,
        "steady_bytes_read": 0,
        "steady_bytes_written": 0,
        "errors": 0,
        "last_error": "",
        "objects": 0,
    }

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
            stats["errors"] += 1
            stats["last_error"] = "init failed (attempt {0}/{1}): {2}".format(
                attempt, init_attempts, exc
            )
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

    # Stagger worker starts so 15-30 clients do not act in lockstep.
    time.sleep(random.uniform(0, float(cfg.get("start_jitter_max", 10))))
    last_stats = 0.0
    last_raw = None

    while True:
        raw, new_mode, overrides = read_directives(mode_file, mode)
        # apply a directive line exactly once: the fill bump must not
        # double-add while the same line sits in the mode file
        if raw is not None and raw != last_raw:
            last_raw = raw
            mode = new_mode
            if "fill_delta" in overrides:
                fill_limit += overrides["fill_delta"]
                stats["last_fill_bump_bytes"] = overrides["fill_delta"]
            if "read_ratio" in overrides:
                read_ratio = overrides["read_ratio"]
                stats["read_ratio"] = read_ratio
            if "delete_ratio" in overrides:
                delete_ratio = overrides["delete_ratio"]
                stats["delete_ratio"] = delete_ratio
        stats["mode"] = mode
        if mode == "stop":
            break

        try:
            if mode == "fill":
                if fill_limit and stats["fill_bytes_written"] >= fill_limit:
                    time.sleep(5)  # share written; wait for mode change
                else:
                    data = next_blob()
                    name = store.write(data)
                    stats["fill_ops_write"] += 1
                    stats["fill_bytes_written"] += len(data)
                    if name:
                        names.append(name)
                        # cap the index in fill mode too: names are only
                        # needed for the steady-mode read mix, and a long
                        # fill (fleet-scale suite: ~460k objects) would grow
                        # the list without bound
                        if len(names) > index_cap:
                            names.pop(0)
                        stats["objects"] = len(names)
            elif mode == "steady":
                if names and random.random() < read_ratio:
                    blob = store.read(random.choice(names))
                    stats["steady_ops_read"] += 1
                    stats["steady_bytes_read"] += len(blob)
                else:
                    data = next_blob()
                    name = store.write(data)
                    stats["steady_ops_write"] += 1
                    stats["steady_bytes_written"] += len(data)
                    if name:
                        names.append(name)
                        if len(names) > index_cap:
                            names.pop(0)
                        stats["objects"] = len(names)
                # delete stream: after the read/write op, with probability
                # delete_ratio retire one previously written object (the
                # read mix only ever targets live objects this way)
                if delete_ratio and names and random.random() < delete_ratio:
                    victim = random.choice(names)
                    store.delete(victim)
                    names.remove(victim)
                    stats["steady_ops_delete"] += 1
                    stats["objects"] = len(names)
        except Exception as exc:
            stats["errors"] += 1
            stats["last_error"] = str(exc)
            time.sleep(1)

        now = time.time()
        if now - last_stats >= stats_interval:
            stats["updated_at"] = now
            atomic_json(stats_file, stats)
            last_stats = now

    stats["updated_at"] = time.time()
    atomic_json(stats_file, stats)
    return 0


if __name__ == "__main__":
    sys.exit(main())
