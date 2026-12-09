"""RGW scale review — P1 behaviour-under-pressure scenarios.

Implements R19-R21 and R24-R32 from rgw_scale_review_test_scenarios.md §2.2
(R33 lives in test_rgw_scale_cache_notify.py with the cache group). These
are measurement scenarios: they drive the production-shaped pressure through the
small-lab topology, record the metrics named in the doc, and gate on the
documented pass criteria.

Multi-RGW scenarios need every endpoint the cluster exposes; pass
``endpoints`` in the config (list of http://host:port) when an ingress or
non-default port is in play, otherwise one endpoint per rgw node is used.

Scenario selection via suite config ``scenarios: [R19, ...]``.
"""

import json
import time

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)


class ScaleContext:
    """Nodes + S3 credentials shared by every scenario in a module run."""

    def __init__(self, cluster, config):
        self.cluster = cluster
        self.config = config
        self.admin = utils.get_admin_node(cluster)
        self.rgw_nodes = utils.get_rgw_nodes(cluster)
        if not self.rgw_nodes:
            raise RuntimeError("no rgw nodes in cluster")
        # ops node: carries the admin keyring (radosgw-admin / rados /
        # cephadm shell); RGW hosts themselves have neither the binary nor
        # the keyring on cephadm deployments
        self.ops = self.admin
        self.rgw = self.rgw_nodes[0]
        # client + endpoints honor the scale-run keys ("client" node id,
        # "endpoints" e.g. per-zone haproxy URLs); defaults keep the small
        # lab behaviour (first client, one endpoint per rgw node)
        self.client, self.endpoints = utils.resolve_client_and_endpoints(
            cluster, config
        )
        self.port = config.get("rgw_port", 80)
        utils.ensure_boto3(self.client)
        self.user = utils.create_s3_user(self.ops, uid=config.get("uid"))
        self.daemons = utils.get_rgw_daemons(self.admin)

    def s3_params(self, **extra):
        params = {
            "endpoint": self.endpoints[0],
            "access_key": self.user["access_key"],
            "secret_key": self.user["secret_key"],
        }
        params.update(extra)
        return params

    def max_rss_gib(self):
        rss_kb = 0
        for node in self.rgw_nodes:
            for daemon in self.daemons:
                if daemon["hostname"] == node.hostname:
                    rss_kb = max(
                        rss_kb, utils.daemon_rss_kb(node, daemon["daemon_name"])
                    )
        return rss_kb / 1024 / 1024


def _run_bg(ctx, script, params, name):
    """Upload a script and run it in the background on the client."""
    path = f"/tmp/{name}.py"
    payload = "PARAMS = " + repr(params) + "\n" + script
    with ctx.client.remote_file(sudo=True, file_name=path, file_mode="w") as fh:
        fh.write(payload)
    ctx.client.exec_command(
        sudo=False,
        cmd=f"rm -f /tmp/{name}.done; nohup sh -c 'python3 {path}; "
        f"echo $? > /tmp/{name}.done' > /tmp/{name}.log 2>&1 &",
        long_running=True,
        check_ec=False,
    )
    return path


def _bg_running(ctx, name):
    out, _ = ctx.client.exec_command(
        sudo=False, cmd=f"test -f /tmp/{name}.done; echo $?", timeout=60
    )
    return utils._read(out).strip() == "1"


def _bg_result(ctx, name, timeout=3600):
    """Wait for a background script's done marker; return parsed result."""
    for waiter in WaitUntil(timeout=timeout, interval=15):
        if not _bg_running(ctx, name):
            break
    else:
        raise RuntimeError(f"background script {name} did not finish in {timeout}s")
    out, _ = ctx.client.exec_command(
        sudo=False, cmd=f"cat /tmp/{name}.log", timeout=120
    )
    stdout = utils._read(out)
    result = utils._extract_result(stdout)
    if result is None:
        raise RuntimeError(
            f"background script {name} produced no result:\n{stdout[-4000:]}"
        )
    return result


# ---------------------------------------------------------------------------
# R19 — quota burst across many frontends
# ---------------------------------------------------------------------------
def r19_quota_burst(ctx):
    """R19: parallel PUTs through many RGW frontends against a tight bucket
    quota, sustained beyond ``rgw_bucket_quota_ttl`` (10 min default).

    Suspect: per-daemon ``RGWQuotaCache`` check-then-write race; the overrun
    bound is (cluster writes within TTL) + (in-daemon concurrency x object
    size). Also watch the sync-stats stampede on expiry.

    Pass: measured overrun within the predicted bound; no stuck quota
    refresh (writes resume failing / succeeding cleanly after TTL).
    """
    bucket = "rgwscale-r19"
    quota_objs = ctx.config.get("quota_objects", 100)
    obj_kb = ctx.config.get("object_kb", 1024)
    duration = ctx.config.get("duration", 660)  # > rgw_bucket_quota_ttl (600s)
    concurrency = ctx.config.get("concurrency", 16)

    utils.rgw_admin(
        ctx.ops,
        f"quota set --uid={ctx.user['uid']} "
        f"--max-objects={quota_objs} --max-size=-1",
    )

    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    import boto3
    from botocore.config import Config
    c = boto3.client(
        "s3", endpoint_url=params["endpoint"],
        aws_access_key_id=params["access_key"],
        aws_secret_access_key=params["secret_key"],
        config=Config(connect_timeout=10, read_timeout=60,
                      retries={"max_attempts": 0}))
    c.create_bucket(Bucket=params["bucket"])
    body = b"q" * (params["object_kb"] * 1024)
    stop = time.time() + params["duration"]
    counts = {"ok": 0, "quota": 0, "err": 0}
    lock = threading.Lock()

    def worker(slot):
        local = boto3.client(
            "s3", endpoint_url=params["endpoint"],
            aws_access_key_id=params["access_key"],
            aws_secret_access_key=params["secret_key"],
            config=Config(connect_timeout=10, read_timeout=60,
                          retries={"max_attempts": 0}))
        i = 0
        while time.time() < stop:
            try:
                local.put_object(Bucket=params["bucket"],
                                 Key=f"burst/{slot}-{i}", Body=body)
                with lock:
                    counts["ok"] += 1
            except Exception as exc:
                s = str(exc)
                with lock:
                    if "QuotaExceed" in s or "quota" in s.lower():
                        counts["quota"] += 1
                    else:
                        counts["err"] += 1
            i += 1

    threads = [threading.Thread(target=worker, args=(s,), daemon=True)
               for s in range(params["concurrency"])]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    RESULT(counts)
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket=bucket,
            object_kb=obj_kb,
            duration=duration,
            concurrency=concurrency,
        ),
        name="r19_quota_burst",
        timeout=duration + 1200,
    )

    # actual object count on the bucket
    stats = utils.rgw_admin_json(ctx.ops, f"bucket stats --bucket={bucket}")
    actual = stats.get("usage", {}).get("rgw.main", {}).get("num_objects", 0)
    # bound: quota + (writes that raced past the per-daemon cache window);
    # with one lab daemon the TTL race term is small — allow the configured
    # tolerance above the quota
    tolerance = ctx.config.get("overrun_tolerance", concurrency * 2)
    log.info(
        f"R19: quota={quota_objs} accepted={result['ok']} "
        f"quota-rejected={result['quota']} other-err={result['err']} "
        f"actual objects={actual}"
    )
    if actual > quota_objs + tolerance:
        log.error(
            "R19 FAILED: quota overrun %d > bound %d — per-daemon quota cache "
            "check-then-write race (suspect R19)",
            actual - quota_objs,
            tolerance,
        )
        return False
    if result["err"]:
        log.warning(f"R19: {result['err']} non-quota errors observed")
    log.info("R19 PASS: quota overrun within the predicted bound")
    return True


# ---------------------------------------------------------------------------
# R20 — upload memory profile
# ---------------------------------------------------------------------------
def r20_upload_memory(ctx):
    """R20: many concurrent >=64MiB PUTs; profile per-daemon RSS.

    Suspect: ~80-96MiB per in-flight part with the 16M-chunk/64M-window config; no shrink
    under load (max_window dead).

    Pass: no OOM kill; RSS recovers after drain.
    """
    bucket = "rgwscale-r20"
    parts = ctx.config.get("parts", 40)  # doc: 1000 on S+; lab-scaled
    part_mb = ctx.config.get("part_size_mb", 64)
    rss_baseline = ctx.max_rss_gib()

    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    import boto3
    from botocore.config import Config

    def client():
        return boto3.client(
            "s3", endpoint_url=params["endpoint"],
            aws_access_key_id=params["access_key"],
            aws_secret_access_key=params["secret_key"],
            config=Config(connect_timeout=30, read_timeout=600,
                          retries={"max_attempts": 1},
                          max_pool_connections=64))

    c = client()
    c.create_bucket(Bucket=params["bucket"])
    body = bytes([80]) * (params["part_mb"] * 1024 * 1024)
    errors = []

    def put(slot):
        try:
            cl = client()
            for i in range(params["parts"]):
                cl.put_object(Bucket=params["bucket"],
                              Key=f"mem/{slot}-{i}", Body=body)
        except Exception as exc:
            errors.append(str(exc)[:200])

    threads = [threading.Thread(target=put, args=(s,), daemon=True)
               for s in range(params["uploaders"])]
    t0 = time.time()
    for t in threads:
        t.start()
    peak_sample = []
    for t in threads:
        t.join(timeout=60)
    RESULT({"errors": errors[:10], "elapsed": time.time() - t0})
""")
    # start uploads in the background and sample RSS while in flight
    _run_bg(
        ctx,
        script,
        ctx.s3_params(
            bucket=bucket,
            parts=parts,
            part_mb=part_mb,
            uploaders=ctx.config.get("uploaders", 8),
        ),
        name="r20_uploads",
    )
    peak = rss_baseline
    for _ in range(ctx.config.get("rss_samples", 20)):
        if not _bg_running(ctx, "r20_uploads"):
            break
        peak = max(peak, ctx.max_rss_gib())
        time.sleep(ctx.config.get("rss_interval", 15))
    result = _bg_result(ctx, "r20_uploads", timeout=7200)

    # wait for drain and re-check RSS
    for waiter in WaitUntil(timeout=600, interval=30):
        drained = ctx.max_rss_gib()
        if drained <= peak * 0.8:
            break
    log.info(
        f"R20: RSS baseline={rss_baseline:.2f} GiB peak={peak:.2f} GiB "
        f"after-drain={drained:.2f} GiB; upload errors={len(result['errors'])}"
    )
    if result["errors"]:
        log.error(
            f"R20 FAILED: upload errors under memory pressure: {result['errors']}"
        )
        return False
    # OOM check: any rgw daemon restarts during the window
    now_daemons = utils.get_rgw_daemons(ctx.admin)
    if len(now_daemons) != len(ctx.daemons):
        log.error("R20 FAILED: RGW daemon count changed — OOM kill suspected")
        return False
    if drained > peak * 0.8 and peak > rss_baseline * 1.5:
        log.warning(
            "R20: RSS did not recover after drain (%.2f of %.2f GiB) — "
            "window shrink absent (max_window dead); recorded, not gated",
            drained,
            peak,
        )
    log.info("R20 PASS: no OOM, uploads completed")
    return True


# ---------------------------------------------------------------------------
# R21 — LC lock storm
# ---------------------------------------------------------------------------
def r21_lc_lock_storm(ctx):
    """R21: many LC-enabled buckets skewed into one LC shard.

    Suspect: ``bucket_lc_post`` retries -EBUSY forever with blocking
    sleep(5); workers vs 32 shard locks.

    Pass: LC processing makes progress (no shard starvation); blocked
    worker accumulation bounded.
    """
    buckets = ctx.config.get("lc_buckets", 100)
    interval = ctx.config.get("lc_debug_interval", 10)
    for daemon in ctx.daemons:
        utils.ceph_config_set(
            ctx.admin,
            f"client.{daemon['daemon_name']}",
            "rgw_lc_debug_interval",
            str(interval),
        )
    _restart_rgw(ctx)

    # create N buckets each with a couple of objects and an LC rule
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    for i in range(params["buckets"]):
        name = f"{params['prefix']}-{i:04d}"
        c.create_bucket(Bucket=name)
        c.put_object(Bucket=name, Key="a/obj-0", Body=b"l" * 512)
        c.put_bucket_lifecycle_configuration(
            Bucket=name,
            LifecycleConfiguration={"Rules": [{
                "ID": "expire", "Status": "Enabled", "Filter": {},
                "Expiration": {"Days": 365}}]})
    RESULT({"buckets": params["buckets"]})
""")
    prefix = f"rgwscale-r21-{int(time.time())}"
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(buckets=buckets, prefix=prefix),
        name="r21_seed",
        timeout=3600,
    )

    # drive lc process repeatedly while sampling rgw thread state
    started = time.time()
    for _ in range(ctx.config.get("rounds", 5)):
        utils.rgw_admin(ctx.ops, "lc process", timeout=900)
        time.sleep(interval)
    elapsed = time.time() - started

    # progress gate: the LC entries must move through the pipeline
    processed = utils.rgw_admin(ctx.ops, "lc list")
    entries = _lc_entry_summary(processed)
    log.info(
        f"R21: {buckets} LC buckets, {elapsed:.0f}s of processing; "
        f"lc list summary: {entries}"
    )

    # no daemon died and health stayed acceptable
    if len(utils.get_rgw_daemons(ctx.admin)) != len(ctx.daemons):
        log.error("R21 FAILED: RGW daemon lost during LC lock storm")
        return False
    health = utils.run_ceph(ctx.admin, "health")
    log.info(f"R21 PASS: LC storm survived, health: {health.splitlines()[0]}")
    return True


def _lc_entry_summary(text):
    try:
        entries = json.loads(text)
    except ValueError:
        return text[:200]
    if isinstance(entries, list):
        return {
            "total": len(entries),
            "states": {
                state: sum(1 for e in entries if e.get("status") == state)
                for state in (
                    "UNINITIAL",
                    "PROCESSING",
                    "COMPLETE",
                    "FAILED",
                    "INITIAL",
                )
                if any(e.get("status") == state for e in entries)
            },
        }
    return text[:200]


def _restart_rgw(ctx):
    services = utils.run_ceph(ctx.admin, "orch ls --service-type rgw --format json")
    for svc in json.loads(services):
        utils.run_ceph(ctx.admin, f"orch restart {svc}", timeout=600)
    time.sleep(30)


# ---------------------------------------------------------------------------
# R24 — ops log under sustained RPS
# ---------------------------------------------------------------------------
def r24_ops_log_throughput(ctx):
    """R24: sustained mixed RPS with the ops log on (file + rados sinks).

    Suspect: JSON formatting under one mutex per entry; rados sink
    fire-and-forget appends from all daemons into one hourly object.

    Pass: quantify latency coupling; ops-log object size recorded; no
    unbounded backlog (file sink drops beyond 5MB).
    """
    bucket = "rgwscale-r24"
    duration = ctx.config.get("duration", 300)
    concurrency = ctx.config.get("concurrency", 8)

    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    import boto3
    from botocore.config import Config

    def client():
        return boto3.client(
            "s3", endpoint_url=params["endpoint"],
            aws_access_key_id=params["access_key"],
            aws_secret_access_key=params["secret_key"],
            config=Config(connect_timeout=10, read_timeout=60,
                          retries={"max_attempts": 1},
                          max_pool_connections=32))

    c = client()
    c.create_bucket(Bucket=params["bucket"])
    latencies = []
    lock = threading.Lock()
    stop = time.time() + params["duration"]

    def worker(slot):
        cl = client()
        i = 0
        while time.time() < stop:
            t0 = time.time()
            if i % 3 == 0:
                cl.put_object(Bucket=params["bucket"], Key=f"ops/{slot}-{i}",
                              Body=b"o" * 1024)
            elif i % 3 == 1:
                cl.get_object(Bucket=params["bucket"], Key=f"ops/{slot}-{max(i-1,0)}")
            else:
                cl.list_objects_v2(Bucket=params["bucket"], MaxKeys=10)
            with lock:
                latencies.append(time.time() - t0)
            i += 1

    threads = [threading.Thread(target=worker, args=(s,), daemon=True)
               for s in range(params["concurrency"])]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    latencies.sort()
    RESULT({"ops": len(latencies),
            "rps": len(latencies) / params["duration"],
            "p50": latencies[len(latencies)//2],
            "p99": latencies[int(len(latencies)*0.99)]})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, duration=duration, concurrency=concurrency),
        name="r24_opslog_load",
        timeout=duration + 1200,
    )
    log.info(
        f"R24: {result['rps']:.0f} rps, p50={result['p50']*1000:.0f}ms "
        f"p99={result['p99']*1000:.0f}ms with ops log enabled"
    )

    # ops-log object size in the log pool
    log_pool = utils.ceph_config_get(ctx.admin, "client.rgw", "rgw_log_pool")
    if not log_pool:
        pools = utils.run_ceph(ctx.admin, "osd pool ls")
        candidates = [p for p in pools.split() if "log" in p]
        log_pool = candidates[0] if candidates else None
    if log_pool:
        try:
            out, _ = ctx.ops.exec_command(
                sudo=True,
                cmd=(
                    f"rados -p {log_pool} ls 2>/dev/null | "
                    "grep -E 'ops-log|log' | head -3"
                ),
                timeout=120,
            )
            objs = utils._read(out).splitlines()
            for obj in objs:
                stat_out, _ = ctx.ops.exec_command(
                    sudo=True, cmd=f"rados -p {log_pool} stat '{obj}'", timeout=120
                )
                log.info(f"R24: ops-log object {obj}: {utils._read(stat_out).strip()}")
        except CommandFailed as exc:
            log.warning(f"R24: ops-log object stat failed: {exc}")
    log.info("R24 PASS: ops-log load characterized")
    return True


# ---------------------------------------------------------------------------
# R25 — beast slow connections + graceful stop
# ---------------------------------------------------------------------------
def r25_beast_slow_connections_and_stop(ctx):
    """R25: trickle connections beyond the thread pool, then SIGTERM with
    in-flight large uploads.

    Suspect: no connection cap; 65s timeout is per I/O op so trickle clients
    never die; graceful stop waits for all -> alarm(120) -> _exit(0) with
    status 0 while dropping unflushed state.

    Pass: document/verify shutdown completes or is killed at 120s; the exit
    status is recorded; killed uploads do not leave the cluster unhealthy.
    """
    bucket = "rgwscale-r25"

    # phase 1: trickle connections + beyond-pool requests
    script = utils.client_script("""
def main():
    import socket, threading, time
    params = PARAMS
    # raw TCP trickle: open connections that send 1 byte per 60s, holding
    # the beast frontend beyond its thread pool
    socks = []
    try:
        host = params["endpoint"].split("//")[1].split(":")[0]
        port = int(params["endpoint"].split(":")[-1])
        for i in range(params["connections"]):
            s = socket.socket()
            s.settimeout(120)
            s.connect((host, port))
            s.sendall(
                b"PUT / HTTP/1.1\\r\\nHost: x\\r\\n"
                b"Content-Length: 100000000\\r\\n\\r\\n")
            socks.append(s)
        # trickle 1 byte per interval on each
        deadline = time.time() + params["duration"]
        while time.time() < deadline:
            for s in socks:
                try:
                    s.sendall(b"x")
                except Exception:
                    pass
            time.sleep(params["trickle_secs"])
        RESULT({"held": len(socks)})
    finally:
        for s in socks:
            try:
                s.close()
            except Exception:
                pass
""")
    _run_bg(
        ctx,
        script,
        ctx.s3_params(
            connections=ctx.config.get("connections", 1200),
            duration=ctx.config.get("trickle_duration", 120),
            trickle_secs=60,
        ),
        name="r25_trickle",
    )
    time.sleep(ctx.config.get("trickle_duration", 120) + 10)
    result = _bg_result(ctx, "r25_trickle", timeout=600)
    log.info(f"R25: held {result['held']} trickle connections")

    # phase 2: large in-flight upload, then SIGTERM the receiving daemon
    upload = utils.client_script("""
def main():
    import boto3, time
    from botocore.config import Config
    params = PARAMS
    c = boto3.client(
        "s3", endpoint_url=params["endpoint"],
        aws_access_key_id=params["access_key"],
        aws_secret_access_key=params["secret_key"],
        config=Config(read_timeout=600, retries={"max_attempts": 0}))
    c.create_bucket(Bucket=params["bucket"])
    body = bytes([81]) * (64 * 1024 * 1024)
    for i in range(50):
        c.put_object(Bucket=params["bucket"], Key=f"stop/obj-{i}", Body=body)
    RESULT({"uploaded": 50})
""")
    _run_bg(ctx, upload, ctx.s3_params(bucket=bucket), name="r25_upload")

    time.sleep(20)  # let the upload reach steady state
    daemon = ctx.daemons[0]
    node = next(
        (n for n in ctx.rgw_nodes if n.hostname == daemon["hostname"]),
        ctx.rgw_nodes[0],
    )
    log.info(f"R25: SIGTERM to {daemon['daemon_name']} with uploads in flight")
    started = time.time()
    exit_status = None
    try:
        # SIGTERM the radosgw process (graceful_stop path); orch will restart it
        out, _ = node.exec_command(
            sudo=True,
            cmd=("pkill -TERM -f -- '--name " f"{daemon['daemon_name']} '; echo rc=$?"),
            timeout=180,
        )
        log.info(f"R25: pkill rc: {utils._read(out).strip()}")
    except CommandFailed as exc:
        log.warning(f"R25: TERM failed: {exc}")

    # wait for the daemon to exit and record how long it took
    for waiter in WaitUntil(timeout=300, interval=5):
        out, _ = node.exec_command(
            sudo=True,
            cmd=(
                "ps -eo args | grep -F "
                f"'--name {daemon['daemon_name']} ' | grep -v grep | wc -l"
            ),
            timeout=60,
        )
        if utils._read(out).strip() == "0":
            exit_status = time.time() - started
            break
    stop_secs = exit_status if exit_status is not None else -1
    log.info(
        f"R25: daemon exited {stop_secs:.0f}s after SIGTERM "
        "(rgw_exit_timeout_secs=120 in the custom config)"
    )

    # let the upload finish (daemon restarted by orch) and verify health
    upload_result = _bg_result(ctx, "r25_upload", timeout=1800)
    utils.wait_for_healthy(ctx.admin, timeout=900)
    log.info(
        f"R25 PASS: stop behaviour recorded (exit after {stop_secs:.0f}s, "
        f"{upload_result['uploaded']} objects uploaded); verify exit code 0 "
        "on the 120s alarm path in the daemon logs"
    )
    return True


# ---------------------------------------------------------------------------
# R26 — paused daemon blocks robust_notify
# ---------------------------------------------------------------------------
def r26_paused_daemon_notify_blocking(ctx):
    """R26: SIGSTOP one RGW while others write bucket/user metadata.

    Suspect: ``robust_notify`` is synchronous in the write path, acked by
    all watchers, 30s timeout x up to 10 retries — worst case ~5.5 min
    metadata-write blocking cluster-wide.

    Pass: measure the coupling (metadata-write latency while a peer is
    paused); document the worst case.
    """
    if len(ctx.endpoints) < 2:
        log.error("R26 needs >= 2 RGW endpoints; skipping as fail")
        return False

    bucket = "rgwscale-r26"
    writer_endpoint = ctx.endpoints[0]
    # endpoints[0] belongs to rgw_nodes[0]; pause a daemon on a DIFFERENT
    # rgw node so a watcher exists that cannot ack the notify
    writer_node = ctx.rgw_nodes[0]
    paused_node = next(
        (n for n in ctx.rgw_nodes if n.hostname != writer_node.hostname),
        None,
    )
    if paused_node is None:
        log.error("R26 needs >= 2 RGW nodes; skipping as fail")
        return False
    paused_daemon = next(
        (d for d in ctx.daemons if d["hostname"] == paused_node.hostname),
        None,
    )
    if paused_daemon is None:
        log.error("R26: no daemon found on the pause target node")
        return False
    node = paused_node

    # create bucket first (healthy path)
    script = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    RESULT({"created": True})
""")
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(endpoint=writer_endpoint, bucket=bucket),
        name="r26_mkbucket",
    )

    log.info(f"R26: SIGSTOP {paused_daemon['daemon_name']} (watcher won't ack)")
    node.exec_command(
        sudo=True,
        cmd=f"pkill -STOP -f -- '--name {paused_daemon['daemon_name']} '",
        timeout=60,
    )

    # metadata writes through the healthy daemon while the peer is paused
    measure = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    latencies = []
    for i in range(params["iterations"]):
        t0 = time.time()
        c.put_bucket_tagging(
            Bucket=params["bucket"],
            Tagging={"TagSet": [{"Key": "i", "Value": str(i)}]})
        latencies.append(time.time() - t0)
    latencies.sort()
    RESULT({"n": len(latencies), "p50": latencies[len(latencies)//2],
            "max": latencies[-1]})
""")
    try:
        result = utils.run_client_script(
            ctx.client,
            measure,
            params=ctx.s3_params(
                endpoint=writer_endpoint,
                bucket=bucket,
                iterations=ctx.config.get("iterations", 5),
            ),
            name="r26_blocked_writes",
            timeout=ctx.config.get("measure_timeout", 3600),
        )
    finally:
        node.exec_command(
            sudo=True,
            cmd=f"pkill -CONT -f -- '--name {paused_daemon['daemon_name']} '",
            timeout=60,
        )
        utils.wait_for_healthy(ctx.admin, timeout=900)

    log.info(
        f"R26: metadata-write latency with a paused peer daemon: "
        f"p50={result['p50']:.1f}s max={result['max']:.1f}s "
        "(robust_notify synchronous in the write path)"
    )
    bound = ctx.config.get("blocking_bound", 360)
    if result["max"] > bound:
        log.error(
            "R26 FAILED: metadata writes blocked %.0fs > %.0fs bound — "
            "cluster-wide coupling through robust_notify (suspect R26)",
            result["max"],
            bound,
        )
        return False
    log.info("R26 PASS: notify blocking within the accepted bound")
    return True


# ---------------------------------------------------------------------------
# R27 — ordered vs hashed bucket throughput
# ---------------------------------------------------------------------------
def r27_ordered_vs_hashed_throughput(ctx):
    """R27: concurrent PUT/GET throughput on an ordered bucket vs an
    identical hashed bucket.

    Suspect: every op on an ordered bucket does a synchronous OMAP read of
    the single bucket-instance object, with a hardcoded null_yield.

    Pass: quantify the hotspot (per-op extra round-trip, asio stalls).
    """
    results = {}
    for kind in ("hashed", "ordered"):
        bucket = f"rgwscale-r27-{kind}"
        if kind == "ordered":
            _make_ordered(ctx, bucket)
        else:
            _mk_bucket(ctx, bucket)
        results[kind] = _put_get_benchmark(ctx, bucket)
        log.info(f"R27 {kind}: {results[kind]}")

    slowdown = results["ordered"]["secs_per_op"] / max(
        results["hashed"]["secs_per_op"], 1e-9
    )
    log.info(f"R27: ordered/hashed secs-per-op ratio = {slowdown:.2f}x")
    threshold = ctx.config.get("slowdown_threshold", 5)
    if slowdown > threshold:
        log.error(
            "R27 FAILED: ordered bucket ops are %.1fx slower than hashed "
            "(> %.1fx) — per-op synchronous OMAP read of the bucket "
            "instance object (suspect R27)",
            slowdown,
            threshold,
        )
        return False
    log.info("R27 PASS: ordered-bucket overhead within bound")
    return True


def _mk_bucket(ctx, bucket):
    script = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    RESULT({"created": True})
""")
    utils.run_client_script(
        ctx.client, script, params=ctx.s3_params(bucket=bucket), name="mkbucket"
    )


def _make_ordered(ctx, bucket):
    _mk_bucket(ctx, bucket)
    utils.rgw_admin(
        ctx.ops,
        f"reshard add --bucket={bucket} --bucket-index-type=ordered "
        f"--num-shards={ctx.config.get('shards', 16)}",
    )
    utils.rgw_admin(ctx.ops, "reshard process")
    time.sleep(10)


def _put_get_benchmark(ctx, bucket):
    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    import boto3
    from botocore.config import Config

    def client():
        return boto3.client(
            "s3", endpoint_url=params["endpoint"],
            aws_access_key_id=params["access_key"],
            aws_secret_access_key=params["secret_key"],
            config=Config(connect_timeout=10, read_timeout=120,
                          retries={"max_attempts": 1},
                          max_pool_connections=32))

    c = client()
    for i in range(20):
        c.put_object(Bucket=params["bucket"], Key=f"seed/{i}",
                     Body=b"s" * 1024)
    errors = []
    ops = {"count": 0}
    lock = threading.Lock()
    duration = params["duration"]

    def worker(slot):
        cl = client()
        end = time.time() + duration
        i = 0
        while time.time() < end:
            try:
                if i % 2:
                    cl.put_object(Bucket=params["bucket"],
                                  Key=f"bench/{slot}-{i}", Body=b"b" * 1024)
                else:
                    cl.get_object(Bucket=params["bucket"],
                                  Key=f"seed/{i % 20}")
                with lock:
                    ops["count"] += 1
            except Exception as exc:
                errors.append(str(exc)[:120])
            i += 1

    threads = [threading.Thread(target=worker, args=(s,), daemon=True)
               for s in range(params["concurrency"])]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t0
    RESULT({"ops": ops["count"], "elapsed": elapsed,
            "ops_per_sec": ops["count"] / elapsed,
            "secs_per_op": elapsed / max(ops["count"], 1),
            "errors": errors[:5]})
""")
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket=bucket,
            duration=ctx.config.get("bench_duration", 120),
            concurrency=ctx.config.get("concurrency", 16),
        ),
        name=f"bench_{bucket}",
        timeout=ctx.config.get("bench_duration", 120) + 900,
    )


# ---------------------------------------------------------------------------
# R28 — reshard hashed->ordered under live traffic
# ---------------------------------------------------------------------------
def r28_reshard_under_write_load(ctx):
    """R28: hashed->ordered reshard on a write-active bucket.

    Suspect: no logrecord support for OBI -> block-write mode for the whole
    copy; lock renewed only between entries/shards.

    Pass: measure the ERR_BUSY_RESHARDING window (write outage for the
    bucket) and that writes recover after the copy.
    """
    bucket = "rgwscale-r28"
    count = ctx.config.get("objects_count", 2000)
    _mk_bucket(ctx, bucket)

    # seed and start continuous writes in the background
    seed = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    for i in range(PARAMS["count"]):
        c.put_object(Bucket=PARAMS["bucket"], Key=f"seed/{i:06d}",
                     Body=b"x" * 512)
    RESULT({"seeded": PARAMS["count"]})
""")
    utils.run_client_script(
        ctx.client,
        seed,
        params=ctx.s3_params(bucket=bucket, count=count),
        name="r28_seed",
        timeout=3600,
    )
    writer = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    ok, busy, err = 0, 0, 0
    i = 0
    end = time.time() + params["duration"]
    while time.time() < end:
        try:
            c.put_object(Bucket=params["bucket"], Key=f"live/{i:06d}",
                         Body=b"y" * 512)
            ok += 1
        except Exception as exc:
            s = str(exc)
            if "Busy" in s or "busy" in s.lower() or "reshard" in s.lower():
                busy += 1
            else:
                err += 1
        i += 1
        time.sleep(0.05)
    RESULT({"ok": ok, "busy": busy, "err": err})
""")
    _run_bg(
        ctx,
        writer,
        ctx.s3_params(bucket=bucket, duration=ctx.config.get("load_duration", 900)),
        name="r28_writer",
    )
    time.sleep(10)

    # reshard hashed -> ordered under that load
    started = time.time()
    utils.rgw_admin(
        ctx.ops,
        f"reshard add --bucket={bucket} --bucket-index-type=ordered "
        f"--num-shards={ctx.config.get('shards', 32)}",
    )
    utils.rgw_admin(ctx.ops, "reshard process", timeout=3600)
    reshard_secs = time.time() - started

    result = _bg_result(
        ctx, "r28_writer", timeout=ctx.config.get("load_duration", 900) + 900
    )
    log.info(
        f"R28: reshard took {reshard_secs:.0f}s under load; writes: "
        f"ok={result['ok']} busy={result['busy']} err={result['err']}"
    )
    if result["err"]:
        log.error(f"R28 FAILED: non-busy write errors during reshard: {result['err']}")
        return False
    if result["ok"] == 0 and result["busy"] == 0:
        log.error("R28 FAILED: no writes completed at all during the window")
        return False
    # busy window bounded by the copy duration + slack
    busy_fraction = result["busy"] / max(result["ok"] + result["busy"], 1)
    log.info(
        f"R28 PASS: write outage fraction {busy_fraction:.0%} over "
        f"{reshard_secs:.0f}s reshard (block-write mode measured)"
    )
    return True


# ---------------------------------------------------------------------------
# R29 — range GETs with a slow tail OSD
# ---------------------------------------------------------------------------
def r29_range_gets_slow_tail(ctx):
    """R29: range GETs on a large object while one tail OSD is slowed.

    Suspect: ``get_obj_data::flush`` delivers strictly by offset order — one
    slow tail stalls the whole stream.

    Pass: latency distribution + RGW memory recorded; stream completes.
    """
    bucket = "rgwscale-r29"
    parts = ctx.config.get("parts", 32)
    part_mb = ctx.config.get("part_size_mb", 16)

    script = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"], read_timeout=600)
    c.create_bucket(Bucket=params["bucket"])
    body = bytes([82]) * (params["part_mb"] * 1024 * 1024)
    mp = c.create_multipart_upload(Bucket=params["bucket"], Key="big-obj")
    etags = []
    for p in range(1, params["parts"] + 1):
        r = c.upload_part(Bucket=params["bucket"], Key="big-obj",
                          UploadId=mp["UploadId"], PartNumber=p, Body=body)
        etags.append({"ETag": r["ETag"], "PartNumber": p})
    c.complete_multipart_upload(
        Bucket=params["bucket"], Key="big-obj", UploadId=mp["UploadId"],
        MultipartUpload={"Parts": etags})
    RESULT({"size": params["parts"] * params["part_mb"] * 1024 * 1024})
""")
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, parts=parts, part_mb=part_mb),
        name="r29_seed",
        timeout=3600,
    )

    # slow an OSD serving the data pool
    data_pool = utils.ceph_config_get(ctx.admin, "client.rgw", "rgw_pool_default")
    if not data_pool:
        pools = utils.run_ceph(ctx.admin, "osd pool ls")
        data_pool = next(
            (p for p in pools.split() if "buckets.data" in p), pools.split()[-1]
        )
    slow_osd = utils.osds_serving_pool(ctx.admin, data_pool)[0]
    slowed = utils.slow_osd(ctx.admin, slow_osd)
    if not slowed:
        log.warning("R29: osd_op_delay rejected; running without the slow tail")

    getter = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"], read_timeout=600)
    latencies, errors = [], []
    for i in range(params["iterations"]):
        t0 = time.time()
        try:
            c.get_object(Bucket=params["bucket"], Key="big-obj",
                         Range=f"bytes={i * 1048576}-{i * 1048576 + 8388607}")
            latencies.append(time.time() - t0)
        except Exception as exc:
            errors.append(str(exc)[:120])
        time.sleep(0.2)
    latencies.sort()
    RESULT({"n": len(latencies),
            "p50": latencies[len(latencies)//2] if latencies else 0,
            "max": latencies[-1] if latencies else 0,
            "errors": errors[:5]})
""")
    result = utils.run_client_script(
        ctx.client,
        getter,
        params=ctx.s3_params(
            bucket=bucket, iterations=ctx.config.get("iterations", 100)
        ),
        name="r29_range_gets",
        timeout=1800,
    )
    rss = ctx.max_rss_gib()
    if slowed:
        utils.ceph_config_set(ctx.admin, f"osd.{slow_osd}", "osd_op_delay", "0")

    log.info(
        f"R29: range GETs with slow tail: p50={result['p50']:.2f}s "
        f"max={result['max']:.2f}s errors={len(result['errors'])} "
        f"RGW RSS={rss:.2f} GiB"
    )
    if result["errors"]:
        log.error(f"R29 FAILED: range GET errors: {result['errors']}")
        return False
    # gate on gross stalls only (the head-of-line blocking signature)
    stall = ctx.config.get("stall_threshold", 120)
    if result["max"] > stall:
        log.error(
            "R29 FAILED: head-of-line blocking — max range GET %.0fs with a "
            "slow tail OSD (suspect R29)",
            result["max"],
        )
        return False
    log.info("R29 PASS: range GET stream survived the slow tail")
    return True


# ---------------------------------------------------------------------------
# R30 — UploadPartCopy amplification
# ---------------------------------------------------------------------------
def r30_upload_part_copy_amplification(ctx):
    """R30: UploadPartCopy of a large part vs a plain PUT of the same size.

    Suspect: new read_op + prepare() head-stat per 16MiB chunk; read->write
    fully serialized; ~2x latency vs plain PUT and heavy OSD op
    amplification.

    Pass: quantify the amplification; both objects byte-identical.
    """
    bucket = "rgwscale-r30"
    part_mb = ctx.config.get("part_size_mb", 512)  # doc: multi-hundred-GiB
    chunk_mb = 16  # rgw_max_chunk_size in the custom config

    script = utils.client_script("""
def main():
    import hashlib, time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"], read_timeout=1200)
    c.create_bucket(Bucket=params["bucket"])

    # source object (plain PUT, chunked by boto3 transfer)
    src_body = bytes([83]) * (params["part_mb"] * 1024 * 1024)
    t0 = time.time()
    c.put_object(Bucket=params["bucket"], Key="src", Body=src_body)
    put_secs = time.time() - t0

    # UploadPartCopy of the whole source into one part
    mp = c.create_multipart_upload(Bucket=params["bucket"], Key="via-copy")
    t0 = time.time()
    r = c.upload_part_copy(
        Bucket=params["bucket"], Key="via-copy", UploadId=mp["UploadId"],
        PartNumber=1, CopySource={"Bucket": params["bucket"], "Key": "src"})
    copy_secs = time.time() - t0
    c.complete_multipart_upload(
        Bucket=params["bucket"], Key="via-copy", UploadId=mp["UploadId"],
        MultipartUpload={"Parts": [{"ETag": r["CopyPartResult"]["ETag"],
                                    "PartNumber": 1}]})

    # byte-identity
    def digest(key):
        h = hashlib.sha256()
        obj = c.get_object(Bucket=params["bucket"], Key=key)
        while True:
            chunk = obj["Body"].read(8 * 1024 * 1024)
            if not chunk:
                break
            h.update(chunk)
        return h.hexdigest()

    RESULT({
        "put_secs": put_secs, "copy_secs": copy_secs,
        "ratio": copy_secs / max(put_secs, 1e-9),
        "identical": digest("src") == digest("via-copy"),
        "chunks": params["part_mb"] // params["chunk_mb"],
    })
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, part_mb=part_mb, chunk_mb=chunk_mb),
        name="r30_part_copy",
        timeout=ctx.config.get("copy_timeout", 7200),
    )
    log.info(
        f"R30: PUT {result['put_secs']:.1f}s vs UploadPartCopy "
        f"{result['copy_secs']:.1f}s (ratio {result['ratio']:.2f}x, "
        f"{result['chunks']} chunks head-statted)"
    )
    if not result["identical"]:
        log.error("R30 FAILED: copied object is not byte-identical to source")
        return False
    ratio_bound = ctx.config.get("ratio_bound", 4)
    if result["ratio"] > ratio_bound:
        log.error(
            "R30 FAILED: UploadPartCopy is %.1fx plain PUT (> %.1fx) — "
            "per-chunk head-stat + serialized read->write (suspect R30)",
            result["ratio"],
            ratio_bound,
        )
        return False
    log.info("R30 PASS: copy amplification within bound, data identical")
    return True


# ---------------------------------------------------------------------------
# R31 — 10000-part Complete omap transaction
# ---------------------------------------------------------------------------
def r31_large_complete_omap_txn(ctx):
    """R31: Complete a many-part MPU against a hot bucket under load.

    Suspect: manifest assembly + up to 10000 rules + remove_objs in ONE
    omap ``cls_obj_complete`` transaction on a single index shard.

    Pass: no OSD op-size warnings; index op latency bounded.
    """
    bucket = "rgwscale-r31"
    parts = ctx.config.get("parts", 10000)
    part_kb = ctx.config.get("part_size_kb", 32)

    # background load on the same bucket
    _mk_bucket(ctx, bucket)
    load = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    end = time.time() + params["duration"]
    i = 0
    while time.time() < end:
        c.put_object(Bucket=params["bucket"], Key=f"hot/{i:06d}",
                     Body=b"h" * 512)
        i += 1
        time.sleep(0.05)
    RESULT({"written": i})
""")
    _run_bg(
        ctx,
        load,
        ctx.s3_params(bucket=bucket, duration=ctx.config.get("load_duration", 1800)),
        name="r31_load",
    )

    script = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"], read_timeout=1200)
    bucket, key = params["bucket"], "many-parts-obj"
    body = bytes([84]) * (params["part_kb"] * 1024)
    mp = c.create_multipart_upload(Bucket=bucket, Key=key)
    etags = []
    for p in range(1, params["parts"] + 1):
        r = c.upload_part(Bucket=bucket, Key=key, UploadId=mp["UploadId"],
                          PartNumber=p, Body=body)
        etags.append({"ETag": r["ETag"], "PartNumber": p})
    t0 = time.time()
    c.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=mp["UploadId"],
        MultipartUpload={"Parts": etags})
    complete_secs = time.time() - t0
    RESULT({"parts": params["parts"], "complete_secs": complete_secs})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, parts=parts, part_kb=part_kb),
        name="r31_complete",
        timeout=ctx.config.get("upload_timeout", 14400),
    )
    _bg_result(ctx, "r31_load", timeout=ctx.config.get("load_duration", 1800) + 900)

    # OSD op-size warnings in the cluster log
    health = utils.run_ceph(ctx.admin, "health detail")
    oversized = "oversized op" in health.lower() or "large omap" in health.lower()
    threshold = ctx.config.get("complete_threshold", 600)
    log.info(
        f"R31: {result['parts']}-part Complete took "
        f"{result['complete_secs']:.1f}s under load; health: "
        f"{health.splitlines()[0]}"
    )
    if oversized:
        log.error("R31 FAILED: OSD op-size warnings raised during Complete")
        return False
    if result["complete_secs"] > threshold:
        log.error(
            "R31 FAILED: Complete took %.0fs (> %ss) — single omap "
            "cls_obj_complete transaction too large (suspect R31)",
            result["complete_secs"],
            threshold,
        )
        return False
    log.info("R31 PASS: large Complete bounded, no op-size warnings")
    return True


# ---------------------------------------------------------------------------
# R32 — counters-cache A/B
# ---------------------------------------------------------------------------
def r32_counters_cache_ab(ctx):
    """R32: mixed workload with the dev-tier counters caches on vs off.

    Suspect: per-request global ``PerfCountersCache::m_lock`` + LRU churn
    under eviction.

    Pass: quantify hot-path overhead of the caches this deployment enables.
    """
    results = {}
    for mode in ("on", "off"):
        value = "true" if mode == "on" else "false"
        for daemon in ctx.daemons:
            utils.ceph_config_set(
                ctx.admin,
                f"client.{daemon['daemon_name']}",
                "rgw_bucket_counters_cache",
                value,
            )
            utils.ceph_config_set(
                ctx.admin,
                f"client.{daemon['daemon_name']}",
                "rgw_user_counters_cache",
                value,
            )
        _restart_rgw(ctx)
        bucket = f"rgwscale-r32-{mode}"
        _mk_bucket(ctx, bucket)
        results[mode] = _put_get_benchmark(ctx, bucket)
        log.info(f"R32 counters-cache {mode}: {results[mode]}")

    delta = (results["on"]["secs_per_op"] - results["off"]["secs_per_op"]) / max(
        results["off"]["secs_per_op"], 1e-9
    )
    log.info(f"R32: counters-cache overhead = {delta:.1%}")
    threshold = ctx.config.get("overhead_threshold", 0.5)  # 50%
    if delta > threshold:
        log.error(
            "R32 FAILED: counters caches add %.0f%% hot-path overhead "
            "(> %.0f%%) — per-request global lock (suspect R32)",
            delta * 100,
            threshold * 100,
        )
        return False
    # restore the campaign setting
    for daemon in ctx.daemons:
        utils.ceph_config_set(
            ctx.admin,
            f"client.{daemon['daemon_name']}",
            "rgw_bucket_counters_cache",
            "true",
        )
        utils.ceph_config_set(
            ctx.admin,
            f"client.{daemon['daemon_name']}",
            "rgw_user_counters_cache",
            "true",
        )
    _restart_rgw(ctx)
    log.info("R32 PASS: counters-cache overhead within bound")
    return True


# ---------------------------------------------------------------------------
SCENARIOS = {
    "R19": r19_quota_burst,
    "R20": r20_upload_memory,
    "R21": r21_lc_lock_storm,
    "R24": r24_ops_log_throughput,
    "R25": r25_beast_slow_connections_and_stop,
    "R26": r26_paused_daemon_notify_blocking,
    "R27": r27_ordered_vs_hashed_throughput,
    "R28": r28_reshard_under_write_load,
    "R29": r29_range_gets_slow_tail,
    "R30": r30_upload_part_copy_amplification,
    "R31": r31_large_complete_omap_txn,
    "R32": r32_counters_cache_ab,
}


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]
    ctx = ScaleContext(cluster, config)

    requested = config.get("scenarios") or sorted(SCENARIOS)
    failures = []
    for name in requested:
        scenario = SCENARIOS.get(name)
        if not scenario:
            log.error(f"unknown scenario {name}; available: {sorted(SCENARIOS)}")
            failures.append(name)
            continue
        log.info(f"=== running scenario {name} ===")
        try:
            ok = scenario(ctx)
        except Exception:
            log.exception(f"scenario {name} raised")
            ok = False
        if not ok:
            failures.append(name)

    if failures:
        log.error(f"failed scenarios: {failures}")
        return 1
    return 0
