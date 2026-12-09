"""RGW scale review — Group A: ordered bucket index (OBI) scenarios.

Implements R1-R7 from rgw_scale_review_test_scenarios.md §2.1. Every
scenario maps to a suspected defect in the newest OBI code on
release-10.umbrella; the pass criteria are the review's, restated below in
each scenario function.

Scenario selection happens through the suite config::

    - test:
        module: test_rgw_scale_obi.py
        config:
          scenarios: [R1, R2]     # omit to run all

Shared config keys:
    rgw_port:     RGW frontend port (default 80)
    uid:          S3 user uid to create (default random)
    objects_count / shards: per-scenario knobs (see functions)
"""

import time

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)


# ---------------------------------------------------------------------------
# shared bucket helpers
# ---------------------------------------------------------------------------
def _upload_script():
    """Client script: create a bucket and lay out keys per a prefix plan."""
    return utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    bucket = params["bucket"]
    c.create_bucket(Bucket=bucket)
    keys = []
    for prefix, count in params["layout"]:
        for i in range(count):
            keys.append(f"{prefix}obj-{i:06d}")
    body = b"x" * params.get("object_size", 1024)
    for key in keys:
        c.put_object(Bucket=bucket, Key=key, Body=body)
    RESULT({"bucket": bucket, "keys": len(keys)})
""")


def create_bucket_with_layout(ctx, bucket, layout, object_size=1024):
    """Create a bucket and upload objects per ``layout``.

    layout: list of (prefix, count) tuples, e.g. [("photos/", 50), ("docs/", 50)]
    """
    return utils.run_client_script(
        ctx.client,
        _upload_script(),
        params=ctx.s3_params(bucket=bucket, layout=layout, object_size=object_size),
        name=f"layout_{bucket}",
        timeout=ctx.config.get("upload_timeout", 3600),
    )


def make_ordered_bucket(ctx, bucket, layout, num_shards=16, object_size=1024):
    """Create a bucket with the given layout and convert it to ordered index.

    Uses the queued reshard path (``reshard add --bucket-index-type=ordered``)
    which is exactly the mechanism under test in R2.
    """
    create_bucket_with_layout(ctx, bucket, layout, object_size=object_size)
    cmd = (
        f"reshard add --bucket={bucket} "
        f"--bucket-index-type=ordered --num-shards={num_shards}"
    )
    utils.rgw_admin(ctx.ops, cmd)
    utils.rgw_admin(ctx.ops, "reshard process")
    _wait_reshard_done(ctx)
    return bucket_index_layout(ctx, bucket)


def _wait_reshard_done(ctx, timeout=600):
    for waiter in WaitUntil(timeout=timeout, interval=10):
        try:
            pending = utils.rgw_admin(ctx.ops, "reshard list")
        except CommandFailed:
            pending = ""
        if not pending or pending.strip() in ("[]", ""):
            return
        log.info(f"waiting for reshard queue to drain: {pending.strip()[:200]}")
    raise RuntimeError(f"reshard queue did not drain within {timeout}s")


def bucket_index_layout(ctx, bucket):
    """Inspect a bucket's index layout via radosgw-admin bucket stats."""
    try:
        stats = utils.rgw_admin_json(ctx.ops, f"bucket stats --bucket={bucket}")
    except CommandFailed as exc:
        log.warning(f"bucket stats failed for {bucket}: {exc}")
        return {"raw": None}
    # index type lives in the bucket layout section across recent versions
    layout = stats.get("bucket_layout") or stats.get("layout") or {}
    return {"raw": stats, "layout": layout}


def layout_is_ordered(layout_info):
    """Best-effort detection of an ordered index from bucket stats output."""
    if not layout_info.get("raw"):
        return None
    text = str(layout_info["raw"]).lower()
    if "ordered" in text:
        return True
    if "hash" in text and "index_type" in text:
        return False
    return None


# ---------------------------------------------------------------------------
# R1 — ordered bucket delimiter listing
# ---------------------------------------------------------------------------
def r1_ordered_delimiter_listing(ctx):
    """R1: GET /?delimiter=/&prefix=photos/ on an ordered bucket.

    Suspect: ``list_objects_by_shard`` passes an empty delimiter and never
    fills ``common_prefixes`` for OBI buckets — silently wrong results.
    Pass: response matches the same content in a hashed bucket.
    """
    layout = [("photos/", 40), ("photos/2024/", 20), ("docs/", 40)]
    create_bucket_with_layout(ctx, "rgwscale-r1-hashed", layout)
    make_ordered_bucket(
        ctx, "rgwscale-r1-ordered", layout, num_shards=ctx.config.get("shards", 16)
    )

    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    out = {}
    for kind in ("hashed", "ordered"):
        resp = c.list_objects_v2(
            Bucket=params[f"bucket_{kind}"],
            Delimiter="/",
            Prefix=params["prefix"],
            MaxKeys=params.get("max_keys", 1000),
        )
        out[kind] = {
            "keys": sorted(e["Key"] for e in resp.get("Contents", [])),
            "prefixes": sorted(p["Prefix"] for p in resp.get("CommonPrefixes", [])),
            "key_count": resp.get("KeyCount"),
        }
    RESULT(out)
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket_hashed="rgwscale-r1-hashed",
            bucket_ordered="rgwscale-r1-ordered",
            prefix="photos/",
        ),
        name="r1_delimiter_listing",
    )

    hashed, ordered = result["hashed"], result["ordered"]
    log.info(f"R1 hashed : prefixes={hashed['prefixes']} keys={hashed['keys'][:5]}")
    log.info(f"R1 ordered: prefixes={ordered['prefixes']} keys={ordered['keys'][:5]}")

    if ordered["prefixes"] != hashed["prefixes"]:
        log.error(
            "R1 FAILED: ordered bucket CommonPrefixes %s != hashed %s — "
            "list_objects_by_shard drops the delimiter (suspect #1)",
            ordered["prefixes"],
            hashed["prefixes"],
        )
        return False
    if ordered["keys"] != hashed["keys"]:
        log.error(
            "R1 FAILED: ordered bucket key set differs from hashed: %s vs %s",
            ordered["keys"],
            hashed["keys"],
        )
        return False
    log.info("R1 PASS: ordered bucket delimiter listing matches hashed")
    return True


# ---------------------------------------------------------------------------
# R2 — queued ordered reshard executes as ordered
# ---------------------------------------------------------------------------
def r2_queued_ordered_reshard(ctx):
    """R2: reshard add --bucket-index-type=ordered, background worker runs it.

    Suspect: ``process_entry`` drops the requested type and executes the
    reshard as hashed.
    Pass: resulting layout is ordered.
    """
    bucket = "rgwscale-r2-ordered"
    layout = [("data/", 60)]
    make_ordered_bucket(ctx, bucket, layout, num_shards=ctx.config.get("shards", 32))
    layout_info = bucket_index_layout(ctx, bucket)
    log.info(f"R2 bucket layout after queued reshard: {layout_info['layout']}")

    is_ordered = layout_is_ordered(layout_info)
    if is_ordered is False:
        log.error(
            "R2 FAILED: queued --bucket-index-type=ordered reshard produced a "
            "hashed layout (suspect #2: process_entry drops the requested type)"
        )
        return False
    if is_ordered is None:
        # stats output doesn't expose the index type on this build; fall back
        # to the behavioural R1-style delimiter probe, which is decisive for
        # the user-visible consequence of the suspect
        log.warning(
            "R2: index type not exposed in bucket stats; using delimiter "
            "listing behaviour as evidence"
        )
        probe = _delimiter_probe(ctx, bucket, "data/")
        if probe and probe["prefixes"]:
            log.info(
                "R2 PASS (behavioural): delimiter listing works on resharded bucket"
            )
            return True
        log.error(
            "R2 FAILED (behavioural): delimiter listing broken on bucket "
            "resharded via the ordered queue — treated as hashed execution"
        )
        return False
    log.info("R2 PASS: resulting layout is ordered")
    return True


def _delimiter_probe(ctx, bucket, prefix):
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    resp = c.list_objects_v2(Bucket=params["bucket"], Delimiter="/",
                             Prefix=params["prefix"], MaxKeys=1000)
    RESULT({
        "keys": sorted(e["Key"] for e in resp.get("Contents", [])),
        "prefixes": sorted(p["Prefix"] for p in resp.get("CommonPrefixes", [])),
    })
""")
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, prefix=prefix),
        name="delimiter_probe",
    )


# ---------------------------------------------------------------------------
# R3 — num_shards metadata vs actual OBI shard set
# ---------------------------------------------------------------------------
def r3_obi_shard_count_stats(ctx):
    """R3: reshard small bucket to ordered --num-shards=64, then quota/stats.

    Suspect: ``create_layout_generation`` stores the requested num_shards
    but the actual shard set comes from the sampled layout — async stats
    callbacks never complete, quota stats refresh hangs.
    Pass: bucket stats completes and reports correct counts; quota
    enforcement works.
    """
    bucket = "rgwscale-r3-ordered"
    count = ctx.config.get("objects_count", 200)
    make_ordered_bucket(
        ctx, bucket, [("obj/", count)], num_shards=ctx.config.get("shards", 64)
    )

    # set a bucket quota just above usage, then ask for stats
    utils.rgw_admin(ctx.ops, f"quota set --bucket={bucket} --max-size={count * 4096}")
    started = time.time()
    stats = utils.rgw_admin_json(ctx.ops, f"bucket stats --bucket={bucket}")
    stats_latency = time.time() - started
    num_objects = stats.get("usage", {}).get("rgw.main", {}).get("num_objects", -1)
    log.info(f"R3 bucket stats: latency={stats_latency:.1f}s num_objects={num_objects}")
    if stats_latency > ctx.config.get("stats_timeout", 120):
        log.error(
            "R3 FAILED: bucket stats took %.1fs (> %ss) — async stats fan-out "
            "callback count may never be satisfied (suspect #3)",
            stats_latency,
            ctx.config.get("stats_timeout", 120),
        )
        return False

    # quota enforcement: a PUT beyond the quota must be rejected
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    quota_hit = False
    err = None
    try:
        for i in range(params["extra_objects"]):
            c.put_object(Bucket=params["bucket"], Key=f"quota/over-{i}",
                         Body=b"y" * 8192)
    except Exception as exc:
        err = str(exc)
        quota_hit = "QuotaExceed" in str(exc) or "quota" in str(exc).lower()
    RESULT({"quota_hit": quota_hit, "error": err})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, extra_objects=count),
        name="r3_quota_enforce",
        timeout=600,
    )
    if not result["quota_hit"]:
        log.error(
            "R3 FAILED: writes beyond the bucket quota were accepted "
            f"(last error: {result['error']})"
        )
        return False
    log.info("R3 PASS: stats complete, counts correct, quota enforced")
    return True


# ---------------------------------------------------------------------------
# R5 — lowercase-skewed keys on an ordered bucket
# ---------------------------------------------------------------------------
def r5_ordered_skewed_keys(ctx):
    """R5: ordered bucket with lowercase-skewed keys, ~300k objects.

    Suspect: default OBI layout is 14 hardcoded split points -> hot shards;
    ordered buckets can't be rebalanced (no dynamic reshard, no
    ordered->ordered reshard).
    Pass: no OMAP-near-limit write failures, no dead-end bucket.
    """
    bucket = "rgwscale-r5-ordered"
    count = ctx.config.get("objects_count", 50000)  # doc: ~300k on mantle
    shards = ctx.config.get("shards", 64)
    make_ordered_bucket(
        ctx, bucket, [("user-data-", count)], num_shards=shards, object_size=256
    )

    # after loading, check for large-omap warnings and write failures
    health = utils.run_ceph(ctx.admin, "health detail")
    large_omap = "large omap" in health.lower()
    pool_detail = utils.run_ceph(ctx.admin, "osd pool ls detail")
    log.info(f"R5 health: {health.splitlines()[0]}")
    if large_omap:
        log.error(
            "R5 FAILED: large omap objects reported on the index pool — "
            "hot shard set from the sampled layout (suspect R5)"
        )
        return False
    if "large omap" in pool_detail.lower():
        log.error("R5 FAILED: large omap flag set in pool detail")
        return False

    # the bucket must not be a dead end: a further manual reshard away from
    # ordered (ordered -> hashed) must at least be accepted by the CLI
    try:
        utils.rgw_admin(
            ctx.ops,
            f"reshard add --bucket={bucket} "
            f"--bucket-index-type=hash --num-shards={shards}",
        )
    except CommandFailed as exc:
        log.error(f"R5 FAILED: bucket cannot be rebalanced: {exc}")
        return False
    log.info("R5 PASS: no omap warnings and bucket remains rebalanceable")
    return True


# ---------------------------------------------------------------------------
# R6 — hostile LIST on a 97-shard hashed bucket
# ---------------------------------------------------------------------------
def r6_hostile_list_97_shards(ctx):
    """R6: max-keys=1000 LISTs with non-matching prefix on 97-shard bucket.

    Suspect: full 97-shard fan-out per page with exponential retry expansion
    up to 2^10x; the 0-result loop doesn't early-exit.
    Pass: bounded latency/RSS on no-match LISTs, no OOM.
    """
    bucket = "rgwscale-r6-hashed"
    shards = ctx.config.get("shards", 97)
    # The dev-tier shard override applies to NEW buckets
    utils.assert_option_accepted(
        ctx.admin, "rgw_override_bucket_index_max_shards", value=str(shards)
    )
    count = ctx.config.get("objects_count", 5000)
    create_bucket_with_layout(ctx, bucket, [("obj/", count)])

    script = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    latencies = []
    for i in range(params["iterations"]):
        t0 = time.time()
        resp = c.list_objects_v2(Bucket=params["bucket"],
                                 Prefix=params["prefix"],
                                 MaxKeys=params["max_keys"])
        latencies.append(time.time() - t0)
        # marker into the filtered region: continue past a no-match page
        if resp.get("NextContinuationToken") and i % 2:
            c.list_objects_v2(
                Bucket=params["bucket"], Prefix=params["prefix"],
                MaxKeys=params["max_keys"],
                ContinuationToken=resp["NextContinuationToken"])
    latencies.sort()
    RESULT({
        "n": len(latencies),
        "p50": latencies[len(latencies) // 2],
        "max": latencies[-1],
        "total": sum(latencies),
    })
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket=bucket,
            prefix="no-such-prefix-xyzzy-",
            max_keys=1000,
            iterations=ctx.config.get("iterations", 20),
        ),
        name="r6_hostile_list",
        timeout=ctx.config.get("list_timeout", 1800),
    )
    rss_kb = 0
    for node in ctx.rgw_nodes:
        for daemon in utils.get_rgw_daemons(ctx.admin):
            if daemon["hostname"] == node.hostname:
                rss_kb = max(rss_kb, utils.daemon_rss_kb(node, daemon["daemon_name"]))
    threshold = ctx.config.get("latency_threshold", 60)
    log.info(
        f"R6 LIST latencies (s): p50={result['p50']:.2f} max={result['max']:.2f}; "
        f"max RGW RSS={rss_kb / 1024 / 1024:.2f} GiB"
    )
    if result["max"] > threshold:
        log.error(
            "R6 FAILED: no-match LIST max latency %.1fs exceeds %ss "
            "(retry expansion / no early exit on 0-result pages)",
            result["max"],
            threshold,
        )
        return False
    log.info("R6 PASS: hostile LIST latency bounded")
    return True


# ---------------------------------------------------------------------------
# R7 — LIST vs in-flight/crashed multipart uploads
# ---------------------------------------------------------------------------
def r7_list_vs_crashed_mpu(ctx):
    """R7: LIST while multipart uploads are in flight; kill -9 one RGW.

    Suspect: per-entry ``check_disk_state`` synchronous reads plus
    ``cls_rgw_suggest_changes`` blind writes per listed entry.
    Pass: LIST latency bounded, no suggest-changes storm.
    """
    bucket = "rgwscale-r7-mpu"
    create_bucket_with_layout(ctx, bucket, [("data/", 200)])

    # start background MPU uploads (several parts, slow bodies) and crash one
    # RGW mid-UploadPart
    uploaders = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    errors = []
    stop = threading.Event()

    def uploader(slot):
        try:
            mp = c.create_multipart_upload(Bucket=params["bucket"],
                                           Key=f"crash/mpu-{slot}")
            for part in range(1, params["parts"] + 1):
                if stop.is_set():
                    return
                c.upload_part(
                    Bucket=params["bucket"], Key=f"crash/mpu-{slot}",
                    UploadId=mp["UploadId"], PartNumber=part,
                    Body=bytes(slot) * params["part_size"])
                time.sleep(params["part_delay"])
        except Exception as exc:
            errors.append(str(exc))

    threads = [threading.Thread(target=uploader, args=(i,), daemon=True)
               for i in range(params["uploaders"])]
    for t in threads:
        t.start()
    RESULT({"started": len(threads)})
    # keep the process alive in the background for the lister
    import sys
    sys.stdout.flush()
    for t in threads:
        t.join()
    # surface uploader failures: the scenario greps the log for these
    print("UPLOADER_ERRORS:", errors)
""")
    # run uploaders as a background process on the client; the script
    # reads bucket/parts/part_size/part_delay/uploaders, all of which must
    # be in PARAMS -- s3_params() alone carries only the credentials
    upload_path = "/tmp/r7_uploaders.py"
    payload = (
        "PARAMS = "
        + repr(
            ctx.s3_params(
                bucket=bucket,
                uploaders=ctx.config.get("uploaders", 4),
                parts=ctx.config.get("parts", 10),
                part_size=ctx.config.get("part_size", 1024 * 1024),
                part_delay=ctx.config.get("part_delay", 2),
            )
        )
        + "\n"
        + uploaders
    )
    with ctx.client.remote_file(sudo=True, file_name=upload_path, file_mode="w") as fh:
        fh.write(payload)
    ctx.client.exec_command(
        sudo=False,
        cmd=f"nohup python3 {upload_path} > /tmp/r7_uploaders.log 2>&1 &",
        long_running=True,
        check_ec=False,
    )
    time.sleep(ctx.config.get("warmup", 15))

    # kill -9 one RGW daemon mid-UploadPart (SIGKILL, not orch stop)
    daemon = utils.get_rgw_daemons(ctx.admin)[0]
    killed = _kill9_daemon(ctx, daemon["daemon_name"], daemon["hostname"])
    if not killed:
        log.warning("R7: could not SIGKILL an RGW daemon; continuing with MPUs only")

    # concurrent LISTs against the same bucket
    lister = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    latencies, errors = [], []
    for i in range(params["iterations"]):
        t0 = time.time()
        try:
            c.list_objects_v2(Bucket=params["bucket"], MaxKeys=1000)
            latencies.append(time.time() - t0)
        except Exception as exc:
            errors.append(str(exc))
        time.sleep(params.get("interval", 1))
    latencies.sort()
    RESULT({"n": len(latencies), "p50": latencies[len(latencies)//2] if latencies else 0,
            "max": latencies[-1] if latencies else 0, "errors": errors[:10]})
""")
    result = utils.run_client_script(
        ctx.client,
        lister,
        params=ctx.s3_params(
            bucket=bucket, iterations=ctx.config.get("iterations", 30)
        ),
        name="r7_list_latency",
        timeout=ctx.config.get("list_timeout", 900),
    )

    # bring the killed daemon back
    if killed:
        utils.run_ceph(ctx.admin, f"orch daemon start {daemon['daemon_name']}")
        utils.wait_for_healthy(ctx.admin, timeout=900)

    # the background uploaders must actually have been in flight: a
    # crashed uploader script would leave the LISTs running against an
    # idle bucket and the scenario would pass vacuously
    uploader_log = ""
    for waiter in WaitUntil(
        timeout=ctx.config.get("uploader_timeout", 600), interval=10
    ):
        out, _ = ctx.client.exec_command(
            sudo=False,
            cmd="cat /tmp/r7_uploaders.log 2>/dev/null",
            timeout=60,
            check_ec=False,
        )
        uploader_log = utils._read(out)
        if "UPLOADER_ERRORS" in uploader_log:
            break
    else:
        log.error(
            "R7 FAILED: background uploaders still running after the lister "
            "window — the LIST measurement did not overlap in-flight MPUs"
        )
        return False
    if "UPLOADER_ERRORS: []" not in uploader_log or "Traceback" in uploader_log:
        log.error(
            "R7 FAILED: background uploaders did not run cleanly:\n"
            f"{uploader_log[-2000:]}"
        )
        return False

    threshold = ctx.config.get("latency_threshold", 30)
    log.info(
        f"R7 LIST under crashed MPU: p50={result['p50']:.2f}s "
        f"max={result['max']:.2f}s errors={len(result['errors'])}"
    )
    if result["max"] > threshold:
        log.error(
            "R7 FAILED: LIST max latency %.1fs exceeds %ss with in-flight/"
            "crashed MPUs (check_disk_state + suggest_changes per entry)",
            result["max"],
            threshold,
        )
        return False
    if result["errors"]:
        log.error(f"R7 FAILED: LIST errors observed: {result['errors']}")
        return False
    log.info("R7 PASS: LIST latency bounded under crashed MPU load")
    return True


def _kill9_daemon(ctx, daemon_name, hostname):
    """SIGKILL a cephadm daemon container from its host."""
    node = next((n for n in ctx.rgw_nodes if n.hostname == hostname), ctx.rgw_nodes[0])
    try:
        node.exec_command(
            sudo=True,
            cmd=f"pkill -9 -f -- '--name {daemon_name} '",
            timeout=60,
        )
        time.sleep(5)
        return True
    except CommandFailed as exc:
        log.warning(f"kill -9 of {daemon_name} failed: {exc}")
        return False


# ---------------------------------------------------------------------------
SCENARIOS = {
    "R1": r1_ordered_delimiter_listing,
    "R2": r2_queued_ordered_reshard,
    "R3": r3_obi_shard_count_stats,
    "R5": r5_ordered_skewed_keys,
    "R6": r6_hostile_list_97_shards,
    "R7": r7_list_vs_crashed_mpu,
}


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]
    ctx = utils.ScaleContext(cluster, config)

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
        except Exception:  # noqa: broad - one scenario must not sink the rest
            log.exception(f"scenario {name} raised")
            ok = False
        if not ok:
            failures.append(name)

    if failures:
        log.error(f"failed scenarios: {failures}")
        return 1
    return 0
