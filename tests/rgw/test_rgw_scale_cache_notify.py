"""RGW scale review — Group C: cache / notify / LC-truncation scenarios.

Implements R13-R15, R18 and R33 from rgw_scale_review_test_scenarios.md.
These scenarios poison the custom config's risky cache settings
(``rgw_cache_lru_size=10M``, ``rgw_cache_expiry_interval=0``) through
control-pool instability and measure whether metadata service degrades
permanently.

Scenario selection via suite config ``scenarios: [R13, ...]``.
"""

import time

from ceph.ceph import CommandFailed
from utility.log import Log

from tests.rgw.scale import utils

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


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------
def control_pool_osd(ctx):
    """An OSD serving the RGW control pool (watcher objects live there)."""
    pool = utils.get_rgw_control_pool(ctx.admin)
    osds = utils.osds_serving_pool(ctx.admin, pool)
    return osds[0]


def _metadata_latency_script():
    """Client script: measure metadata op latency repeatedly."""
    return utils.client_script(
        """
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    latencies = []
    for i in range(params["iterations"]):
        t0 = time.time()
        c.head_bucket(Bucket=params["bucket"])
        latencies.append(time.time() - t0)
        time.sleep(params.get("interval", 0.2))
    latencies.sort()
    RESULT({"n": len(latencies), "p50": latencies[len(latencies)//2],
            "p90": latencies[int(len(latencies)*0.9)], "max": latencies[-1]})
"""
    )


def measure_metadata_latency(ctx, bucket, iterations=60):
    result = utils.run_client_script(
        ctx.client,
        _metadata_latency_script(),
        params=ctx.s3_params(bucket=bucket, iterations=iterations),
        name="metadata_latency",
        timeout=iterations * 10 + 300,
    )
    log.info(
        f"metadata latency (s): p50={result['p50']:.3f} "
        f"p90={result['p90']:.3f} max={result['max']:.3f}"
    )
    return result


def create_bucket(ctx, bucket):
    script = utils.client_script(
        """
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    c.put_object(Bucket=PARAMS["bucket"], Key="seed/obj-0", Body=b"s" * 1024)
    RESULT({"created": True})
"""
    )
    utils.run_client_script(
        ctx.client, script, params=ctx.s3_params(bucket=bucket), name="mkbucket"
    )


# ---------------------------------------------------------------------------
# R13 — watch bounce zeroes the LRU window
# ---------------------------------------------------------------------------
def r13_watch_bounce_cache_collapse(ctx):
    """R13: brief control-pool OSD outage on a loaded RGW, then latency.

    Suspect: ``do_invalidate_all()`` resets ``lru_window=0`` and nothing
    restores it — after one watch bounce every cache get takes the exclusive
    lock: permanent serialization until restart.

    Pass: metadata latency recovers to the baseline band after the OSD
    returns (no throughput collapse).
    """
    bucket = "rgwscale-r13"
    create_bucket(ctx, bucket)

    baseline = measure_metadata_latency(
        ctx, bucket, iterations=ctx.config.get("baseline_iterations", 60)
    )

    osd = control_pool_osd(ctx)
    log.info(f"R13: stopping osd.{osd} (control-pool primary) for a watch bounce")
    utils.stop_osd(ctx.admin, osd)
    time.sleep(ctx.config.get("bounce_secs", 90))
    utils.start_osd(ctx.admin, osd)
    utils.wait_for_healthy(ctx.admin, timeout=900)
    # give the watcher time to reconnect
    time.sleep(ctx.config.get("reconnect_secs", 60))

    # drive load while sampling: the suspect claims degradation shows under
    # load after re-init, not immediately
    after = measure_metadata_latency(
        ctx, bucket, iterations=ctx.config.get("after_iterations", 120)
    )

    factor = ctx.config.get("degradation_factor", 10)
    if after["p50"] > baseline["p50"] * factor and after["p90"] > baseline["p90"] * factor:
        log.error(
            "R13 FAILED: metadata latency did not recover after watch bounce "
            "(p50 %.3f -> %.3f, p90 %.3f -> %.3f) — lru_window zeroed by "
            "invalidate_all, every get takes the write lock (suspect #6)",
            baseline["p50"], after["p50"], baseline["p90"], after["p90"],
        )
        return False
    log.info("R13 PASS: metadata latency recovered after the watch bounce")
    return True


# ---------------------------------------------------------------------------
# R14 — missed notify + expiry_interval=0 = stale metadata forever
# ---------------------------------------------------------------------------
def r14_stale_metadata_no_expiry(ctx):
    """R14: metadata write on daemon A during the watch-disconnect window,
    read via daemon B.

    Suspect: notify is not durable; with ``rgw_cache_expiry_interval=0`` a
    missed notify means stale metadata forever on the peer.

    Pass: daemon B converges to the new ACL within the accepted bound once
    connectivity is restored (document the bound).
    """
    if len(ctx.endpoints) < 2:
        log.error("R14 needs >= 2 RGW endpoints; skipping as fail")
        return False

    bucket = "rgwscale-r14"
    create_bucket(ctx, bucket)
    endpoint_a, endpoint_b = ctx.endpoints[0], ctx.endpoints[1]

    # establish the baseline value via B so it is cached there
    _put_bucket_tagging(ctx, endpoint_a, bucket, "rgwscale-r14-baseline")
    _get_bucket_tagging(ctx, endpoint_b, bucket)  # populate B's cache

    osd = control_pool_osd(ctx)
    log.info("R14: disconnecting watches (control-pool OSD stop)")
    utils.stop_osd(ctx.admin, osd)

    # write new metadata through daemon A while B cannot be notified
    _put_bucket_tagging(ctx, endpoint_a, bucket, "rgwscale-r14-newvalue")
    time.sleep(ctx.config.get("dark_secs", 30))

    utils.start_osd(ctx.admin, osd)
    utils.wait_for_healthy(ctx.admin, timeout=900)
    time.sleep(ctx.config.get("reconnect_secs", 30))

    # poll B: convergence must happen within the accepted bound
    bound = ctx.config.get("convergence_bound", 300)
    converged, took = False, None
    started = time.time()
    while time.time() - started < bound:
        value = _get_bucket_tagging(ctx, endpoint_b, bucket)
        if value == "rgwscale-r14-newvalue":
            converged, took = True, time.time() - started
            break
        time.sleep(10)

    if not converged:
        log.error(
            "R14 FAILED: daemon B still serves the stale metadata after %.0fs "
            "(bound %ss) — missed notify + rgw_cache_expiry_interval=0 = "
            "stale metadata forever (suspect R14)",
            bound,
            bound,
        )
        return False
    log.info(f"R14 PASS: daemon B converged after {took:.0f}s")
    return True


def _put_bucket_tagging(ctx, endpoint, bucket, value):
    """Put bucket tagging (metadata write path that triggers notify)."""
    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    c.put_bucket_tagging(
        Bucket=params["bucket"],
        Tagging={"TagSet": [{"Key": "rgwscale", "Value": params["value"]}]})
    RESULT({"put": params["value"]})
"""
    )
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(endpoint=endpoint, bucket=bucket, value=value),
        name="put_bucket_tagging",
        timeout=300,
    )


def _get_bucket_tagging(ctx, endpoint, bucket):
    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    tagging = c.get_bucket_tagging(Bucket=params["bucket"])
    value = None
    for tag in tagging.get("TagSet", []):
        if tag["Key"] == "rgwscale":
            value = tag["Value"]
    RESULT({"value": value})
"""
    )
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(endpoint=endpoint, bucket=bucket),
        name="get_bucket_tagging",
        timeout=300,
    )
    return result.get("value")


# ---------------------------------------------------------------------------
# R15 — watcher reinit abort() cascade
# ---------------------------------------------------------------------------
def r15_watcher_reinit_abort_cascade(ctx):
    """R15: hard control-pool OSD flapping for an extended period.

    Suspect: ``RGWWatcher::reinit`` calls ``abort()`` after 100 failed
    attempts — a production crash cascade when the control pool flaps.

    Pass: no fleet-wide RGW crash (all daemons still running afterwards).
    """
    osd = control_pool_osd(ctx)
    flap_cycles = ctx.config.get("flap_cycles", 12)
    down_secs = ctx.config.get("down_secs", 45)
    up_secs = ctx.config.get("up_secs", 20)

    log.info(f"R15: flapping osd.{osd} for {flap_cycles} cycles")
    for cycle in range(flap_cycles):
        utils.stop_osd(ctx.admin, osd)
        time.sleep(down_secs)
        utils.start_osd(ctx.admin, osd)
        time.sleep(up_secs)
        alive = _alive_daemon_count(ctx)
        log.info(f"R15 cycle {cycle + 1}/{flap_cycles}: {alive} RGW daemons alive")
        if alive is None:
            break

    utils.start_osd(ctx.admin, osd)
    utils.wait_for_healthy(ctx.admin, timeout=900)
    time.sleep(60)

    expected = len(ctx.daemons)
    alive = _alive_daemon_count(ctx)
    log.info(f"R15: {alive}/{expected} RGW daemons alive after flapping")
    if alive != expected:
        log.error(
            "R15 FAILED: RGW daemons died during control-pool flapping — "
            "RGWWatcher::reinit abort() after 100 attempts (suspect #7)"
        )
        return False
    log.info("R15 PASS: no RGW crashes through control-pool flapping")
    return True


def _alive_daemon_count(ctx):
    try:
        daemons = utils.get_rgw_daemons(ctx.admin)
    except CommandFailed as exc:
        log.warning(f"orch ps failed: {exc}")
        return None
    alive = 0
    for node in ctx.rgw_nodes:
        for daemon in daemons:
            if daemon["hostname"] != node.hostname:
                continue
            try:
                out, _ = node.exec_command(
                    sudo=True,
                    cmd=(
                        "ps -eo args | grep -F "
                        f"'--name {daemon['daemon_name']} ' | grep -v grep | wc -l"
                    ),
                    timeout=60,
                )
                alive += int(utils._read(out).strip() or 0)
            except CommandFailed:
                alive += 0
    return alive


# ---------------------------------------------------------------------------
# R18 — LC noncurrent expiration on a >500-shard versioned bucket
# ---------------------------------------------------------------------------
def r18_noncurrent_expiration_high_shards(ctx):
    """R18: versioned bucket with > rgw_lc_ordered_list_threshold shards
    plus NoncurrentVersionExpiration.

    Suspect: ``num_noncurrent`` computed from listing adjacency (in-code
    "XXX" doubt) takes the unordered path when shards exceed the threshold —
    premature or missed noncurrent deletions.

    Pass: exactly the expected noncurrent versions expire (no premature or
    missed deletions).
    """
    threshold = int(
        utils.ceph_config_get(ctx.admin, "global", "rgw_lc_ordered_list_threshold")
        or 500
    )
    shards = ctx.config.get("shards", threshold + 1)
    utils.assert_option_accepted(
        ctx.admin, "rgw_override_bucket_index_max_shards", value=str(shards)
    )

    bucket = "rgwscale-r18"
    versions_per_key = ctx.config.get("versions_per_key", 5)
    keys = ctx.config.get("keys", 50)
    _create_versioned_bucket(ctx, bucket)

    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    bucket = params["bucket"]
    for k in range(params["keys"]):
        for v in range(params["versions_per_key"]):
            c.put_object(Bucket=bucket, Key=f"nc/key-{k:04d}",
                         Body=bytes([k % 200]) * 1024)
    RESULT({"keys": params["keys"], "versions": params["versions_per_key"]})
"""
    )
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, keys=keys, versions_per_key=versions_per_key),
        name="r18_seed_versions",
        timeout=1800,
    )

    # NoncurrentVersionExpiration: keep 1 noncurrent version (the newest
    # noncurrent), expire the rest
    keep_noncurrent = ctx.config.get("keep_noncurrent", 1)
    rule = {
        "Rules": [
            {
                "ID": "expire-noncurrent",
                "Status": "Enabled",
                "Filter": {},
                "NoncurrentVersionExpiration": {
                    "NoncurrentDays": 1,
                    "NewerNoncurrentVersions": keep_noncurrent,
                },
            }
        ]
    }
    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    c.put_bucket_lifecycle_configuration(
        Bucket=params["bucket"], LifecycleConfiguration=params["lifecycle"])
    RESULT({"rules": 1})
"""
    )
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, lifecycle=rule),
        name="r18_put_rule",
    )

    # shrink the LC day so the rule fires in seconds, then process
    interval = ctx.config.get("lc_debug_interval", 10)
    for daemon in ctx.daemons:
        utils.ceph_config_set(
            ctx.admin, f"client.{daemon['daemon_name']}",
            "rgw_lc_debug_interval", str(interval),
        )
    _restart_rgw(ctx)
    for _ in range(ctx.config.get("lc_rounds", 6)):
        utils.rgw_admin(ctx.ops, "lc process --bucket=" + bucket)
        time.sleep(interval * 2)

    # expected: per key, current + keep_noncurrent versions remain
    expected_per_key = 1 + keep_noncurrent
    counts = _version_counts(ctx, bucket)
    wrong = {k: v for k, v in counts.items() if v != expected_per_key}
    log.info(
        f"R18: {len(counts)} keys, expected {expected_per_key} versions each; "
        f"{len(wrong)} keys deviate (sample: "
        f"{dict(list(wrong.items())[:5])})"
    )
    if wrong:
        premature = sum(1 for v in wrong.values() if v < expected_per_key)
        missed = sum(1 for v in wrong.values() if v > expected_per_key)
        log.error(
            "R18 FAILED: %d keys with premature deletions, %d with missed "
            "deletions — num_noncurrent adjacency computation on the "
            "unordered >%d-shard path (suspect R18)",
            premature,
            missed,
            threshold,
        )
        return False
    log.info("R18 PASS: noncurrent expiration exact on the high-shard path")
    return True


def _create_versioned_bucket(ctx, bucket):
    script = utils.client_script(
        """
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    c.put_bucket_versioning(
        Bucket=PARAMS["bucket"], VersioningConfiguration={"Status": "Enabled"})
    RESULT({"versioned": True})
"""
    )
    utils.run_client_script(
        ctx.client, script, params=ctx.s3_params(bucket=bucket), name="mkvbucket"
    )


def _version_counts(ctx, bucket):
    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    counts = {}
    token = None
    while True:
        kw = {"Bucket": params["bucket"], "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = c.list_object_versions(**kw)
        for v in resp.get("Versions", []):
            counts[v["Key"]] = counts.get(v["Key"], 0) + 1
        token = resp.get("NextContinuationToken")
        if not token:
            break
    RESULT(counts)
"""
    )
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket),
        name="version_counts",
        timeout=600,
    )


def _restart_rgw(ctx):
    import json

    services = utils.run_ceph(ctx.admin, "orch ls --service-type rgw --format json")
    for svc in json.loads(services):
        utils.run_ceph(ctx.admin, f"orch restart {svc}", timeout=600)
    time.sleep(30)


# ---------------------------------------------------------------------------
# R33 — 10M-entry LRU behaviour and `cache list` under load
# ---------------------------------------------------------------------------
def r33_cache_list_under_load(ctx):
    """R33: fill the (10M-entry) LRU with metadata churn; run
    ``cache list`` on the admin socket while loaded.

    Suspect: promotion takes the write lock once per lru_window (lru_size/2
    = 5M ops); ``cache list`` iterates all entries under a shared lock that
    blocks writers.

    Pass: daemon stays responsive (request latency bounded) while
    ``cache list`` runs; memory profile recorded.
    """
    buckets = ctx.config.get("churn_buckets", 200)
    churn_prefix = f"churn-{int(time.time())}"

    # metadata churn: many head_bucket/list_buckets cycles across many
    # buckets -> distinct cache entries
    script = utils.client_script(
        """
def main():
    import threading, time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    for i in range(params["buckets"]):
        c.create_bucket(Bucket=f"{params['prefix']}-{i:04d}")
    stop = threading.Event()
    ops = {"count": 0}

    def churn():
        while not stop.is_set():
            for i in range(params["buckets"]):
                c.head_bucket(Bucket=f"{params['prefix']}-{i:04d}")
                ops["count"] += 1

    threads = [threading.Thread(target=churn, daemon=True) for _ in range(4)]
    for t in threads:
        t.start()
    # churn for the configured duration, then report
    time.sleep(params["duration"])
    stop.set()
    time.sleep(5)
    RESULT({"ops": ops["count"]})
"""
    )
    churn_path = "/tmp/r33_churn.py"
    payload = (
        "PARAMS = "
        + repr(
            ctx.s3_params(
                buckets=buckets,
                prefix=churn_prefix,
                duration=ctx.config.get("churn_secs", 300),
            )
        )
        + "\n"
        + script
    )
    with ctx.client.remote_file(sudo=True, file_name=churn_path, file_mode="w") as fh:
        fh.write(payload)
    ctx.client.exec_command(
        sudo=False,
        cmd=f"nohup python3 {churn_path} > /tmp/r33_churn.log 2>&1 &",
        long_running=True,
        check_ec=False,
    )
    time.sleep(30)  # let churn build up

    daemon = ctx.daemons[0]
    node = next(
        (n for n in ctx.rgw_nodes if n.hostname == daemon["hostname"]),
        ctx.rgw_nodes[0],
    )
    rss_before = utils.daemon_rss_kb(node, daemon["daemon_name"])

    # while loaded: run `cache list` on the admin socket and time it
    started = time.time()
    listing = utils.rgw_daemon_admin_socket(node, daemon["daemon_name"], "cache list")
    list_secs = time.time() - started
    entries = (
        len(listing) if isinstance(listing, list) else str(listing)[:200]
    )
    rss_after = utils.daemon_rss_kb(node, daemon["daemon_name"])

    # the daemon must have stayed responsive: probe via S3 during/after
    probe = measure_metadata_latency(
        ctx, churn_prefix + "-0000", iterations=20
    )

    log.info(
        f"R33: cache list took {list_secs:.1f}s, entries={entries}, "
        f"RSS {rss_before / 1024 / 1024:.2f} -> {rss_after / 1024 / 1024:.2f} GiB, "
        f"probe p50={probe['p50']:.3f}s max={probe['max']:.3f}s"
    )
    stall_threshold = ctx.config.get("stall_threshold", 30)
    if probe["max"] > stall_threshold:
        log.error(
            "R13/R33 FAILED: RGW stalled (max request %.1fs > %ss) while "
            "cache list held its lock under load",
            probe["max"],
            stall_threshold,
        )
        return False
    log.info("R33 PASS: cache list did not stall the daemon under load")
    return True


# ---------------------------------------------------------------------------
SCENARIOS = {
    "R13": r13_watch_bounce_cache_collapse,
    "R14": r14_stale_metadata_no_expiry,
    "R15": r15_watcher_reinit_abort_cascade,
    "R18": r18_noncurrent_expiration_high_shards,
    "R33": r33_cache_list_under_load,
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
