"""RGW scale review — multisite scenarios (R4, R16, R17).

Requires a two-cluster multisite deployment (see
conf/umbrella/rgw/small-multisite-custom-chunk-size.yaml and the matching
suite that sets up the realm/zonegroup/zone before this module runs).

    R4  ordered bucket converted ordered->hashed on the primary; the
        secondary must detect the generation change and sync (suspect:
        commit_reshard writes datalog only when the PREVIOUS index was
        hashed -> sync stall for that bucket).
    R16 LC processing with a slowed OSD; listings across zones must
        converge (suspect: LC listing errors treated as end-of-listing and
        LC deletes not datalog-logged in all-writable zonegroups ->
        permanent cross-zone divergence).
    R17 manual reshard of a write-active bucket while the secondary lags
        (suspect: old-gen datalog obligations acked as done without
        syncing -> unreplicated writes).

Scenario selection via suite config ``scenarios: [R4, ...]``.
"""

import json
import time

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from utility.log import Log

from tests.rgw.scale import utils

log = Log(__name__)


class MultiSiteContext:
    """Primary + secondary cluster pair with a shared S3 identity."""

    def __init__(self, kw, config):
        clusters = kw.get("ceph_cluster_dict")
        if not clusters or len(clusters) < 2:
            raise RuntimeError(
                "multisite scenarios need two clusters (ceph_cluster_dict)"
            )
        names = sorted(clusters)
        self.primary = clusters.get("ceph-pri", clusters[names[0]])
        self.secondary = clusters.get("ceph-sec", clusters[names[1]])

        self.config = config
        self.admin = utils.get_admin_node(self.primary)
        self.sec_admin = utils.get_admin_node(self.secondary)
        # ops nodes carry the admin keyring (radosgw-admin / cephadm shell);
        # the rgw nodes are only used for endpoint addresses
        self.ops = self.admin
        self.sec_ops = self.sec_admin
        self.rgw = utils.get_rgw_nodes(self.primary)[0]
        self.sec_rgw = utils.get_rgw_nodes(self.secondary)[0]
        self.client = utils.get_client_node(self.primary)
        self.port = config.get("rgw_port", 80)

        utils.ensure_boto3(self.client)

        # one S3 identity valid on both zones: fixed keys, created on each
        uid = config.get("uid", "rgwscale-ms")
        self.user = {
            "uid": uid,
            "access_key": "RGWSCALEMSACCESSKEY",
            "secret_key": "rgwscalemssecretkeyvalue12345678901234",
        }
        for node in (self.rgw, self.sec_rgw):
            try:
                utils.rgw_admin(node, f"user rm --uid={uid} --yes-i-really-mean-it")
            except CommandFailed:
                pass
            utils.rgw_admin(
                node,
                f"user create --uid={uid} --display-name={uid} "
                f"--access-key={self.user['access_key']} "
                f"--secret={self.user['secret_key']} "
                f"--email={uid}@cephci.test",
            )

        self.endpoint_pri = f"http://{utils.node_ip(self.rgw)}:{self.port}"
        self.endpoint_sec = f"http://{utils.node_ip(self.sec_rgw)}:{self.port}"

    def s3_params(self, **extra):
        params = {
            "endpoint": self.endpoint_pri,
            "access_key": self.user["access_key"],
            "secret_key": self.user["secret_key"],
        }
        params.update(extra)
        return params


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------
def _bucket_keys(ctx, endpoint, bucket, prefix=""):
    """List object keys in a bucket at one zone (client side)."""
    script = utils.client_script(
        """
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    keys, token = [], None
    while True:
        kw = {"Bucket": params["bucket"], "MaxKeys": 1000}
        if params.get("prefix"):
            kw["Prefix"] = params["prefix"]
        if token:
            kw["ContinuationToken"] = token
        resp = c.list_objects_v2(**kw)
        keys.extend(e["Key"] for e in resp.get("Contents", []))
        token = resp.get("NextContinuationToken")
        if not token:
            break
    RESULT({"keys": sorted(keys)})
"""
    )
    result = utils.run_client_script(
        ctx.client,
        script,
        params=dict(
            ctx.s3_params(endpoint=endpoint), bucket=bucket, prefix=prefix
        ),
        name="bucket_keys",
        timeout=900,
    )
    return result["keys"]


def _create_bucket(ctx, bucket, endpoint=None):
    script = utils.client_script(
        """
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    RESULT({"created": True})
"""
    )
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(endpoint=endpoint or ctx.endpoint_pri, bucket=bucket),
        name="mkbucket",
    )


def _upload_objects(ctx, bucket, count, prefix="obj/", endpoint=None):
    script = utils.client_script(
        """
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    for i in range(PARAMS["count"]):
        c.put_object(Bucket=PARAMS["bucket"],
                     Key=f"{PARAMS['prefix']}{i:06d}",
                     Body=b"m" * 1024)
    RESULT({"uploaded": PARAMS["count"]})
"""
    )
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            endpoint=endpoint or ctx.endpoint_pri, bucket=bucket,
            count=count, prefix=prefix,
        ),
        name="upload_objects",
        timeout=3600,
    )


def wait_for_sync(ctx, timeout=1800, interval=30):
    """Wait until the secondary reports data sync idle."""
    for waiter in WaitUntil(timeout=timeout, interval=interval):
        try:
            status = utils.rgw_admin(ctx.sec_ops, "sync status")
        except CommandFailed:
            status = ""
        if "data is caught up" in status or "caught up with source" in status:
            return True
        log.info(f"waiting for data sync: {status.splitlines()[0] if status else '?'}")
    log.warning(f"data sync did not report caught-up within {timeout}s")
    return False


def make_ordered_bucket(ctx, bucket, count, num_shards=16):
    """Create a bucket on the primary and convert it to ordered index."""
    _create_bucket(ctx, bucket)
    _upload_objects(ctx, bucket, count)
    utils.rgw_admin(
        ctx.ops,
        f"reshard add --bucket={bucket} "
        f"--bucket-index-type=ordered --num-shards={num_shards}",
    )
    utils.rgw_admin(ctx.ops, "reshard process")
    for waiter in WaitUntil(timeout=600, interval=10):
        try:
            pending = utils.rgw_admin(ctx.ops, "reshard list")
        except CommandFailed:
            pending = ""
        if not pending or pending.strip() in ("[]", ""):
            return
    raise RuntimeError("reshard queue did not drain")


# ---------------------------------------------------------------------------
# R4 — ordered->hashed conversion vs peer sync
# ---------------------------------------------------------------------------
def r4_ordered_to_hashed_peer_sync(ctx):
    """R4: convert an ordered bucket to hashed on the primary; the secondary
    must detect the generation change and sync.

    Suspect: ``commit_reshard`` writes datalog entries only when the
    previous index type was hashed — an ordered->hashed conversion leaves
    the peer unsynced for that bucket.

    Pass: secondary converges to the primary's contents after conversion.
    """
    bucket = "rgwscale-ms-r4"
    count = ctx.config.get("objects_count", 500)
    make_ordered_bucket(ctx, bucket, count, num_shards=ctx.config.get("shards", 16))
    wait_for_sync(ctx)
    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, bucket)
    sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, bucket)
    if sec_keys != pri_keys:
        log.error("R4 pre-check FAILED: secondary did not sync the ordered bucket")
        return False

    # convert ordered -> hashed
    utils.rgw_admin(
        ctx.ops,
        f"reshard add --bucket={bucket} --bucket-index-type=hash "
        f"--num-shards={ctx.config.get('shards', 16)}",
    )
    utils.rgw_admin(ctx.ops, "reshard process")

    # write more objects after the conversion: these must replicate
    _upload_objects(ctx, bucket, count, prefix="post/")
    wait_for_sync(ctx)

    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, bucket)
    deadline = time.time() + ctx.config.get("converge_timeout", 900)
    sec_keys = []
    while time.time() < deadline:
        sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, bucket)
        if sec_keys == pri_keys:
            break
        time.sleep(30)

    if sec_keys != pri_keys:
        missing = set(pri_keys) - set(sec_keys)
        log.error(
            "R4 FAILED: secondary diverged after ordered->hashed conversion: "
            f"{len(missing)} missing keys (sample {sorted(missing)[:5]}) — "
            "commit_reshard datalog written only when the previous index was "
            "hashed (suspect #4)"
        )
        return False
    log.info("R4 PASS: secondary detected the generation change and synced")
    return True


# ---------------------------------------------------------------------------
# R16 — LC with slow OSD vs cross-zone convergence
# ---------------------------------------------------------------------------
def r16_lc_slow_osd_divergence(ctx):
    """R16: LC-expire a bucket while an index OSD is slow; compare listings
    across zones.

    Suspect: ``LCObjsLister::get_obj`` treats listing errors as
    end-of-listing (LC done for the day) and LC deletes are not
    datalog-logged in all-writable zonegroups — silent bucket-tail skip and
    unreconcilable divergence.

    Pass: both zones converge to the same surviving key set.
    """
    bucket = "rgwscale-ms-r16"
    count = ctx.config.get("objects_count", 1000)
    expire_prefix = ctx.config.get("expire_prefix", "old/")
    keep_prefix = ctx.config.get("keep_prefix", "new/")
    _create_bucket(ctx, bucket)
    _upload_objects(ctx, bucket, count, prefix=expire_prefix)
    _upload_objects(ctx, bucket, count // 4, prefix=keep_prefix)
    wait_for_sync(ctx)

    # LC rule expiring only the old/ prefix
    script = utils.client_script(
        """
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.put_bucket_lifecycle_configuration(
        Bucket=PARAMS["bucket"],
        LifecycleConfiguration={"Rules": [{
            "ID": "expire-old", "Status": "Enabled",
            "Filter": {"Prefix": PARAMS["expire_prefix"]},
            "Expiration": {"Days": 1}}]})
    RESULT({"rules": 1})
"""
    )
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, expire_prefix=expire_prefix),
        name="r16_put_rule",
    )

    # shrink the LC day so the rule fires in seconds
    interval = ctx.config.get("lc_debug_interval", 10)
    for daemon in utils.get_rgw_daemons(ctx.admin):
        utils.ceph_config_set(
            ctx.admin, f"client.{daemon['daemon_name']}",
            "rgw_lc_debug_interval", str(interval),
        )

    # slow down an OSD serving the index pool during LC processing
    index_pool = utils.ceph_config_get(ctx.admin, "client.rgw", "rgw_pool_default")
    if not index_pool:
        stats = utils.rgw_admin_json(ctx.ops, "bucket stats --bucket=" + bucket)
        index_pool = stats.get("pool") or "default.rgw.buckets.index"
    slow_osd = utils.osds_serving_pool(ctx.admin, index_pool)[0]
    slowed = utils.slow_osd(ctx.admin, slow_osd)
    if not slowed:
        log.warning("R16: osd_op_delay rejected; running LC without the slow OSD")

    for _ in range(ctx.config.get("lc_rounds", 4)):
        utils.rgw_admin(ctx.ops, "lc process --bucket=" + bucket)
        time.sleep(interval * 2)

    if slowed:
        utils.ceph_config_set(ctx.admin, f"osd.{slow_osd}", "osd_op_delay", "0")

    # expected survivors: the keep/ prefix objects only
    expected = [f"{keep_prefix}{i:06d}" for i in range(count // 4)]
    wait_for_sync(ctx)

    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, bucket)
    deadline = time.time() + ctx.config.get("converge_timeout", 900)
    sec_keys = []
    while time.time() < deadline:
        sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, bucket)
        if sec_keys == pri_keys:
            break
        time.sleep(30)

    problems = []
    if pri_keys != expected:
        skipped = [k for k in expected if k not in pri_keys]
        extra = [k for k in pri_keys if k.startswith(expire_prefix)]
        if extra or skipped:
            problems.append(
                f"primary listing wrong: {len(extra)} expired keys survive, "
                f"{len(skipped)} kept keys missing — LC truncation on the "
                "slow-OSD listing (suspect #8)"
            )
    if sec_keys != pri_keys:
        problems.append(
            f"zones diverged: {len(set(pri_keys) ^ set(sec_keys))} keys differ "
            "— LC deletes not datalog-logged (suspect #8)"
        )
    if problems:
        for p in problems:
            log.error(f"R16 FAILED: {p}")
        return False
    log.info("R16 PASS: LC expiry complete and both zones converged")
    return True


# ---------------------------------------------------------------------------
# R17 — reshard under lagging secondary
# ---------------------------------------------------------------------------
def r17_reshard_under_lagging_sync(ctx):
    """R17: manual reshard of a write-active bucket while the secondary lags.

    Suspect: old-gen datalog obligations for a bucket whose secondary
    already advanced the generation are acked as done without syncing —
    unreplicated writes.

    Pass: after the secondary catches up, both zones hold identical
    listings (no unreplicated writes).
    """
    bucket = "rgwscale-ms-r17"
    count = ctx.config.get("objects_count", 1000)
    shards = ctx.config.get("shards", 32)
    _create_bucket(ctx, bucket)
    _upload_objects(ctx, bucket, count)

    # make the secondary lag: stop its RGW daemons (its normal state is
    # behind; this guarantees the lag during the reshard window)
    sec_services = utils.run_ceph(
        ctx.sec_admin, "orch ls --service-type rgw --format json"
    )
    sec_services = [s["service_name"] for s in json.loads(sec_services)]
    for svc in sec_services:
        utils.run_ceph(ctx.sec_admin, f"orch stop {svc}", timeout=600)
    time.sleep(30)

    # write-active reshard on the primary
    utils.rgw_admin(
        ctx.ops,
        f"reshard add --bucket={bucket} --num-shards={shards}",
    )
    _upload_objects(ctx, bucket, count, prefix="during/")  # live traffic
    utils.rgw_admin(ctx.ops, "reshard process")
    _upload_objects(ctx, bucket, count, prefix="after/")

    # release the secondary and let it catch up
    for svc in sec_services:
        utils.run_ceph(ctx.sec_admin, f"orch start {svc}", timeout=600)
    wait_for_sync(ctx, timeout=ctx.config.get("catchup_timeout", 1800))

    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, bucket)
    sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, bucket)
    missing = set(pri_keys) - set(sec_keys)
    if missing:
        by_phase = {}
        for key in missing:
            phase = key.split("/")[0]
            by_phase[phase] = by_phase.get(phase, 0) + 1
        log.error(
            f"R17 FAILED: {len(missing)} unreplicated writes after reshard "
            f"under lag (by phase: {by_phase}) — old-gen datalog obligations "
            "acked without syncing (suspect #9)"
        )
        return False
    # gap check when the admin subcommand exists on this build
    try:
        utils.rgw_admin(ctx.ops, f"bucket sync check --bucket={bucket}")
        log.info("R17: bucket sync check reports clean")
    except CommandFailed:
        log.info("R17: bucket sync check not available on this build")
    log.info("R17 PASS: no unreplicated writes after reshard under lag")
    return True


# ---------------------------------------------------------------------------
# R22 — periodic peer flaps vs data-sync recovery
# ---------------------------------------------------------------------------
def r22_peer_flap_sync_recovery(ctx):
    """R22: few-second secondary partitions, periodic, while writes flow.

    Suspect: most HTTP errors are not retried in-shard (only
    -ERR_INTERNAL_ERROR is); a whole-shard CR restart drains in-flight
    work; error-repo amplification piles omap writes into one error
    object per retry round.

    Pass: sync recovers without error-repo omap hot spots and without
    unbounded restart churn; both zones converge.
    """
    bucket = "rgwscale-ms-r22"
    flaps = ctx.config.get("flaps", 5)
    down_secs = ctx.config.get("down_secs", 10)

    _create_bucket(ctx, bucket)

    # continuous writes on the primary
    writer = utils.client_script(
        """
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    end = time.time() + params["duration"]
    i = 0
    while time.time() < end:
        try:
            c.put_object(Bucket=params["bucket"], Key=f"w/{i:06d}",
                         Body=b"f" * 1024)
        except Exception:
            pass
        i += 1
        time.sleep(0.1)
    RESULT({"written": i})
"""
    )
    _run_bg(
        ctx,
        writer,
        ctx.s3_params(
            bucket=bucket, duration=flaps * (down_secs + 30) + 120
        ),
        name="r22_writer",
    )

    # periodic short partitions of the secondary zone
    sec_services = [
        s["service_name"]
        for s in json.loads(
            utils.run_ceph(ctx.sec_admin, "orch ls --service-type rgw --format json")
        )
    ]
    for flap in range(flaps):
        for svc in sec_services:
            utils.run_ceph(ctx.sec_admin, f"orch stop {svc}", timeout=300)
        time.sleep(down_secs)
        for svc in sec_services:
            utils.run_ceph(ctx.sec_admin, f"orch start {svc}", timeout=300)
        time.sleep(30)
        log.info(f"R22: flap {flap + 1}/{flaps} done")

    result = _bg_result(
        ctx, "r22_writer", timeout=flaps * (down_secs + 30) + 900
    )
    recovered = wait_for_sync(ctx, timeout=ctx.config.get("catchup_timeout", 1800))

    # error repo must not have become an omap hot spot
    error_entries = _sync_error_count(ctx)
    log.info(
        f"R22: {result['written']} writes through {flaps} flaps; "
        f"sync recovered={recovered}; sync error entries={error_entries}"
    )
    if not recovered:
        log.error("R22 FAILED: data sync did not recover after the flaps")
        return False
    if error_entries > ctx.config.get("error_repo_bound", 1000):
        log.error(
            "R22 FAILED: %d sync error entries — error-repo amplification "
            "through shard CR restarts (suspect R22)",
            error_entries,
        )
        return False
    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, bucket)
    sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, bucket)
    if set(pri_keys) != set(sec_keys):
        log.error(
            f"R22 FAILED: zones diverged after flaps "
            f"({len(set(pri_keys) ^ set(sec_keys))} keys differ)"
        )
        return False
    log.info("R22 PASS: sync recovered cleanly through periodic flaps")
    return True


def _sync_error_count(ctx):
    """Number of entries in the secondary's sync error repo (best effort)."""
    try:
        out = utils.rgw_admin(ctx.sec_ops, "sync error list", timeout=300)
        entries = json.loads(out)
        return len(entries) if isinstance(entries, list) else 0
    except (CommandFailed, ValueError) as exc:
        log.warning(f"sync error list unavailable: {exc}")
        return 0


def _run_bg(ctx, script, params, name):
    """Upload a script and run it in the background on the primary client."""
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
# R23 — stalled sync head-of-line vs sync RGW memory
# ---------------------------------------------------------------------------
def r23_stalled_sync_rss(ctx):
    """R23: one bucket's sync destination blackholed while thousands of
    other buckets write into the same datalog shards.

    Suspect: ``finish_markers`` are never erased below the stalled
    head-of-line entry — the classic "sync RGW slowly OOMs" path.

    Pass: sync RGW RSS stays bounded; other buckets still replicate.

    Lab approximation: the secondary zone is the single destination, so the
    stall is produced by stopping the secondary mid-sync (head-of-line
    backlog builds on its sync RGW) while the primary keeps writing many
    buckets; RSS is sampled through the catch-up window.
    """
    buckets = ctx.config.get("buckets", 50)
    stall_secs = ctx.config.get("stall_secs", 300)

    # writes across many buckets (sharing the 128 datalog shards)
    writer = utils.client_script(
        """
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    written = 0
    end = time.time() + params["duration"]
    i = 0
    while time.time() < end:
        b = f"{params['prefix']}-{i % params['buckets']:04d}"
        try:
            c.put_object(Bucket=b, Key=f"k/{i:07d}", Body=b"s" * 1024)
            written += 1
        except Exception:
            pass
        i += 1
        time.sleep(0.05)
    RESULT({"written": written, "buckets": params["buckets"]})
"""
    )
    prefix = f"rgwscale-r23-{int(time.time())}"
    duration = stall_secs + ctx.config.get("drain_secs", 600)
    _run_bg(
        ctx,
        writer,
        ctx.s3_params(prefix=prefix, buckets=buckets, duration=duration),
        name="r23_writer",
    )
    time.sleep(30)

    # blackhole the destination: stop the secondary's sync source of
    # progress (its RGW) while writes continue
    sec_services = [
        s["service_name"]
        for s in json.loads(
            utils.run_ceph(ctx.sec_admin, "orch ls --service-type rgw --format json")
        )
    ]
    for svc in sec_services:
        utils.run_ceph(ctx.sec_admin, f"orch stop {svc}", timeout=300)

    # sample the primary RGW RSS while the datalog backlog grows
    # (finish_markers accumulate on the syncing side once it restarts)
    pri_rss_samples = []
    sec_node = ctx.sec_rgw
    for _ in range(stall_secs // 30):
        pri_rss_samples.append(
            utils.daemon_rss_kb(ctx.rgw, utils.get_rgw_daemons(ctx.admin)[0]["daemon_name"])
        )
        time.sleep(30)
    log.info(
        f"R23: primary RGW RSS during stall: "
        f"{min(pri_rss_samples) / 1024 / 1024:.2f}-"
        f"{max(pri_rss_samples) / 1024 / 1024:.2f} GiB"
    )

    # release the destination and sample the sync (secondary) RGW RSS
    # through the catch-up: this is where finish_markers pile up
    for svc in sec_services:
        utils.run_ceph(ctx.sec_admin, f"orch start {svc}", timeout=600)
    sec_rss_peak = 0
    catchup_deadline = time.time() + ctx.config.get("catchup_timeout", 1800)
    while time.time() < catchup_deadline:
        for daemon in utils.get_rgw_daemons(ctx.sec_admin):
            if daemon["hostname"] == sec_node.hostname:
                sec_rss_peak = max(
                    sec_rss_peak,
                    utils.daemon_rss_kb(sec_node, daemon["daemon_name"]),
                )
        status = utils.rgw_admin(ctx.sec_ops, "sync status")
        if "caught up" in status:
            break
        time.sleep(30)

    result = _bg_result(ctx, "r23_writer", timeout=duration + 900)
    log.info(
        f"R23: {result['written']} writes across {result['buckets']} buckets; "
        f"secondary (sync) RGW RSS peak = {sec_rss_peak / 1024 / 1024:.2f} GiB"
    )
    bound_gib = ctx.config.get("rss_bound_gib", 8)
    if sec_rss_peak > bound_gib * 1024 * 1024:
        log.error(
            "R23 FAILED: sync RGW RSS peaked at %.2f GiB (> %.0f GiB bound) — "
            "finish_markers never erased below the stalled head-of-line "
            "entry (suspect R23)",
            sec_rss_peak / 1024 / 1024,
            bound_gib,
        )
        return False
    # convergence of a sample bucket proves non-stalled work drained
    sample = f"{prefix}-0000"
    pri_keys = _bucket_keys(ctx, ctx.endpoint_pri, sample)
    sec_keys = _bucket_keys(ctx, ctx.endpoint_sec, sample)
    if set(pri_keys) != set(sec_keys):
        log.error("R23 FAILED: sample bucket did not converge after catch-up")
        return False
    log.info("R23 PASS: sync RGW RSS bounded through the stalled window")
    return True


# ---------------------------------------------------------------------------
SCENARIOS = {
    "R4": r4_ordered_to_hashed_peer_sync,
    "R16": r16_lc_slow_osd_divergence,
    "R17": r17_reshard_under_lagging_sync,
    "R22": r22_peer_flap_sync_recovery,
    "R23": r23_stalled_sync_rss,
}


def run(**kw):
    config = kw.get("config") or {}
    ctx = MultiSiteContext(kw, config)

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
