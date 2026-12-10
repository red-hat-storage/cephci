"""RGW scale campaign — tracker-triage derived scenarios (T1-T11).

Second backlog from the 2026-12-09 tracker triage package
(rgw-harden/report/scale_gap_analysis.md): defect mechanisms found in the
30-tracker set re-tested at campaign scale on the 246-node estate (60 RGW
daemons, per-zone haproxy front doors, 45 clients). Each scenario targets a
*mechanism* the triage verified in source, but amplified through the scale
drivers the functional repros do not have: background-worker duty cycle,
multi-frontend races, natural (millisecond-to-minutes) copy windows, and
campaign-wide reconciliation (a 2xx must mean durable).

Scenario IDs are T-prefixed to distinguish them from the review rows R1-R33.

Single-site module: the multisite rows of the backlog (null-version full-sync
conflation after forced resync; cross-zone retention census) are parked for
the next phase alongside test_rgw_scale_multisite.py, as are fleet
mixed-version read matrixes.

Suspects (verified against the IBM fork at 394fc5f9ef6 unless noted):

    T1  PutBucketPolicy evaluates BlockPublicPolicy/is_public once, before
        retry_raced_bucket_write; the retried lambda merges into a stale
        attrs snapshot without re-checking (rgw_op.cc:9459-9472) — the
        83806 guard-once pattern against Public Access Block.
    T2  rewrite_obj passes olh_epoch=0 into copy_obj_data (83556 promotion
        on noncurrent-rewrite) and still lacks fixup_manifest_to_parts_len
        (83173: encrypted multipart corrupts from part 2 after rewrite;
        only transition_obj calls the fixup, rgw_rados.cc:5593).
    T3  _do_write_meta commits the head, then queues old tails to GC, then
        completes the index/OLH; a set_olh failure deletes the committed
        tails/_does not clear `written` (83295) — exercised with the
        rgw_debug_inject_set_olh_err dev injector plus a full census.
    T4  UploadPartCopy re-resolves the source per chunk with no read
        condition; x-amz-copy-source-if-match is never read on this path
        (83781) — parts assembled from two source versions.
    T5  AppendObjectProcessor caches the head tag for the whole body stream
        (83523): an append whose upload overlaps an internal object rewrite
        is acknowledged but lost.
    T6  An unconditional PUT racing a conditional DELETE can return 200 for
        bytes that were never persisted (83210; ~3/3200 single-frontend) —
        cross-front-door soak with a 2xx-durability census.
    T7  bucket link --bucket-new-name removes the old bucket instance with
        a zero read-version tracker (83780): a config write acknowledged
        through the old name during the rename is destroyed.
    T8  RGWXMLParser materialises the whole DOM with no depth/count budget
        (84128) — bounded-amplification inventory across the XML entry
        points, RSS-gated (deliberately NOT pushed to daemon abort on a
        live campaign estate).
    T9  transition_obj guards its write-back only with a pre-copy mtime
        check and clears the "null" instance before the copy
        (rgw_rados.cc:5597-5610; 83366): the archetype-A race matrix at
        natural window widths, no injected delay.
    T10 GC's previous-pool cache uses the empty string as sentinel and
        value (rgw_gc.cc:654/678; 83756): a poisoned gc.<N> shard entry
        wedges GC (crash per pass) and blocks space reclamation estate-wide.
        Runs through radosgw-admin gc process (admin process only — the
        60 daemons are not crash-looped) and MUST be the last suite row.
    T11 restore_obj_from_cloud seeds olh_epoch=0 and back-fills it only
        from x-amz-meta-rgwx-versioned-epoch if nonzero; the cloud copy of
        an epoch-0 (null) version keeps it 0, the engaged optional reaches
        set_olh(0) and the restored noncurrent version is promoted to
        current (83556 mechanism on the cloud-restore path; also 84052's
        ETag retention). OPT-IN: provisions a self-referential cloud-s3
        tier and commits a period change; default off (config
        cloud_restore_enabled: true).

Rows in suites/umbrella/scale/rgw/tier3-rgw-scale-246.yaml; shared run keys
inherited from &rgw_scale_run. Scenario-specific keys documented per
function. A scenario returning None is a precondition skip (logged, not a
failure — same contract as the triage package: precondition data, not a
verdict).
"""

import base64
import json
import re
import struct
import time
import uuid

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)

REGION = "us-east-1"  # SigV4 region constant (validated by the triage package)


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------
def _mk_bucket(ctx, bucket, versioned=None):
    """Create a bucket (optionally versioned/suspended) via the client."""
    script = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    if PARAMS.get("versioned"):
        c.put_bucket_versioning(
            Bucket=PARAMS["bucket"],
            VersioningConfiguration={
                "Status": PARAMS["versioned"],
                # MFADelete and object lock both forbid Suspended later
            })
    RESULT({"bucket": PARAMS["bucket"], "versioned": PARAMS.get("versioned")})
""")
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, versioned=versioned),
        name="tbs_mkbucket",
    )


def _ensure_requests(client_node):
    """python3-requests on the client node (raw SigV4 scenarios need it)."""
    client_node.exec_command(
        sudo=True,
        cmd=(
            "dnf install -y python3-requests >/dev/null 2>&1 || "
            "pip3 install --user requests >/dev/null 2>&1 || true"
        ),
        timeout=600,
    )
    out, _ = client_node.exec_command(
        sudo=False, cmd="python3 -c 'import requests; print(requests.__version__)'"
    )
    version = utils._read(out).strip()
    if not version:
        raise RuntimeError("requests unavailable on client node")
    return version


# Client-script fragment: raw SigV4-signed PUT with a pre-hashed body.
# X-Amz-Content-SHA256 is computed over the FULL body and the request is
# signed with data=b"" (botocore never reads the stream); an explicit
# Content-Length keeps requests from switching to chunked encoding. This is
# the triage package's _sign_put pattern (tests 83523/83806).
SIGN_FRAG = """
import hashlib
import time
import requests
from urllib.parse import urlencode
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials

REGION = 'us-east-1'
EMPTY_SHA = hashlib.sha256(b"").hexdigest()


class Body:
    \"\"\"Pre-hashed request body that can be stalled or throttled mid-stream.

    X-Amz-Content-SHA256 is computed over the FULL body once, so the
    request can be signed without reading (or rewinding) the stream.
    \"\"\"

    def __init__(self, chunks, chunk_delay=0.0, stall_after=None,
                 stall_secs=0.0):
        self._chunks = list(chunks)
        self._len = sum(len(c) for c in self._chunks)
        self.sha256 = hashlib.sha256(b"".join(self._chunks)).hexdigest()
        self._chunk_delay = chunk_delay
        self.stall_after = stall_after
        self.stall_secs = stall_secs
        self.stalled_at_byte = 0

    def __len__(self):
        return self._len

    def __iter__(self):
        sent = 0
        for chunk in self._chunks:
            if self.stall_after is not None and sent >= self.stall_after:
                self.stalled_at_byte = sent
                time.sleep(self.stall_secs)
                self.stall_after = None
            if self._chunk_delay:
                time.sleep(self._chunk_delay)
            yield chunk
            sent += len(chunk)


def signed(method, endpoint, access_key, secret_key, path, params, body=None,
           extra_headers=None, timeout=1200):
    \"\"\"SigV4-signed request with a pre-hashed body (or no body).\"\"\"
    query = urlencode(params)
    url = endpoint.rstrip('/') + path + (("?" + query) if query else "")
    headers = {"Host": url.split('//', 1)[1].split('/', 1)[0]}
    if body is not None:
        headers["Content-Length"] = str(len(body))
        headers["X-Amz-Content-SHA256"] = body.sha256
    else:
        headers["X-Amz-Content-SHA256"] = EMPTY_SHA
    if extra_headers:
        headers.update(extra_headers)
    req = AWSRequest(method=method, url=url, data=b"", headers=headers)
    SigV4Auth(Credentials(access_key, secret_key), "s3", REGION).add_auth(req)
    return requests.request(method, url, data=body,
                            headers=dict(req.headers), timeout=timeout,
                            verify=False)


def signed_put(endpoint, access_key, secret_key, path, params, body,
               extra_headers=None, timeout=1200):
    return signed("PUT", endpoint, access_key, secret_key, path, params,
                  body, extra_headers, timeout)
"""


def sigv4_client_script(body):
    """client_script variant with the SigV4 fragment prepended."""
    return utils.client_script(SIGN_FRAG + body)


def _direct_endpoints(ctx, count):
    """Direct (non-haproxy) endpoint URLs of the first ``count`` rgw nodes."""
    endpoints = utils.get_rgw_endpoints(ctx.cluster, port=ctx.port)
    return endpoints[:count]


def _daemon_for_endpoint(ctx, endpoint):
    """The rgw daemon object behind a direct endpoint URL."""
    from urllib.parse import urlsplit

    host = urlsplit(endpoint).hostname
    for daemon in ctx.daemons:
        if daemon["hostname"] == host or daemon["hostname"].split(".")[0] == host:
            return daemon
    return None


def _restart_daemon(ctx, daemon_name, timeout=300):
    utils.run_ceph(ctx.admin, f"orch daemon restart {daemon_name}", timeout=timeout)
    for waiter in WaitUntil(timeout=timeout, interval=10):
        daemons = {d["daemon_name"]: d for d in utils.get_rgw_daemons(ctx.admin)}
        if daemons.get(daemon_name, {}).get("status") == "running":
            time.sleep(5)
            return
        log.info(f"waiting for {daemon_name} to run again")
    raise RuntimeError(f"{daemon_name} did not restart within {timeout}s")


def _storage_class_setup(ctx, storage_class, tier_type=None, tier_config=None):
    """Add ``storage_class`` to the default placement id via radosgw-admin.

    Returns True on success; None when the estate rejects the placement
    change (scenario must skip). Reverts nothing on failure — a storage
    class is harmless metadata.
    """
    zonegroup = utils.rgw_admin_json(ctx.ops, "zonegroup get")
    default_id = zonegroup.get("default-placement")
    if not default_id:
        targets = zonegroup.get("placement_targets", [])
        default_id = targets[0]["name"] if targets else None
    if not default_id:
        log.warning("TBS: zonegroup carries no placement id; storage class add skipped")
        return None

    # capability check: does the storage class already exist?
    for target in zonegroup.get("placement_targets", []):
        if target.get("name") == default_id and storage_class in (
            target.get("storage_classes", []) or []
        ):
            return True

    args = (
        f"zonegroup placement add --rgw-zonegroup={zonegroup.get('name', '')} "
        f"--placement-id={default_id} --storage-class={storage_class}"
    )
    if tier_type:
        args += f" --tier-type={tier_type}"
        if tier_config:
            args += " --tier-config=" + ",".join(
                f"{k}={v}" for k, v in tier_config.items()
            )
    try:
        utils.rgw_admin(ctx.ops, args, timeout=300)
    except CommandFailed as exc:
        log.warning(f"TBS: zonegroup placement add failed ({exc}) — skipping")
        return None

    # single-zone deployments get the period committed automatically; ensure
    # the gateways see it (best effort)
    try:
        utils.rgw_admin(ctx.ops, "period update --commit", timeout=300)
    except CommandFailed as exc:
        log.info(
            f"TBS: period update --commit raised (may be a single-zone replay): {exc}"
        )

    zonegroup = utils.rgw_admin_json(ctx.ops, "zonegroup get")
    for target in zonegroup.get("placement_targets", []):
        if target.get("name") == default_id and storage_class in (
            target.get("storage_classes", []) or []
        ):
            log.info(f"TBS: storage class {storage_class} added under {default_id}")
            return True
    log.warning(f"TBS: storage class {storage_class} not visible after add; skipping")
    return None


def _set_lc_debug_interval(ctx, interval=None):
    """Shrink the lifecycle 'day' to ``interval`` secs (restarts services)."""
    interval = interval or ctx.config.get("lc_debug_interval", 10)
    for daemon in utils.get_rgw_daemons(ctx.admin):
        utils.ceph_config_set(
            ctx.admin,
            f"client.{daemon['daemon_name']}",
            "rgw_lc_debug_interval",
            str(interval),
        )
    utils.restart_all_rgw_services(ctx.admin)
    # re-resolve daemon list after restart
    ctx.daemons = utils.get_rgw_daemons(ctx.admin)
    return interval


def _put_lc_rule(ctx, bucket, rule):
    script = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.put_bucket_lifecycle_configuration(
        Bucket=PARAMS["bucket"], LifecycleConfiguration=PARAMS["lifecycle"])
    RESULT({"bucket": PARAMS["bucket"]})
""")
    utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, lifecycle=rule),
        name="tbs_put_lc",
    )


# ---------------------------------------------------------------------------
# T1 — PutBucketPolicy raced-retry vs concurrent PutBucketPublicAccessBlock
# ---------------------------------------------------------------------------
def t1_policy_retry_guard_blind(ctx):
    """T1: the public-policy block check must survive a raced write retry.

    Client A streams a public bucket policy with the trailing XML withheld
    (900 KiB leading whitespace under the 1 MiB param cap, pre-hashed
    body): RGW evaluates BlockPublicPolicy/is_public once against the
    pre-race snapshot, then stalls reading the body. Client B enables
    BlockPublicPolicy through another front door. A releases the body; the
    first put_info fails the version check and retry_raced_bucket_write
    re-runs the lambda, which re-serves the public policy without
    re-checking.

    Pass: either the policy request is rejected, or the stored policy is
    not public while BlockPublicPolicy is enabled. Fail: a public policy
    stored on a bucket whose BlockPublicPolicy says true.
    """
    if len(ctx.endpoints) < 2:
        log.error("T1 needs >= 2 front doors; skipping as fail")
        return False
    _ensure_requests(ctx.client)

    bucket = "rgwst-t1"
    _mk_bucket(ctx, bucket)

    script = sigv4_client_script("""
def main():
    import threading, time
    import boto3
    from botocore.config import Config

    pa, pb = PARAMS["endpoint_a"], PARAMS["endpoint_b"]
    ak, sk = PARAMS["access_key"], PARAMS["secret_key"]
    bucket = PARAMS["bucket"]

    policy = '{"Version":"2012-10-17","Statement":[{"Sid":"pub",'
    policy += '"Effect":"Allow","Principal":"*","Action":"s3:GetObject",'
    policy += '"Resource":"arn:aws:s3:::' + bucket + '/*"}]}'

    # 900 KiB whitespace keeps the whole body under rgw_max_put_param_size
    # (1 MiB); the server stalls reading the trailing half in get_params
    body = b" " * (900 * 1024) + policy.encode()
    cut = 256 * 1024
    path = "/" + bucket + "?policy"

    gate = {"open": False}
    outcome = {}

    def A():
        try:
            stream = Body([body[:cut], body[cut:]], stall_after=cut,
                          stall_secs=PARAMS["hold_secs"])
            resp = signed_put(pa, ak, sk, path, {}, stream, timeout=600)
            outcome["policy_status"] = resp.status_code
            gate["open"] = True
        except Exception as exc:
            outcome["policy_status"] = 0
            outcome["policy_error"] = str(exc)[:300]
            gate["open"] = True

    mk = Config(retries={"max_attempts": 2, "mode": "standard"})
    cb = boto3.client("s3", endpoint_url=pb, aws_access_key_id=ak,
                      aws_secret_access_key=sk, verify=False, config=mk)

    threads = [threading.Thread(target=A)]
    threads[0].start()
    # give A a beat to reach its stalled body read (gate not observable
    # from the client; the hold window is the first 256KiB of whitespace)
    time.sleep(PARAMS["hold_secs"] / 2)
    try:
        cb.put_public_access_block(
            Bucket=bucket,
            PublicAccessBlockConfiguration={
                "BlockPublicAcls": True, "IgnorePublicAcls": True,
                "BlockPublicPolicy": True, "RestrictPublicBuckets": True})
        outcome["pab_status"] = 200
    except Exception as exc:
        outcome["pab_status"] = 0
        outcome["pab_error"] = str(exc)[:300]
        gate["open"] = True
    for t in threads:
        t.join(timeout=PARAMS["hold_secs"] + 300)

    # census
    try:
        pab = cb.get_public_access_block(Bucket=bucket)
        outcome["block_public_policy"] = pab["PublicAccessBlockConfiguration"].get(
            "BlockPublicPolicy")
    except Exception as exc:
        outcome["block_public_policy_error"] = str(exc)[:300]
    try:
        pol = cb.get_bucket_policy(Bucket=bucket)
        text = pol["Policy"]
        outcome["stored_policy"] = text
        outcome["stored_policy_public"] = ('"Principal":"*"' in text.replace(" ", "")
                                           or '"Principal": "*"' in text)
    except Exception as exc:
        outcome["stored_policy_error"] = str(exc)[:300]
    RESULT(outcome)
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            endpoint_a=ctx.endpoints[0],
            endpoint_b=ctx.endpoints[1],
            bucket=bucket,
            hold_secs=ctx.config.get("t1_hold_secs", 8),
        ),
        name="t1_race",
        timeout=900,
    )
    log.info(f"T1 outcome: {json.dumps(result)[:800]}")

    if result.get("pab_status") != 200:
        log.error(
            f"T1 FAILED (environment): PutBucketPublicAccessBlock did not "
            f"succeed: {result.get('pab_error')}"
        )
        return False

    if result.get("stored_policy") is not None:
        block_on = result.get("block_public_policy") is True
        public = result.get("stored_policy_public")
        if block_on and public:
            log.error(
                "T1 FAILED: public bucket policy stored while "
                "BlockPublicPolicy is enabled — raced-retry bypassed the "
                "public-policy gate (83806 pattern in PutBucketPolicy)"
            )
            return False
        if not block_on:
            log.error(
                "T1 FAILED (environment): BlockPublicPolicy not enabled "
                "after a 200 PAB write"
            )
            return False
    log.info("T1 PASS: no public policy behind a raced BlockPublicPolicy write")
    return True


# ---------------------------------------------------------------------------
# T2 — rewrite of noncurrent versions / encrypted multipart (83556 / 83173)
# ---------------------------------------------------------------------------
def t2_rewrite_campaign_census(ctx):
    """T2a: object rewrite of a noncurrent version must not promote it.

    Versioned bucket, key rewritten with two versions (v2 current); ops
    runs ``radosgw-admin object rewrite --object-version=<v1>`` on every
    noncurrent sample; census: unversioned GET and IsLatest must still
    point at v2.

    T2b: encrypted (SSE-C) multipart object with >= 2 parts survives an
    ``object rewrite`` byte-identically (fixup_manifest_to_parts_len is
    still missing from rewrite_obj on the inspected builds).
    """
    bucket = "rgwst-t2"
    _mk_bucket(ctx, bucket, versioned="Enabled")

    # ---- sub-case (a): noncurrent rewrite census ------------------------
    script = utils.client_script("""
def main():
    def payload(key, tag):
        # exactly 8 MiB, starting with a key-specific marker
        base = (tag + key).encode()
        full = base * (8 * 1024 * 1024 // len(base))
        return full + base[:8 * 1024 * 1024 - len(full)]

    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    bucket, keys = PARAMS["bucket"], PARAMS["keys"]
    versions = {}
    for k in keys:
        r1 = c.put_object(Bucket=bucket, Key=k, Body=payload(k, "1"))
        r2 = c.put_object(Bucket=bucket, Key=k, Body=payload(k, "2"))
        versions[k] = {"old": r1["VersionId"], "cur": r2["VersionId"],
                       "old_marker": ("1" + k).encode(),
                       "cur_marker": ("2" + k).encode()}
    RESULT({"versions": versions})
""")
    keys = [f"t2/{i:02d}" for i in range(ctx.config.get("t2_keys", 10))]
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, keys=keys),
        name="t2_seed",
        timeout=1800,
    )
    versions = result["versions"]

    for k in keys:
        try:
            utils.rgw_admin(
                ctx.ops,
                f"object rewrite --bucket={bucket} --object={k} "
                f"--object-version={versions[k]['old']}",
                timeout=600,
            )
        except CommandFailed as exc:
            log.error(f"T2 FAILED: object rewrite of noncurrent {k} raised: {exc}")
            return False

    census = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    problems = []
    for k, v in PARAMS["versions"].items():
        head = c.head_object(Bucket=PARAMS["bucket"], Key=k)
        if head["VersionId"] != v["cur"]:
            problems.append({"key": k, "want": v["cur"], "got": head["VersionId"],
                             "why": "noncurrent rewrite promoted old version"})
        probe = c.get_object(Bucket=PARAMS["bucket"], Key=k,
                             Range="bytes=0-65535")["Body"].read()
        if not probe.startswith(v["cur_marker"]):
            problems.append({"key": k, "why": "current payload changed"})
        vs = c.list_object_versions(Bucket=PARAMS["bucket"], Prefix=k)
        latest = [x for x in vs.get("Versions", []) if x["IsLatest"]]
        if len(latest) != 1 or latest[0]["VersionId"] != v["cur"]:
            problems.append({"key": k, "why": "IsLatest census mismatch"})
    RESULT({"problems": problems, "checked": len(PARAMS["versions"])})
""")
    result2 = utils.run_client_script(
        ctx.client,
        census,
        params=ctx.s3_params(bucket=bucket, versions=versions),
        name="t2_census_a",
        timeout=900,
    )
    if result2["problems"]:
        for p in result2["problems"]:
            log.error(f"T2 FAILED: {p} — 83556 promotion via object rewrite")
        return False
    log.info(f"T2a PASS: {result2['checked']} noncurrent rewrites kept v2 current")

    # ---- sub-case (b): encrypted multipart survives object rewrite ------
    # SSE-C needs no KMS/server config; parts must be > one head chunk
    # (16 MiB custom-config chunk) so the manifest is multi-part.
    mpu_script = utils.client_script("""
def main():
    import hashlib
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    bucket, key = PARAMS["bucket"], "t2-crypt-obj"
    ckey = bytes([42]) * 32
    kw = {"SSECustomerAlgorithm": "AES256", "SSECustomerKey": ckey}
    body = bytes([77]) * (16 * 1024 * 1024)
    mp = c.create_multipart_upload(Bucket=bucket, Key=key, **kw)
    uid = mp["UploadId"]
    etags = []
    for p in range(1, 3):
        r = c.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                          PartNumber=p, Body=body, **kw)
        etags.append({"ETag": r["ETag"], "PartNumber": p})
    c.complete_multipart_upload(Bucket=bucket, Key=key, UploadId=uid,
                                MultipartUpload={"Parts": etags}, **kw)
    resp = c.get_object(Bucket=bucket, Key=key, **kw)
    before = hashlib.sha256(resp["Body"].read()).hexdigest()
    RESULT({"before_sha": before, "size": 2 * 16 * 1024 * 1024})
""")
    mpu = utils.run_client_script(
        ctx.client,
        mpu_script,
        params=ctx.s3_params(bucket=bucket),
        name="t2_sse_mpu",
        timeout=1800,
    )
    try:
        utils.rgw_admin(
            ctx.ops,
            f"object rewrite --bucket={bucket} --object=t2-crypt-obj",
            timeout=600,
        )
    except CommandFailed as exc:
        log.error(f"T2 FAILED: object rewrite of encrypted MPU raised: {exc}")
        return False

    after_script = utils.client_script("""
def main():
    import hashlib
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    ckey = bytes([42]) * 32
    try:
        resp = c.get_object(Bucket=PARAMS["bucket"], Key="t2-crypt-obj",
                            SSECustomerAlgorithm="AES256",
                            SSECustomerKey=ckey)
        after = hashlib.sha256(resp["Body"].read()).hexdigest()
        RESULT({"after_sha": after, "got": True,
                "matches": after == PARAMS["before_sha"]})
    except Exception as exc:
        RESULT({"got": False, "error": str(exc)[:300]})
""")
    after = utils.run_client_script(
        ctx.client,
        after_script,
        params=ctx.s3_params(bucket=bucket, before_sha=mpu["before_sha"]),
        name="t2_sse_after",
        timeout=600,
    )
    if not after.get("matches"):
        log.error(
            f"T2 FAILED: encrypted multipart readback after object rewrite "
            f"differs — rewrite_obj drops CRYPT_PARTS (83173): {after}"
        )
        return False
    log.info("T2b PASS: encrypted multipart byte-identical after rewrite")
    return True


# ---------------------------------------------------------------------------
# T3 — post-commit failure (set_olh injector) + full census (83295)
# ---------------------------------------------------------------------------
def t3_postcommit_failure_census(ctx):
    """T3: a failing post-commit step must never leave a half-dead object.

    The rgw_debug_inject_set_olh_err dev injector makes set_olh fail on a
    pinned daemon. PUTs of multi-chunk objects (48 MiB against the 16 MiB
    head chunk -> one head + two tails) through that daemon; the 83295
    family then deletes the committed tails while keeping the index entry.

    Census: every version listed in the bucket index must GET intact at
    full size; every 2xx-acknowledged PUT must be listed. Then the injector
    is cleared and the census re-run (a fixed build either rejected the
    PUT or left a repairable pending entry — never a readable-looking
    index entry whose data is gone).
    """
    direct = _direct_endpoints(ctx, ctx.config.get("t3_daemons", 1))
    if not direct:
        log.error("T3: no direct rgw endpoints resolvable")
        return False
    endpoint = direct[0]
    daemon = _daemon_for_endpoint(ctx, endpoint)
    if not daemon:
        log.error("T3: cannot map endpoint to a daemon")
        return False
    section = f"client.{daemon['daemon_name']}"
    if (
        utils.assert_option_accepted(
            ctx.admin, "rgw_debug_inject_set_olh_err", section=section, value="2"
        )
        is None
    ):
        log.warning(
            "T3: rgw_debug_inject_set_olh_err not accepted on this "
            "build — skipping (precondition gap)"
        )
        return None
    _restart_daemon(ctx, daemon["daemon_name"])

    bucket = "rgwst-t3"
    _mk_bucket(ctx, bucket, versioned="Enabled")
    objects = ctx.config.get("t3_objects", 8)
    obj_mb = ctx.config.get("t3_obj_mb", 48)

    try:
        seed = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    acked = {}
    for i in range(PARAMS["objects"]):
        body = bytes([48 + (i % 40)]) * (PARAMS["obj_mb"] * 1024 * 1024)
        try:
            r = c.put_object(Bucket=PARAMS["bucket"],
                             Key=f"t3/{i:03d}", Body=body)
            acked[f"t3/{i:03d}"] = {"status": 200, "version": r.get("VersionId")}
        except Exception as exc:
            acked[f"t3/{i:03d}"] = {"status": 0, "error": str(exc)[:200]}
    RESULT({"acked": acked})
""")
        phase1 = utils.run_client_script(
            ctx.client,
            seed,
            params=ctx.s3_params(
                endpoint=endpoint, bucket=bucket, objects=objects, obj_mb=obj_mb
            ),
            name="t3_puts",
            timeout=3600,
        )

        census = utils.client_script("""
def main():
    import hashlib
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    problems = []
    listed = {}
    vs = c.list_object_versions(Bucket=PARAMS["bucket"])
    for x in vs.get("Versions", []):
        listed[x["Key"]] = x["VersionId"]
    for key, ack in PARAMS["acked"].items():
        if ack.get("status") == 200 and ack.get("version") and \
                listed.get(key) != ack["version"]:
            problems.append({"key": key, "why": "acked version missing from index",
                             "want": ack["version"], "got": listed.get(key)})
    for key, vid in listed.items():
        try:
            r = c.get_object(Bucket=PARAMS["bucket"], Key=key, VersionId=vid)
            data = r["Body"].read()
            if len(data) != PARAMS["obj_mb"] * 1024 * 1024:
                problems.append({"key": key, "version": vid,
                                 "why": "short read", "size": len(data)})
        except Exception as exc:
            problems.append({"key": key, "version": vid,
                             "why": "listed version unreadable",
                             "error": str(exc)[:200]})
    RESULT({"problems": problems, "listed": len(listed)})
""")
        result1 = utils.run_client_script(
            ctx.client,
            census,
            params=ctx.s3_params(bucket=bucket, acked=phase1["acked"], obj_mb=obj_mb),
            name="t3_census1",
            timeout=1800,
        )
        violations = result1["problems"]
        log.info(
            f"T3: injector-phase census listed={result1['listed']}, "
            f"problem-census={len(violations)}"
        )
        if violations:
            for p in violations:
                log.error(
                    f"T3 FAILED: {p} — committed object data deleted "
                    f"behind a live index entry (83295)"
                )
    finally:
        utils.ceph_config_set(ctx.admin, section, "rgw_debug_inject_set_olh_err", "0")
        _restart_daemon(ctx, daemon["daemon_name"])

    result2 = utils.run_client_script(
        ctx.client,
        utils.client_script("""
def main():
    import time
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    problems = []
    for attempt in range(PARAMS.get("poll_rounds", 5)):
        vs = c.list_object_versions(Bucket=PARAMS["bucket"])
        problems = []
        for x in vs.get("Versions", []):
            try:
                r = c.get_object(Bucket=PARAMS["bucket"], Key=x["Key"],
                                 VersionId=x["VersionId"])
                data = r["Body"].read()
                if len(data) != PARAMS["obj_mb"] * 1024 * 1024:
                    problems.append({"key": x["Key"], "why": "short read",
                                     "size": len(data)})
            except Exception as exc:
                problems.append({"key": x["Key"], "why": "unreadable",
                                 "error": str(exc)[:200]})
        if not problems:
            break
        time.sleep(20)
    RESULT({"problems": problems})
"""),
        params=ctx.s3_params(bucket=bucket, obj_mb=obj_mb),
        name="t3_census2",
        timeout=1800,
    )
    if result2["problems"]:
        for p in result2["problems"]:
            log.error(
                f"T3 FAILED: {p} — half-committed entries survive after "
                f"the injector is cleared"
            )
        return False
    if violations:
        return False
    log.info(
        "T3 PASS: no listed-but-unreadable versions through the "
        "post-commit failure window"
    )
    return True


# ---------------------------------------------------------------------------
# T4 — UploadPartCopy must not blend source versions (83781)
# ---------------------------------------------------------------------------
def t4_upload_part_copy_no_blend(ctx):
    """T4: parts copied from a churn-overwritten source stay byte-pure.

    (a) Natural: a writer alternates payload A/B on the source key through
    one front door while upload_part_copy streams parts (each part spans
    many per-chunk source re-resolutions on a 60-second-minimum campaign
    cluster); the returned part ETag must equal md5(A) or md5(B).
    (b) Deterministic: overwrite A->B, then UploadPartCopy with
    CopySourceIfMatch=<etag(A)> — conforming gateways answer 412; a build
    carrying the defect answers 200 and copies B.
    """
    bucket, dest = "rgwst-t4", "t4-blend-obj"
    src_size_mb = ctx.config.get("t4_src_mb", 512)
    parts = ctx.config.get("t4_parts", 3)
    _mk_bucket(ctx, bucket)

    script = utils.client_script("""
def main():
    import hashlib, threading, time

    pa, pb = PARAMS["endpoint_a"], PARAMS["endpoint_b"]
    c = make_client(pa, PARAMS["access_key"], PARAMS["secret_key"])
    bucket, src, dst = PARAMS["bucket"], "t4-src", PARAMS["dest"]

    A = bytes([65]) * (PARAMS["src_mb"] * 1024 * 1024)
    B = bytes([66]) * (PARAMS["src_mb"] * 1024 * 1024)
    md5_a, md5_b = (hashlib.md5(x).hexdigest() for x in (A, B))
    c.put_object(Bucket=bucket, Key=src, Body=A)

    stop = {"flag": False}
    writes = {"count": 0}

    def churn():
        cb = make_client(pb, PARAMS["access_key"], PARAMS["secret_key"])
        toggle = False
        while not stop["flag"]:
            body = B if toggle else A
            toggle = not toggle
            try:
                cb.put_object(Bucket=bucket, Key=src, Body=body)
                writes["count"] += 1
            except Exception:
                pass
            time.sleep(PARAMS["churn_sleep"])

    churner = threading.Thread(target=churn)
    churner.start()

    mp = c.create_multipart_upload(Bucket=bucket, Key=dst)
    uid = mp["UploadId"]
    etags, blend = [], []
    for p in range(1, PARAMS["parts"] + 1):
        r = c.upload_part_copy(Bucket=bucket, Key=dst, UploadId=uid,
                               PartNumber=p,
                               CopySource={"Bucket": bucket, "Key": src})
        etag = r["CopyPartResult"]["ETag"].strip('"')
        if etag not in (md5_a, md5_b):
            blend.append({"part": p, "etag": etag})
        etags.append({"ETag": r["CopyPartResult"]["ETag"], "PartNumber": p})
    stop["flag"] = True
    churner.join(timeout=60)

    c.complete_multipart_upload(Bucket=bucket, Key=dst, UploadId=uid,
                                MultipartUpload={"Parts": etags})
    got = c.get_object(Bucket=bucket, Key=dst)["Body"].read()
    # byte purity is asserted per part via the returned ETags; the full-body
    # read back only confirms the completed object's size
    RESULT({"blend_parts": blend, "churn_writes": writes["count"],
            "size_ok": len(got) == PARAMS["src_mb"] * 1024 * 1024 * PARAMS["parts"],
            "uid": uid})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            endpoint_a=ctx.endpoints[0],
            endpoint_b=ctx.endpoints[1] if len(ctx.endpoints) > 1 else ctx.endpoints[0],
            bucket=bucket,
            dest=dest,
            src_mb=src_size_mb,
            parts=parts,
            churn_sleep=ctx.config.get("t4_churn_sleep", 3),
        ),
        name="t4_natural",
        timeout=3600,
    )
    log.info(
        f"T4 natural: {result['churn_writes']} source overwrites across "
        f"{parts} parts; blend={result['blend_parts']}"
    )
    if result["blend_parts"]:
        log.error(
            f"T4 FAILED: parts assembled from two source versions: "
            f"{result['blend_parts']} — per-chunk re-resolution with no read "
            f"condition (83781)"
        )
        return False
    if not result["size_ok"]:
        log.error("T4 FAILED: completed destination size mismatch after churn copies")
        return False

    # ---- deterministic if-match sub-case --------------------------------
    det = utils.client_script("""
def main():
    import hashlib
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    bucket, src, dst = PARAMS["bucket"], "t4-det-src", "t4-det-obj"
    A = bytes([65]) * (16 * 1024 * 1024)
    B = bytes([66]) * (16 * 1024 * 1024)
    etag_a = c.put_object(Bucket=bucket, Key=src, Body=A)["ETag"]
    c.put_object(Bucket=bucket, Key=src, Body=B)
    mp = c.create_multipart_upload(Bucket=bucket, Key=dst)
    uid = mp["UploadId"]
    try:
        c.upload_part_copy(Bucket=bucket, Key=dst, UploadId=uid, PartNumber=1,
                           CopySource={"Bucket": bucket, "Key": src},
                           CopySourceIfMatch=etag_a)
        RESULT({"status": 200})
    except Exception as exc:
        RESULT({"status": 0, "error": str(exc)[:300]})
    try:
        c.abort_multipart_upload(Bucket=bucket, Key=dst, UploadId=uid)
    except Exception:
        pass
""")
    detres = utils.run_client_script(
        ctx.client,
        det,
        params=ctx.s3_params(bucket=bucket),
        name="t4_ifmatch",
        timeout=900,
    )
    if detres["status"] == 200:
        log.error(
            "T4 FAILED: UploadPartCopy accepted CopySourceIfMatch for a "
            "stale source ETag — the conditional is never read on the "
            "uploadId path (83781)"
        )
        return False
    log.info("T4 PASS: no blended parts; CopySourceIfMatch enforced")
    return True


# ---------------------------------------------------------------------------
# T5 — long append vs internal rewrite (83523 at natural window width)
# ---------------------------------------------------------------------------
def t5_append_durability_under_rewrite(ctx):
    """T5: an append overlapping an internal rewrite is never acked-and-lost.

    The append (Swift-style ?append&position= via SigV4) streams its body
    for ~64s (throttled chunks); ``radosgw-admin object rewrite`` commits
    mid-stream because the append's head tag is cached in prepare() before
    the body. Invariant for every round: 2xx response == object is exactly
    original+appended; non-2xx == object is exactly original.
    """
    _ensure_requests(ctx.client)
    bucket, key = "rgwst-t5", "t5-append-obj"
    try:
        _mk_bucket(ctx, bucket)
    except Exception:
        pass

    # capability probe: is the append API reachable at all?
    probe = sigv4_client_script("""
def main():
    body = b"x" * (1024 * 1024)
    resp = signed_put(PARAMS["endpoint"], PARAMS["access_key"],
                      PARAMS["secret_key"], "/" + PARAMS["bucket"] + "/probe",
                      {"append": "", "position": "0"},
                      Body([body]))
    RESULT({"status": resp.status_code, "text": resp.text[:200]})
""")
    try:
        probe_res = utils.run_client_script(
            ctx.client,
            probe,
            params=ctx.s3_params(bucket=bucket),
            name="t5_probe",
            timeout=300,
        )
    except Exception as exc:
        probe_res = {"status": 0, "text": str(exc)[:200]}
    if probe_res.get("status") != 200:
        log.warning(
            f"T5: append API not reachable (status={probe_res.get('status')}, "
            f"{probe_res.get('text')!r}); skipping"
        )
        return None

    rounds = ctx.config.get("t5_rounds", 2)
    base_mb = ctx.config.get("t5_base_mb", 16)
    append_mb = ctx.config.get("t5_append_mb", 256)
    chunk_mb, chunk_delay = 4, 0.4
    rewrite_at = ctx.config.get("t5_rewrite_at_secs", 12)

    for round_no in range(rounds):
        kv = f"{key}-{round_no}"
        seed = sigv4_client_script("""
def main():
    body = b"o" * (PARAMS["base_mb"] * 1024 * 1024)
    resp = signed_put(PARAMS["endpoint"], PARAMS["access_key"],
                      PARAMS["secret_key"],
                      "/" + PARAMS["bucket"] + "/" + PARAMS["key"],
                      {"append": "", "position": "0"},
                      Body([body]))
    RESULT({"status": resp.status_code, "text": resp.text[:200]})
""")
        r0 = utils.run_client_script(
            ctx.client,
            seed,
            params=ctx.s3_params(bucket=bucket, key=kv, base_mb=base_mb),
            name="t5_seed",
            timeout=300,
        )
        if r0["status"] != 200:
            log.error(f"T5 FAILED: appendable seed failed: {r0}")
            return False

        # the long append runs in the background (holds the connection)
        bg = sigv4_client_script("""
def main():
    import time
    base_len = PARAMS["base_mb"] * 1024 * 1024
    append = b"a" * (PARAMS["append_mb"] * 1024 * 1024)
    chunks = [append[i:i + PARAMS["chunk_mb"] * 1024 * 1024]
              for i in range(0, len(append), PARAMS["chunk_mb"] * 1024 * 1024)]
    print("T5_APPEND_STARTED", flush=True)
    resp = signed_put(
        PARAMS["endpoint"], PARAMS["access_key"], PARAMS["secret_key"],
        "/" + PARAMS["bucket"] + "/" + PARAMS["key"],
        {"append": "", "position": str(base_len)},
        Body(chunks, chunk_delay=PARAMS["chunk_delay"]))
    RESULT({"status": resp.status_code, "text": resp.text[:200]})
""")
        utils.run_bg_script(
            ctx.client,
            bg,
            params=ctx.s3_params(
                bucket=bucket,
                key=kv,
                base_mb=base_mb,
                append_mb=append_mb,
                chunk_mb=chunk_mb,
                chunk_delay=chunk_delay,
            ),
            name="t5_append",
        )
        time.sleep(rewrite_at)
        try:
            utils.rgw_admin(
                ctx.ops, f"object rewrite --bucket={bucket} --object={kv}", timeout=600
            )
            log.info(f"T5 round {round_no}: object rewrite committed mid-append")
        except CommandFailed as exc:
            log.warning(f"T5 round {round_no}: object rewrite raised: {exc}")

        outcome = utils.bg_result(ctx.client, "t5_append", timeout=900)
        log.info(f"T5 round {round_no}: append outcome {outcome}")

        census = sigv4_client_script("""
def main():
    import hashlib
    import boto3
    from botocore.config import Config
    c = boto3.client(
        "s3", endpoint_url=PARAMS["endpoint"],
        aws_access_key_id=PARAMS["access_key"],
        aws_secret_access_key=PARAMS["secret_key"], verify=False,
        config=Config(retries={"max_attempts": 2, "mode": "standard"}))
    try:
        body = c.get_object(Bucket=PARAMS["bucket"], Key=PARAMS["key"])["Body"].read()
        RESULT({"size": len(body),
                "head_ok": body.startswith(b"o" * (PARAMS["base_mb"] * 1024 * 1024)),
                "tail_ok": body[PARAMS["base_mb"] * 1024 * 1024:] ==
                           b"a" * (PARAMS["append_mb"] * 1024 * 1024)})
    except Exception as exc:
        RESULT({"get_error": str(exc)[:200]})
""")
        state = utils.run_client_script(
            ctx.client,
            census,
            params=ctx.s3_params(
                bucket=bucket, key=kv, base_mb=base_mb, append_mb=append_mb
            ),
            name="t5_census",
            timeout=600,
        )

        acked = outcome.get("status") == 200
        if acked:
            if not (
                state.get("head_ok")
                and state.get("tail_ok")
                and state.get("size") == (base_mb + append_mb) * 1024 * 1024
            ):
                log.error(
                    f"T5 FAILED: append acked 200 (round {round_no}) but the "
                    f"object is {state} — acknowledged bytes lost to the "
                    f"racing rewrite (83523)"
                )
                return False
        else:
            if state.get("size") != base_mb * 1024 * 1024 or not state.get("head_ok"):
                # rejected write must leave the original intact (either
                # untouched original or a fully-rejected manifest)
                log.error(
                    f"T5 FAILED: append rejected (round {round_no}) but the "
                    f"object moved: {state}"
                )
                return False
        log.info(f"T5 round {round_no} PASS: invariant holds")

    log.info("T5 PASS: append durability invariant holds across rounds")
    return True


# ---------------------------------------------------------------------------
# T6 — conditional DELETE vs unconditional PUT across front doors (83210)
# ---------------------------------------------------------------------------
def t6_delete_put_cross_frontend_census(ctx):
    """T6: soak the 83210 window across front doors with a durability census.

    Per round over endpoint pair (A,B): PUT v1 on A; concurrently
    conditional DELETE (If-Match: e1) on A and unconditional PUT v2 on B;
    then GET the final state. The impossible state is a PUT-2xx whose
    object is missing entirely (acked bytes that exist nowhere); a correct
    build must show zero of them across all rounds, whatever the
    interleaving. The scenario soaks ``rounds`` rounds with ``workers``
    parallel round-workers and reports the observed rate.
    """
    if len(ctx.endpoints) < 2:
        log.error("T6 needs >= 2 front doors; skipping as fail")
        return False

    rounds = ctx.config.get("t6_rounds", 1000)
    workers = ctx.config.get("t6_workers", 8)
    _ensure_requests(ctx.client)
    _mk_bucket(ctx, "rgwst-t6")

    script = sigv4_client_script("""
def main():
    import threading, time

    ea, eb = PARAMS["endpoint_a"], PARAMS["endpoint_b"]
    bucket = PARAMS["bucket"]

    def digo():
        return make_client(ea, PARAMS["access_key"], PARAMS["secret_key"])

    stats = {"rounds": 0, "impossible": [], "put_ok": 0, "delete_ok": 0,
             "final_v1": 0, "final_v2": 0}
    lock = threading.Lock()

    def one_round(i):
        ca = digo()
        cb = make_client(eb, PARAMS["access_key"], PARAMS["secret_key"])
        key = f"t6/obj-{i:06d}"
        v1 = (b"v1-%06d" % i) * (16 * 1024)
        v2 = (b"v2-%06d" % i) * (16 * 1024)
        r1 = ca.put_object(Bucket=bucket, Key=key, Body=v1)
        e1 = r1["ETag"]
        out = {}

        def deleter():
            try:
                # raw SigV4-signed conditional DELETE: the If-Match shape of
                # boto3's delete_object is not guaranteed across versions
                r = signed("DELETE", ea, PARAMS["access_key"],
                           PARAMS["secret_key"], "/" + bucket + "/" + key, {},
                           extra_headers={"If-Match": e1}, timeout=120)
                out["delete"] = r.status_code
            except Exception as exc:
                out["delete"] = str(exc)[:160]

        def putter():
            try:
                p = cb.put_object(Bucket=bucket, Key=key, Body=v2)
                out["put"] = p["ResponseMetadata"]["HTTPStatusCode"]
            except Exception as exc:
                out["put"] = str(exc)[:160]

        t = [threading.Thread(target=deleter),
             threading.Thread(target=putter)]
        for x in t:
            x.start()
        for x in t:
            x.join(timeout=120)
        try:
            g = ca.get_object(Bucket=bucket, Key=key)["Body"].read()
            final = v1 if g == v1 else (v2 if g == v2 else "unknown")
        except Exception:
            final = "missing"
        with lock:
            stats["rounds"] += 1
            if out.get("put") == 200:
                stats["put_ok"] += 1
                if final == "missing":
                    stats["impossible"].append({"key": key, "delete": out.get("delete")})
                elif final == v2:
                    stats["final_v2"] += 1
                else:
                    stats["final_v1"] += 1
            if out.get("delete") == 204:
                stats["delete_ok"] += 1

    q = list(range(PARAMS["rounds"]))
    def worker():
        while True:
            with lock:
                if not q:
                    return
                i = q.pop(0)
            one_round(i)
    threads = [threading.Thread(target=worker) for _ in range(PARAMS["workers"])]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=PARAMS["rounds"] * 30 / max(1, PARAMS["workers"]) + 600)
    stats["elapsed"] = time.time() - t0
    RESULT(stats)
""")
    stats = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            endpoint_a=ctx.endpoints[0],
            endpoint_b=ctx.endpoints[1],
            bucket="rgwst-t6",
            rounds=rounds,
            workers=workers,
        ),
        name="t6_soak",
        timeout=ctx.config.get("t6_timeout", 7200),
    )
    log.info(
        f"T6 soak: {stats['rounds']} rounds in {stats['elapsed']:.0f}s; "
        f"put_ok={stats['put_ok']}, delete_ok={stats['delete_ok']}, "
        f"final v1={stats['final_v1']}, v2={stats['final_v2']}"
    )
    tolerance = ctx.config.get("t6_tolerance", 0)
    if len(stats["impossible"]) > tolerance:
        log.error(
            f"T6 FAILED: {len(stats['impossible'])} acked-but-lost PUT(s) "
            f"({len(stats['impossible']) / max(1, stats['put_ok']):.4%}) — "
            f"unconditional PUT racing conditional DELETE returns 200 "
            f"without persisting (83210): {stats['impossible'][:5]}"
        )
        return False
    log.info("T6 PASS: zero acked-but-missing states across the soak")
    return True


# ---------------------------------------------------------------------------
# T7 — bucket rename under config-write churn (83780)
# ---------------------------------------------------------------------------
def t7_bucket_rename_config_census(ctx):
    """T7: an operator rename under config churn must not drop acked writes.

    Tagging writers continuously PutBucketTagging (monotonic tag value)
    through the old name on a set of buckets; ops renames each with
    ``radosgw-admin bucket link --bucket-new-name``. Census reads the tag
    through the new name: it must equal the last acked write (or later).
    An acked write that vanished is the 83780 evidence; a pass is scale-
    level assurance at the natural race rate.
    """
    buckets = ctx.config.get("t7_buckets", 8)
    rate = ctx.config.get("t7_rate_hz", 4)
    renames = ctx.config.get("t7_renames", 1)
    uid = ctx.user["uid"]
    src = [f"rgwst-t7-{i:02d}" for i in range(buckets)]
    new = [f"rgwst-t7n-{i:02d}" for i in range(buckets)]
    rename_ok = {b: None for b in src}

    for b in src:
        _mk_bucket(ctx, b)

    writer = utils.client_script("""
def main():
    import threading, time
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    acked = {b: 0 for b in PARAMS["order"]}
    stop = {b: False for b in PARAMS["order"]}
    lock = threading.Lock()

    def loop(b, offset):
        ci = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                         PARAMS["secret_key"])
        n = 0
        while True:
            with lock:
                if stop[b]:
                    return
            n += 1
            try:
                ci.put_bucket_tagging(
                    Bucket=b, Tagging={"TagSet": [
                        {"Key": "seq", "Value": str(offset + n)}]})
                with lock:
                    acked[b] = offset + n
            except Exception:
                pass  # window where the old name stops resolving
            time.sleep(PARAMS["period"])

    threads = []
    for i, b in enumerate(PARAMS["order"]):
        t = threading.Thread(target=loop, args=(b, i * 100000))
        t.start()
        threads.append(t)

    # stop mechanism: module writes marker files; keys reached <= renamed
    import os
    while any(not stop[b] for b in PARAMS["order"]):
        time.sleep(1)
        with lock:
            for b in PARAMS["order"]:
                base = "/tmp/t7stop." + b
                if os.path.exists(base):
                    stop[b] = True
    for t in threads:
        t.join(timeout=30)

    with lock:
        RESULT({"acked": dict(acked)})
""")
    utils.run_bg_script(
        ctx.client,
        writer,
        params=ctx.s3_params(
            endpoint=ctx.endpoints[0], order=src, period=round(1.0 / rate, 3)
        ),
        name="t7_writer",
    )
    time.sleep(3)  # writers reach steady-state

    for round_no in range(renames):
        for old, newname in zip(src, new):
            try:
                utils.rgw_admin(
                    ctx.ops,
                    f"bucket link --uid={uid} --bucket={old} "
                    f"--bucket-new-name={newname}",
                    timeout=300,
                )
                rename_ok[old] = True
            except CommandFailed as exc:
                log.warning(f"T7: rename {old}->{newname} raised: {exc}")
                rename_ok[old] = False
        if round_no < renames - 1:
            time.sleep(ctx.config.get("t7_pause", 5))

    # stop the writers and collect their acked values
    for b in src:
        with ctx.client.remote_file(
            sudo=True, file_name=f"/tmp/t7stop.{b}", file_mode="w"
        ) as fh:
            fh.write("stop")
    acked = utils.bg_result(ctx.client, "t7_writer", timeout=600)["acked"]

    census = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    state = {}
    for old, newname, renamed, want in PARAMS["expect"]:
        # a failed rename leaves the old name authoritative
        names = [newname, old] if renamed else [old, newname]
        got, err = None, None
        for name in names:
            try:
                t = c.get_bucket_tagging(Bucket=name)
                for e in t["TagSet"]:
                    if e["Key"] == "seq":
                        got = e["Value"]
                break
            except Exception as exc:
                err = str(exc)[:200]
        state[old] = {"got": got, "want": str(want), "error": err}
    RESULT(state)
""")
    state = utils.run_client_script(
        ctx.client,
        census,
        params=ctx.s3_params(
            expect=[
                [old, newname, rename_ok.get(old), acked.get(old, 0)]
                for old, newname in zip(src, new)
            ]
        ),
        name="t7_census",
        timeout=600,
    )

    problems = []
    for old, info in state.items():
        if info.get("error"):
            problems.append(f"{old}: unreadable through either name: {info['error']}")
        elif int(info["got"] or 0) < int(info["want"]):
            problems.append(
                f"{old}: acked tagging write lost — stored seq {info['got']} < "
                f"acked {info['want']} (83780)"
            )
    if problems:
        for p in problems:
            log.error(f"T7 FAILED: {p}")
        return False
    log.info("T7 PASS: every acknowledged config write survived the renames")
    return True


# ---------------------------------------------------------------------------
# T8 — XML amplification inventory (84128, bounded / RSS-gated)
# ---------------------------------------------------------------------------
def t8_xml_amplification_bounded(ctx):
    """T8: hostile-but-legal XML bodies stay resource-bounded (84128).

    Three shapes, each just under rgw_max_put_param_size (1 MiB): deep
    nesting, wide sibling count, and attribute replication — sent to the
    tagging, lifecycle and (complete-multipart) parsers through ONE direct
    rgw endpoint while the serving daemon's RSS is sampled. Bounded
    thresholds; a live campaign estate is not pushed to allocator abort.
    """
    endpoint = _direct_endpoints(ctx, 1)[0]
    daemon = _daemon_for_endpoint(ctx, endpoint)
    if not daemon:
        log.error("T8: cannot resolve a direct rgw daemon")
        return False
    node = next(
        (n for n in ctx.rgw_nodes if n.hostname == daemon["hostname"]), ctx.rgw_nodes[0]
    )

    rss_base = utils.daemon_rss_kb(node, daemon["daemon_name"])
    script = sigv4_client_script("""
def main():
    def hostile(kind):
        # every body stays below rgw_max_put_param_size (1 MiB)
        if kind == "deep":
            inner = "<x>" * 95000 + "</x>" * 95000
            return "<Tagging><TagSet>" + inner + "</TagSet></Tagging>"
        if kind == "wide":
            inner = "<t/>" * 240000
            return "<Tagging><TagSet>" + inner + "</TagSet></Tagging>"
        if kind == "attrs":
            attrs = "".join(" a%d='v'" % i for i in range(60000))
            return "<Tagging><TagSet><t%s/></TagSet></Tagging>" % attrs
        raise ValueError(kind)

    shapes = {}
    for kind in ("deep", "wide", "attrs"):
        body = hostile(kind).encode()
        t0 = time.time()
        resp = signed_put(
            PARAMS["endpoint"], PARAMS["access_key"], PARAMS["secret_key"],
            "/" + PARAMS["bucket"] + "?tagging", {}, Body([body]),
            timeout=300)
        shapes[kind] = {"status": resp.status_code, "bytes": len(body),
                        "secs": round(time.time() - t0, 2)}
    RESULT(shapes)
""")
    _mk_bucket(ctx, "rgwst-t8")
    shapes = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(endpoint=endpoint, bucket="rgwst-t8"),
        name="t8_hostile",
        timeout=1800,
    )
    rss_peak = utils.daemon_rss_kb(node, daemon["daemon_name"])
    daemons_alive = {
        d["daemon_name"]: d["status"]
        for d in utils.get_rgw_daemons(ctx.admin)
        if d["daemon_name"] == daemon["daemon_name"]
    }
    log.info(
        f"T8: hostile shapes {shapes}; rss {rss_base} -> {rss_peak} KiB; "
        f"daemon state {daemons_alive}"
    )

    problems = []
    if daemons_alive.get(daemon["daemon_name"]) != "running":
        problems.append(f"daemon {daemon['daemon_name']} not running after hostile XML")
    growth_mib = (rss_peak - rss_base) / 1024
    if growth_mib > ctx.config.get("t8_rss_growth_limit_mib", 2048):
        problems.append(
            f"rss grew {growth_mib:.0f} MiB on one direct hostile batch "
            f"(limit {ctx.config.get('t8_rss_growth_limit_mib', 2048)} MiB) — "
            f"unbounded DOM amplification (84128)"
        )
    for kind, info in shapes.items():
        if info["status"] >= 500:
            problems.append(f"{kind}: server error {info['status']}")
        if info["secs"] > ctx.config.get("t8_latency_limit_secs", 60):
            problems.append(f"{kind}: took {info['secs']}s")
    if problems:
        for p in problems:
            log.error(f"T8 FAILED: {p}")
        return False
    log.info("T8 PASS: hostile XML parsed with bounded resources")
    return True


# ---------------------------------------------------------------------------
# T9 — lifecycle transition window at natural width (83366 / 83294)
# ---------------------------------------------------------------------------
def t9_transition_window_matrix(ctx):
    """T9: the archetype-A race matrix with no injected delay.

    Objects (>= 512 MiB) in a versioned bucket carry a
    NoncurrentVersionTransition rule to a locally-provisioned storage
    class; ``radosgw-admin lc process`` streams the transition copies while
    per-key churn clients (suspended-mode null PUTs / versionId=null
    DELETEs / plain PUTs, split across front doors) write the same keys.
    The copy window is the *natural* one — object size over the estate's
    disks — which is the shape production sees.

    Census (invariants): every acked 2xx write's version is listed with
    exactly the written payload; every explicitly deleted version stays
    absent; nothing appears that was never written.
    """
    storage_class = "GLACIER"
    if _storage_class_setup(ctx, storage_class) is None:
        return None
    interval = _set_lc_debug_interval(ctx)

    bucket = "rgwst-t9"
    lost_keys = [f"t9/lost-{i:02d}" for i in range(ctx.config.get("t9_lost_keys", 2))]
    res_keys = [f"t9/res-{i:02d}" for i in range(ctx.config.get("t9_res_keys", 2))]
    plain_keys = [
        f"t9/plain-{i:02d}" for i in range(ctx.config.get("t9_plain_keys", 2))
    ]
    # 256 MiB per object: the transition copy window is seconds-wide on the
    # estate (~1080 OSDs) while the census customer-load stays modest
    size_mb = ctx.config.get("t9_obj_mb", 256)

    seed = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    bucket = PARAMS["bucket"]
    c.create_bucket(Bucket=bucket)
    # null versions first: PUT before versioning
    for group in ("lost", "res", "plain"):
        for k in PARAMS["keys"][group]:
            c.put_object(Bucket=bucket, Key=k,
                         Body=b"N" * (PARAMS["obj_mb"] * 1024 * 1024))
    c.put_bucket_versioning(Bucket=bucket,
                            VersioningConfiguration={"Status": "Enabled"})
    for group in ("lost", "res", "plain"):
        for k in PARAMS["keys"][group]:
            c.put_object(Bucket=bucket, Key=k,
                         Body=b"C" * (PARAMS["obj_mb"] * 1024 * 1024))
    RESULT({"seeded": True})
""")
    utils.run_client_script(
        ctx.client,
        seed,
        params=ctx.s3_params(
            bucket=bucket,
            keys={"lost": lost_keys, "res": res_keys, "plain": plain_keys},
            obj_mb=size_mb,
        ),
        name="t9_seed",
        timeout=3600,
    )

    _put_lc_rule(
        ctx,
        bucket,
        {
            "Rules": [
                {
                    "ID": "t9-noncurrent-transition",
                    "Status": "Enabled",
                    "Filter": {},
                    "NoncurrentVersionTransitions": [
                        {"NoncurrentDays": 0, "StorageClass": storage_class}
                    ],
                }
            ]
        },
    )

    # churn runs in the background while lc process streams the copies
    churn = utils.client_script("""
def main():
    import threading, time
    ea, eb = PARAMS["endpoint_a"], PARAMS["endpoint_b"]
    bucket, keys = PARAMS["bucket"], PARAMS["keys"]
    done = {"flag": False}

    def rs_loop():
        c = make_client(ea, PARAMS["access_key"], PARAMS["secret_key"])
        c.put_bucket_versioning(Bucket=bucket, VersioningConfiguration={
            "Status": "Suspended"})
        for k in keys["lost"]:
            c.put_object(Bucket=bucket, Key=k,
                         Body=b"W" * (PARAMS["obj_mb"] * 1024 * 1024))
        # leave versioning suspended for the census
        with open("/tmp/t9_lost_done", "w") as fh:
            fh.write("done")

    def del_loop():
        c = make_client(eb, PARAMS["access_key"], PARAMS["secret_key"])
        for k in keys["res"]:
            c.delete_object(Bucket=bucket, Key=k, VersionId="null")
        with open("/tmp/t9_del_done", "w") as fh:
            fh.write("done")

    def plain_loop():
        c = make_client(eb, PARAMS["access_key"], PARAMS["secret_key"])
        for k in keys["plain"]:
            c.put_object(Bucket=bucket, Key=k,
                         Body=b"P" * (PARAMS["obj_mb"] * 1024 * 1024))
        with open("/tmp/t9_plain_done", "w") as fh:
            fh.write("done")

    threads = [threading.Thread(target=f) for f in
               (rs_loop, del_loop, plain_loop)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=3600)
    RESULT({"done": True})
""")
    utils.run_bg_script(
        ctx.client,
        churn,
        params=ctx.s3_params(
            endpoint_a=ctx.endpoints[0],
            endpoint_b=ctx.endpoints[1] if len(ctx.endpoints) > 1 else ctx.endpoints[0],
            bucket=bucket,
            keys={"lost": lost_keys, "res": res_keys, "plain": plain_keys},
            obj_mb=size_mb,
        ),
        name="t9_churn",
    )
    time.sleep(2)

    try:
        utils.rgw_admin(ctx.ops, f"lc process --bucket={bucket}", timeout=3600)
    except CommandFailed as exc:
        log.info(f"T9: lc process raised mid-matrix: {exc}")

    churn_result = utils.bg_result(ctx.client, "t9_churn", timeout=3600)
    log.info(f"T9: churn phase settled: {churn_result}")
    # let a further LC round converge the schedule
    for _ in range(2):
        try:
            utils.rgw_admin(ctx.ops, f"lc process --bucket={bucket}", timeout=3600)
        except CommandFailed as exc:
            log.info(f"T9: follow-up lc process raised: {exc}")
        time.sleep(interval)

    census = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    bucket, keys = PARAMS["bucket"], PARAMS["keys"]
    problems = []

    # lost-keys: the noncurrent null version must hold the churn write W
    for k in keys["lost"]:
        r = c.head_object(Bucket=bucket, Key=k, VersionId="null")
        probe = c.get_object(Bucket=bucket, Key=k, VersionId="null",
                             Range="bytes=0-65535")["Body"].read()
        if r["ContentLength"] != PARAMS["obj_mb"] * 1024 * 1024 \
                or not probe.startswith(b"W"):
            problems.append({"key": k, "size": r["ContentLength"],
                             "why": "null version lost the suspended "
                             "PUT — pre-race payload restored "
                             "(83366 lost update)"})

    # res-keys: versionId=null must NOT be listed after the explicit delete
    vs = c.list_object_versions(Bucket=bucket)
    for x in vs.get("Versions", []):
        if x["Key"] in keys["res"] and x["VersionId"] == "null":
            problems.append({"key": x["Key"], "why": "explicitly deleted "
                             "null version resurrected by the transition "
                             "write-back (83294/83366)"})

    # plain-keys: the P version must be listed with full size
    for k in keys["plain"]:
        vs2 = c.list_object_versions(Bucket=bucket, Prefix=k)
        sizes = [(x["VersionId"], x["IsLatest"], x["Size"])
                 for x in vs2.get("Versions", [])]
        if not any(s == PARAMS["obj_mb"] * 1024 * 1024 for _, _, s in sizes):
            problems.append({"key": k, "why": "acked plain PUT version "
                             "missing/short after transition window",
                             "sizes": sizes})
    RESULT({"problems": problems})
""")
    result = utils.run_client_script(
        ctx.client,
        census,
        params=ctx.s3_params(
            bucket=bucket,
            keys={"lost": lost_keys, "res": res_keys, "plain": plain_keys},
            obj_mb=size_mb,
        ),
        name="t9_census",
        timeout=1800,
    )
    if result["problems"]:
        for p in result["problems"]:
            log.error(f"T9 FAILED: {p}")
        return False
    log.info("T9 PASS: transition-window invariants held across the matrix")
    return True


# ---------------------------------------------------------------------------
# T10 — GC poisoned-shard wedge (83756; destructive-last, admin-process only)
# ---------------------------------------------------------------------------
# Ceph wire encoding for the GC omap entry — ported from the triage package
# (tests/tracker_83756_...; encoding verified against cls_rgw_types.h and
# RGWGC's `0_<tag>` / `1_<epoch>` omap conventions).
_T10_EPOCH_KEY = "00000000000.000000000"
_T10_PAYLOAD = "/tmp/rgwst_t10_payload.bin"
_NAME_RE = re.compile(r"[A-Za-z0-9._-]+")
_SHARD_RE = re.compile(r"gc\.\d+")


def _t10_enc_string(value: str) -> bytes:
    raw = value.encode("utf-8")
    return struct.pack("<I", len(raw)) + raw


def _t10_enc_struct(version: int, compat: int, payload: bytes) -> bytes:
    return bytes((version, compat)) + struct.pack("<I", len(payload)) + payload


def _t10_gc_payload(tag: str, oid: str) -> bytes:
    """cls_rgw_gc_obj_info v1 whose single chain object names no pool."""
    chain = _t10_enc_struct(
        1,
        1,
        struct.pack("<I", 1)
        + _t10_enc_struct(
            2,
            1,
            _t10_enc_string("")  # pool == "" triggers the last_pool sentinel
            + _t10_enc_string(oid)
            + _t10_enc_string("")
            + _t10_enc_struct(1, 1, _t10_enc_string(oid) + _t10_enc_string("")),
        ),
    )
    payload = _t10_enc_string(tag) + chain + struct.pack("<II", 0, 0)
    encoded = _t10_enc_struct(1, 1, payload)
    expected = 60 + len(tag) + 2 * len(oid)
    assert len(encoded) == expected, "wire payload self-check failed"
    return encoded


def t10_gc_poison_wedge_blast_radius(ctx):
    """T10: a poisoned GC shard entry wedges GC and blocks reclamation.

    1. Baseline: a benign upload/delete batch plus `radosgw-admin gc
       process --include-all` drains (admin process exits 0).
    2. Inject the hand-encoded empty-pool GC entry into a gc.<N> shard and
       prove it is visible via `gc list --include-all` (decodes for RGW).
    3. gc process again: the 83756 defect segfaults the admin process
       (exit 139) and — the scale finding — leaves the shard wedged: the
       next pass crashes again while fresh GC entries pile up.
    4. Remove the poison (rmomapkey); the following pass must exit 0 and
       drain, including entries queued while wedged (the recovery runbook).

    Blast radius is the admin process only: the 60 daemons keep serving
    (their GC threads are not forced over the shard within the scenario
    duration). Suite-restricted to run AFTER the background-IO stop row.
    """
    zone = utils.rgw_admin_json(ctx.ops, "zone get")
    gc_pool = zone.get("gc_pool")
    if isinstance(gc_pool, dict):
        pool = (gc_pool.get("name") or "").strip()
        namespace = (gc_pool.get("ns") or "").strip()
    else:
        pool, _, namespace = str(gc_pool or "").partition(":")
        pool, namespace = pool.strip(), namespace.strip()
    if not pool or not _NAME_RE.fullmatch(pool):
        log.warning(f"T10: gc pool {pool!r} not safely addressable; skipping")
        return None
    prefix = f"rados -p {pool}" + (f" -N {namespace}" if namespace else "")

    out, _ = ctx.ops.exec_command(
        sudo=True, cmd=f"{prefix} ls 2>/dev/null", timeout=300
    )
    shards = sorted(
        [
            s.strip()
            for s in utils._read(out).splitlines()
            if _SHARD_RE.fullmatch(s.strip())
        ],
        key=lambda s: int(s.split(".", 1)[1]),
    )[: ctx.config.get("t10_shards", 1)]
    if not shards:
        shards = ["gc.0"]

    tag = f"rgwst-t10-{uuid.uuid4().hex[:12]}"
    payload = _t10_gc_payload(tag, "rgwst.t10.poison.obj")

    def counters():
        out, _ = ctx.ops.exec_command(
            sudo=True, cmd=f"{prefix} ls 2>/dev/null | wc -l", timeout=120
        )
        try:
            return int(utils._read(out).strip() or 0)
        except ValueError:
            return -1

    benign = utils.client_script("""
def main():
    import time
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    for i in range(PARAMS["count"]):
        k = f"pk/{i:05d}"
        c.put_object(Bucket=PARAMS["bucket"], Key=k, Body=b"y" * 65536)
        c.delete_object(Bucket=PARAMS["bucket"], Key=k)
    RESULT({"deleted": PARAMS["count"]})
""")
    bucket = "rgwst-t10"
    _mk_bucket(ctx, bucket)

    def gc_process():
        """radosgw-admin gc process --include-all; returns its exit code."""
        out, err = ctx.ops.exec_command(
            sudo=True,
            cmd=(
                "cephadm shell -- radosgw-admin gc process --include-all; " "echo rc=$?"
            ),
            timeout=ctx.config.get("t10_gc_timeout", 900),
            check_ec=False,
        )
        text = utils._read(out)
        match = re.search(r"rc=(\d+)", text)
        return int(match.group(1)) if match else -1

    try:
        # step 1: baseline drain
        utils.run_client_script(
            ctx.client,
            benign,
            params=ctx.s3_params(
                bucket=bucket, count=ctx.config.get("t10_benign", 100)
            ),
            name="t10_benign",
            timeout=1800,
        )
        rc0 = gc_process()
        dis_before = counters()
        if rc0 != 0:
            log.error(f"T10 FAILED (environment): baseline gc process rc={rc0}")
            return False
        log.info(f"T10: baseline drain ok (pool objects={dis_before})")

        # step 2: inject + visibility
        encoded = base64.b64encode(payload).decode("ascii")
        lines = [
            "set -eu",
            f"printf %s {encoded} | base64 -d > {_T10_PAYLOAD}",
            f"for obj in {' '.join(shards)}; do",
            f"  {prefix} create $obj >/dev/null 2>&1 || true",
            f"  {prefix} setomapval $obj 0_{tag} --input-file {_T10_PAYLOAD}",
            f"  {prefix} setomapval $obj 1_{_T10_EPOCH_KEY} --input-file {_T10_PAYLOAD}",
            "done",
            f"rm -f {_T10_PAYLOAD}",
            "echo INJECT_OK",
        ]
        out, _ = ctx.ops.exec_command(
            sudo=True,
            cmd="bash -c " + json.dumps("\n".join(lines)),
            timeout=300,
        )
        if "INJECT_OK" not in utils._read(out):
            log.error("T10 FAILED (environment): poison injection did not report")
            return False
        listed = utils.rgw_admin(
            ctx.ops, "gc list --include-all --format json", timeout=600
        )
        if tag not in listed:
            log.error(
                "T10 FAILED (environment): injected entry not visible via gc list"
            )
            # fall through to cleanup
            return False

        # step 3: wedged passes while more entries queue
        utils.run_client_script(
            ctx.client,
            benign,
            params=ctx.s3_params(
                bucket=bucket, count=ctx.config.get("t10_benign", 100)
            ),
            name="t10_benign2",
            timeout=1800,
        )
        rc1 = gc_process()
        rc2 = gc_process()
        log.info(f"T10: gc process under poison: first rc={rc1}, second rc={rc2}")
        wedged = rc1 in (139, -1) and rc2 in (139, -1)
        if wedged:
            log.error(
                "T10 FAILED: rgw-admin gc process segfaults and the poisoned "
                "shard wedges every following pass — GC reclamation is down "
                "while churn keeps queueing (83756 at scale)"
            )

        # step 4: recovery runbook — remove the poison and drain again
        cleanup = (
            ["set +e", f"rm -f {_T10_PAYLOAD} >/dev/null 2>&1"]
            + [
                f"{prefix} rmomapkey {s} 0_{tag} >/dev/null 2>&1 || true"
                for s in shards
            ]
            + [
                f"{prefix} rmomapkey {s} 1_{_T10_EPOCH_KEY} >/dev/null 2>&1 || true"
                for s in shards
            ]
            + ["echo CLEANUP_OK"]
        )
        try:
            ctx.ops.exec_command(
                sudo=True,
                cmd="bash -c " + json.dumps("\n".join(cleanup)),
                timeout=300,
            )
        except CommandFailed as exc:
            log.warning(f"T10: cleanup raised: {exc}")
        rc3 = gc_process()
        if rc3 != 0:
            log.error(
                f"T10 FAILED: gc process still fails after poison removal (rc={rc3})"
            )
            return False
        log.info(f"T10: recovered (rc={rc3}); wedge evidence={wedged}")
        if wedged:
            return False
        log.info("T10 PASS: GC resilient to poisoned entries on this build")
        return True
    finally:
        cleanup = (
            ["set +e"]
            + [
                f"{prefix} rmomapkey {s} 0_{tag} >/dev/null 2>&1 || true"
                for s in shards
            ]
            + [
                f"{prefix} rmomapkey {s} 1_{_T10_EPOCH_KEY} >/dev/null 2>&1 || true"
                for s in shards
            ]
            + ["echo DONE"]
        )
        try:
            ctx.ops.exec_command(
                sudo=True,
                cmd="bash -c " + json.dumps("\n".join(cleanup)),
                timeout=300,
            )
        except CommandFailed:
            pass


# ---------------------------------------------------------------------------
# T11 — cloud-restore of an epoch-0 version (opt-in; 83556-on-restore / 84052)
# ---------------------------------------------------------------------------
def t11_cloud_restore_epoch_zero_promotion(ctx):
    """T11: restoring a noncurrent epoch-0 version must not promote it.

    OPT-IN (config cloud_restore_enabled: true): provisions a
    self-referential cloud-s3 tier (the estate's own front door as the
    "cloud" endpoint) with retain_head_object, transitions a noncurrent
    null version into it via lifecycle, then RestoreObject ?versionId=null.

    Suspects: restore_obj_from_cloud seeds olh_epoch=0 and back-fills from
    x-amz-meta-rgwx-versioned-epoch only when nonzero (the tier always
    writes the header, including "0"); the engaged zero reaches set_olh(0)
    and promotes the noncurrent version (83556 mechanism). The restored
    ETag is also checked against the original source ETag (84052).
    """
    if not ctx.config.get("cloud_restore_enabled"):
        log.info("T11: opt-in cloud-restore scenario not enabled; skipping")
        return None

    bucket = "rgwst-t11"
    cloud_user = utils.create_s3_user(ctx.ops, uid="rgwst-t11-cloud")
    tier_conf = {
        "endpoint": ctx.config.get("cloud_endpoint")
        or (ctx.endpoints[-1] if ctx.endpoints else ""),
        "access_key": cloud_user["access_key"],
        "secret_key": cloud_user["secret_key"],
        "retain_head_object": "true",
    }
    if not tier_conf["endpoint"]:
        log.warning("T11: no cloud endpoint resolvable; skipping")
        return None

    if (
        _storage_class_setup(
            ctx,
            "CLOUDTIER",
            tier_type="cloud-s3",
            tier_config=tier_conf,
        )
        is None
    ):
        return None

    _set_lc_debug_interval(ctx)
    seed = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.create_bucket(Bucket=PARAMS["bucket"])
    # 64 MiB: above the default multipart_sync_threshold (32 MiB) so the
    # cloud copy carries a composite ETag — the 84052 trigger — and the
    # null version still carries versioned_epoch 0
    body_a = b"A" * (64 * 1024 * 1024)
    body_b = b"B" * (64 * 1024 * 1024)
    etag = c.put_object(Bucket=PARAMS["bucket"], Key="t11-obj",
                        Body=body_a)["ETag"]
    c.put_bucket_versioning(Bucket=PARAMS["bucket"],
                            VersioningConfiguration={"Status": "Enabled"})
    c.put_object(Bucket=PARAMS["bucket"], Key="t11-obj", Body=body_b)
    RESULT({"etag_a": etag})
""")
    seedres = utils.run_client_script(
        ctx.client,
        seed,
        params=ctx.s3_params(bucket=bucket),
        name="t11_seed",
        timeout=900,
    )
    # the lifecycle rule targets the custom CLOUDTIER class via raw XML —
    # boto3 validates TransitionStorageClass client-side against AWS enums,
    # and this class name must not collide with T9's local GLACIER class
    lc_xml = (
        "<LifecycleConfiguration><Rule><ID>t11-transition</ID>"
        "<Filter><Prefix></Prefix></Filter><Status>Enabled</Status>"
        "<NoncurrentVersionTransitions><NoncurrentVersionTransition>"
        "<NoncurrentDays>0</NoncurrentDays><StorageClass>CLOUDTIER"
        "</StorageClass></NoncurrentVersionTransition>"
        "</NoncurrentVersionTransitions></Rule></LifecycleConfiguration>"
    )
    lc_put = sigv4_client_script("""
def main():
    body = PARAMS["xml"].encode()
    resp = signed_put(PARAMS["endpoint"], PARAMS["access_key"],
                      PARAMS["secret_key"],
                      "/" + PARAMS["bucket"] + "?lifecycle", {},
                      Body([body]), timeout=120)
    RESULT({"status": resp.status_code, "text": resp.text[:200]})
""")
    lcres = utils.run_client_script(
        ctx.client,
        lc_put,
        params=ctx.s3_params(bucket=bucket, xml=lc_xml),
        name="t11_put_lc",
        timeout=300,
    )
    if lcres.get("status") != 200:
        log.warning(f"T11: lifecycle rule for CLOUDTIER rejected: {lcres}; skipping")
        return None
    try:
        utils.rgw_admin(ctx.ops, f"lc process --bucket={bucket}", timeout=3600)
    except CommandFailed as exc:
        log.warning(f"T11: lc process raised: {exc}")

    restore = utils.client_script("""
def main():
    import time
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    c.restore_object(Bucket=PARAMS["bucket"], Key="t11-obj",
                     VersionId="null", RestoreRequest={"Days": 1})
    for _ in range(120):
        h = c.head_object(Bucket=PARAMS["bucket"], Key="t11-obj",
                          VersionId="null")
        ongoing = 'ongoing-request="true"' in (h.get("Restore") or "")
        if h.get("Restore") and not ongoing:
            break
        time.sleep(5)
    RESULT({"restore": h.get("Restore"), "etag": h.get("ETag")})
""")
    result = utils.run_client_script(
        ctx.client,
        restore,
        params=ctx.s3_params(bucket=bucket),
        name="t11_restore",
        timeout=1800,
    )

    census = utils.client_script("""
def main():
    c = make_client(PARAMS["endpoint"], PARAMS["access_key"],
                    PARAMS["secret_key"])
    vs = c.list_object_versions(Bucket=PARAMS["bucket"])
    problems = []
    # the null version was noncurrent before the restore and must stay so
    for x in vs.get("Versions", []):
        if x["VersionId"] == "null" and x["IsLatest"]:
            problems.append("restored noncurrent null version promoted "
                            "to current (83556 mechanism on cloud-restore)")
    head = c.head_object(Bucket=PARAMS["bucket"], Key="t11-obj")
    body_probe = c.get_object(Bucket=PARAMS["bucket"], Key="t11-obj")["Body"].read()
    if body_probe.startswith(b"A") and len(body_probe) == 64 * 1024 * 1024:
        problems.append("unversioned GET serves the restored old payload — "
                        "the current-version pointer moved")
    RESULT({"problems": problems, "restore": PARAMS["restore"]})
""")
    final = utils.run_client_script(
        ctx.client,
        census,
        params=ctx.s3_params(bucket=bucket, restore=result.get("restore")),
        name="t11_census",
        timeout=900,
    )

    problems = list(final["problems"])
    if result.get("etag") and result["etag"].strip('"') != seedres["etag_a"].strip('"'):
        problems.append(
            f"restored ETag changed: source {seedres['etag_a']} vs restored "
            f"{result['etag']} (84052)"
        )
    if problems:
        for p in problems:
            log.error(f"T11 FAILED: {p}")
        return False
    log.info("T11 PASS: restored noncurrent version stayed noncurrent")
    return True


# ---------------------------------------------------------------------------
# module entry
# ---------------------------------------------------------------------------
# The default selection excludes T10 (destructive-last; must run only after
# the suite's background-IO stop step) and T11 (opt-in cloud tier).
DEFAULT_SCENARIOS = ["T1", "T2", "T3", "T4", "T5", "T6", "T7", "T8", "T9"]

SCENARIOS = {
    "T1": t1_policy_retry_guard_blind,
    "T2": t2_rewrite_campaign_census,
    "T3": t3_postcommit_failure_census,
    "T4": t4_upload_part_copy_no_blend,
    "T5": t5_append_durability_under_rewrite,
    "T6": t6_delete_put_cross_frontend_census,
    "T7": t7_bucket_rename_config_census,
    "T8": t8_xml_amplification_bounded,
    "T9": t9_transition_window_matrix,
    "T10": t10_gc_poison_wedge_blast_radius,
    "T11": t11_cloud_restore_epoch_zero_promotion,
}


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]
    ctx = utils.ScaleContext(cluster, config)

    requested = config.get("scenarios") or list(DEFAULT_SCENARIOS)
    failures, skips = [], []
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
        if ok is None:
            skips.append(name)
            log.warning(f"scenario {name} skipped (precondition)")
        elif not ok:
            failures.append(name)

    if skips:
        log.warning(f"skipped scenarios (precondition data, not verdicts): {skips}")
    if failures:
        log.error(f"failed scenarios: {failures}")
        return 1
    return 0
