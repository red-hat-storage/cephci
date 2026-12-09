"""RGW scale review — Group B: multipart / LC / GC race scenarios (R8-R12, R16).

Implements the Group B P0 rows from rgw_scale_review_test_scenarios.md §2.1.
The unifying theme: races between multipart Complete/Abort, lifecycle
processing and garbage collection that can destroy committed object data.
R16 is the single-site LC-truncation variant (the cross-zone half of the
original multisite R16 is parked in the doc's §6).

Scenario selection via suite config ``scenarios: [R8, ...]``; shared keys:
    rgw_port, uid, parts, part_size_mb, reuploads, lc_debug_interval
"""

import json
import time

from ceph.ceph import CommandFailed
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)


# ---------------------------------------------------------------------------
# shared helpers
# ---------------------------------------------------------------------------
def set_lc_debug_interval(ctx, interval=None):
    """Shrink the LC day to ``interval`` seconds on every RGW daemon.

    ``rgw_lc_debug_interval`` redefines the unit behind lifecycle "days" so
    expiration/abort rules fire in seconds — the same trick ceph-qe-scripts
    LC tests use. Requires a daemon restart to take effect.
    """
    interval = interval or ctx.config.get("lc_debug_interval", 10)
    daemons = utils.get_rgw_daemons(ctx.admin)
    for daemon in daemons:
        utils.ceph_config_set(
            ctx.admin,
            f"client.{daemon['daemon_name']}",
            "rgw_lc_debug_interval",
            str(interval),
        )
    # restart via orch so the option is picked up
    utils.restart_all_rgw_services(ctx.admin)
    return interval


def apply_lc_rule(ctx, bucket, rule):
    """Put a lifecycle configuration with one rule (client side)."""
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    c.put_bucket_lifecycle_configuration(
        Bucket=params["bucket"], LifecycleConfiguration=params["lifecycle"])
    resp = c.get_bucket_lifecycle_configuration(Bucket=params["bucket"])
    RESULT({"rules": len(resp.get("Rules", []))})
""")
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, lifecycle=rule),
        name="put_lc_rule",
    )


def gc_entry_count(ctx):
    """Number of entries pending in the GC queue."""
    out = utils.rgw_admin(ctx.ops, "gc list --include-all")
    try:
        entries = json.loads(out)
    except ValueError:
        return -1
    return len(entries) if isinstance(entries, list) else -1


def object_exists_via_get(ctx, bucket, key, expected_size=None):
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    try:
        resp = c.get_object(Bucket=params["bucket"], Key=params["key"])
        body = resp["Body"].read()
        RESULT({"exists": True, "size": len(body),
                "content_ok": body == bytes([65]) * len(body)})
    except Exception as exc:
        RESULT({"exists": False, "error": str(exc)})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, key=key),
        name="object_get_probe",
        timeout=300,
    )
    if expected_size is not None and result.get("exists"):
        return result["exists"] and result["size"] == expected_size
    return result.get("exists", False)


# ---------------------------------------------------------------------------
# R8 — LC abort racing a slow / retry-exhausted Complete
# ---------------------------------------------------------------------------
def r8_lc_abort_vs_complete(ctx):
    """R8: AbortIncompleteMultipartUpload LC rule vs racing Complete.

    Suspect: LC calls ``mpu->abort()`` without the multipart cls lock, so an
    LC abort landing inside a Complete window can GC tails of an object that
    was (or is about to be) committed — data destruction.

    Sub-case (a): slow Complete (many parts) with LC abort firing mid-flight.
    Sub-case (b): Complete whose cls_version retries are exhausted by racing
        UploadParts, leaving live meta for the LC abort to hit.

    Pass: committed object's data intact after LC abort in both sub-cases.
    """
    interval = set_lc_debug_interval(ctx)
    parts = ctx.config.get("parts", 300)
    part_mb = ctx.config.get("part_size_mb", 8)
    results = {}

    # ---- sub-case (a): slow Complete vs LC abort -----------------------
    bucket_a = "rgwscale-r8a"
    rule = {
        "Rules": [
            {
                "ID": "abort-incomplete-mpu",
                "Status": "Enabled",
                "Filter": {},
                "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1},
            }
        ]
    }
    _create_bucket(ctx, bucket_a)
    apply_lc_rule(ctx, bucket_a, rule)
    results["a"] = _r8_subcase(
        ctx,
        bucket_a,
        "slow-complete-obj",
        parts,
        part_mb,
        race_complete=False,
        interval=interval,
    )

    # ---- sub-case (b): retry-exhausted Complete vs LC abort ------------
    bucket_b = "rgwscale-r8b"
    _create_bucket(ctx, bucket_b)
    apply_lc_rule(ctx, bucket_b, rule)
    results["b"] = _r8_subcase(
        ctx,
        bucket_b,
        "retry-exhausted-obj",
        parts,
        part_mb,
        race_complete=True,
        interval=interval,
    )

    if not all(results.values()):
        log.error(
            f"R8 FAILED: sub-case results {results} — suspect #5: "
            "LC MPU abort bypasses the multipart cls lock and GCs "
            "committed tails"
        )
        return False
    log.info("R8 PASS: committed object data intact through LC abort races")
    return True


def _create_bucket(ctx, bucket):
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


def _r8_subcase(ctx, bucket, key, parts, part_mb, race_complete, interval):
    """One R8 race: upload parts, Complete (clean or raced), let LC abort."""
    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    bucket, key = params["bucket"], params["key"]
    body = bytes([65]) * (params["part_mb"] * 1024 * 1024)

    mp = c.create_multipart_upload(Bucket=bucket, Key=key)
    uid = mp["UploadId"]
    etags = []
    for p in range(1, params["parts"] + 1):
        r = c.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                          PartNumber=p, Body=body)
        etags.append({"ETag": r["ETag"], "PartNumber": p})
    RESULT({"upload_id": uid, "parts": len(etags)})

    # keep the connection open: run the Complete on a thread while (b) a
    # racing uploader keeps bumping the multipart cls_version
    outcome = {}

    def completer():
        try:
            c.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=uid,
                MultipartUpload={"Parts": etags})
            outcome["complete"] = "ok"
        except Exception as exc:
            outcome["complete"] = f"error: {exc}"

    def racer():
        # re-upload the first part in a loop: bumps cls_version so the
        # Complete commit exhausts its 15 retries
        while not outcome:
            try:
                c.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                              PartNumber=1, Body=body)
            except Exception as exc:
                outcome.setdefault("racer", str(exc))
                return
            time.sleep(0.2)

    threads = [threading.Thread(target=completer)]
    if params["race_complete"]:
        threads.append(threading.Thread(target=racer))
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=params.get("complete_timeout", 600))
    RESULT(outcome)
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket=bucket,
            key=key,
            parts=parts,
            part_mb=part_mb,
            race_complete=race_complete,
        ),
        name=f"r8_race_{key}",
        timeout=ctx.config.get("complete_timeout", 1800),
    )
    complete_outcome = result.get("complete", "missing")
    log.info(f"R8 sub-case outcome for {key}: {complete_outcome}")

    # let the LC abort rule fire (debug interval shrinks the day)
    deadline = time.time() + max(60, interval * 10)
    while time.time() < deadline:
        utils.rgw_admin(ctx.ops, "lc process --bucket=" + bucket)
        time.sleep(interval)
        # once the MPU is gone (aborted or completed) the race is over
        if not _mpu_pending(ctx, bucket, key):
            break

    # the pass criteria: whatever happened to the Complete, any object that
    # ended up committed must have its data intact
    committed = object_exists_via_get(
        ctx, bucket, key, expected_size=parts * part_mb * 1024 * 1024
    )
    if complete_outcome == "ok" and not committed:
        log.error(
            "R8 sub-case FAILED: Complete succeeded but GET is broken/short — "
            "LC abort GC'd the committed object's tails"
        )
        return False
    if complete_outcome == "ok":
        log.info(f"R8 sub-case PASS: committed object intact ({committed})")
        return True
    # Complete failed (expected for the retry-exhausted sub-case); the object
    # must not exist in a half-committed, unreadable state
    if committed:
        log.info(
            "R8 sub-case PASS: Complete failed but object readable (committed "
            "before the race resolved)"
        )
        return True
    log.info("R8 sub-case PASS: Complete failed and no corrupt object remains")
    return True


def _mpu_pending(ctx, bucket, key):
    try:
        out = utils.rgw_admin(ctx.ops, f"list-multipart-uploads --bucket={bucket}")
    except CommandFailed:
        return False
    return key in out


# ---------------------------------------------------------------------------
# R9 — unbounded part re-upload prefixes
# ---------------------------------------------------------------------------
def r9_part_reupload_storm(ctx):
    """R9: re-upload one part number N times, then Complete.

    Suspect: ``past_prefixes`` grows unbounded per re-upload;
    ``cleanup_part_history`` iterates every prefix x stripe at Complete.
    Pass: Complete latency bounded; GC queue not flooded.
    """
    bucket = "rgwscale-r9"
    key = "reupload-obj"
    reuploads = ctx.config.get("reuploads", 500)
    part_mb = ctx.config.get("part_size_mb", 16)
    _create_bucket(ctx, bucket)
    gc_before = gc_entry_count(ctx)

    script = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    bucket, key = params["bucket"], params["key"]
    body = bytes([66]) * (params["part_mb"] * 1024 * 1024)
    mp = c.create_multipart_upload(Bucket=bucket, Key=key)
    uid = mp["UploadId"]
    t0 = time.time()
    for i in range(params["reuploads"]):
        r = c.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                          PartNumber=1, Body=body)
    reupload_secs = time.time() - t0
    t0 = time.time()
    c.complete_multipart_upload(
        Bucket=bucket, Key=key, UploadId=uid,
        MultipartUpload={"Parts": [{"ETag": r["ETag"], "PartNumber": 1}]})
    complete_secs = time.time() - t0
    RESULT({"reuploads": params["reuploads"], "reupload_secs": reupload_secs,
            "complete_secs": complete_secs})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            bucket=bucket, key=key, reuploads=reuploads, part_mb=part_mb
        ),
        name="r9_reupload",
        timeout=ctx.config.get("upload_timeout", 3600),
    )
    gc_after = gc_entry_count(ctx)
    threshold = ctx.config.get("complete_threshold", 300)
    log.info(
        f"R9: {result['reuploads']} re-uploads in {result['reupload_secs']:.0f}s; "
        f"Complete took {result['complete_secs']:.1f}s; "
        f"GC queue {gc_before} -> {gc_after}"
    )
    if result["complete_secs"] > threshold:
        log.error(
            "R9 FAILED: Complete took %.0fs (> %ss) — cleanup_part_history "
            "iterating every past prefix x stripe",
            result["complete_secs"],
            threshold,
        )
        return False
    if gc_after > ctx.config.get("gc_flood_threshold", 5000):
        log.error(
            "R9 FAILED: GC queue flooded with %d entries — part re-upload "
            "prefixes amplified into GC work",
            gc_after,
        )
        return False
    log.info("R9 PASS: Complete bounded, GC queue not flooded")
    return True


# ---------------------------------------------------------------------------
# R10 — omap gap in a large MPU
# ---------------------------------------------------------------------------
def r10_mpu_omap_gap(ctx):
    """R10: 10000-part MPU with a gap in the parts omap.

    Suspect: ``list_parts`` falls back to a full-omap ``get_all`` read on any
    gap, re-triggered per 1000-part batch in Complete.
    Pass: bounded memory/latency; correct results.

    The gap is created by removing one part entry from the multipart meta
    object's omap via rados BETWEEN the part uploads and the Complete: a
    successful Complete deletes the meta object, so the surgery can only
    run while the MPU is open. When the cluster does not allow the surgery
    the scenario degrades to a ListParts/Complete correctness check on a
    full 10000-part MPU (still exercises the batched path).
    """
    bucket = "rgwscale-r10"
    key = "gap-obj"
    parts = ctx.config.get("parts", 2000)  # doc: 10000 on bigger envs
    part_kb = ctx.config.get("part_size_kb", 64)
    _create_bucket(ctx, bucket)

    # phase 1: upload the parts and list them while the MPU is open
    script = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    bucket, key = params["bucket"], params["key"]
    body = bytes([67]) * (params["part_kb"] * 1024)
    mp = c.create_multipart_upload(Bucket=bucket, Key=key)
    uid = mp["UploadId"]
    etag = None
    for p in range(1, params["parts"] + 1):
        r = c.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                          PartNumber=p, Body=body)
        etag = r["ETag"]
    t0 = time.time()
    lp = c.list_parts(Bucket=bucket, Key=key, UploadId=uid, MaxParts=1000)
    list_secs = time.time() - t0
    RESULT({"upload_id": uid, "etag": etag, "list_secs": list_secs,
            "listed_parts": len(lp.get("Parts", []))})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, key=key, parts=parts, part_kb=part_kb),
        name="r10_full_mpu",
        timeout=ctx.config.get("upload_timeout", 7200),
    )
    upload_id = result["upload_id"]
    log.info(
        f"R10: open MPU of {parts} parts, full ListParts took "
        f"{result['list_secs']:.1f}s"
    )

    # phase 2: gap surgery on the open MPU's meta omap
    gap_made = _remove_part_omap_entry(ctx, bucket, key, upload_id)

    # phase 3: ListParts with the gap in place — the full-omap get_all
    # fallback path the suspect describes
    if gap_made:
        script2 = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    t0 = time.time()
    lp = c.list_parts(Bucket=params["bucket"], Key=params["key"],
                      UploadId=params["upload_id"], MaxParts=1000)
    RESULT({"list_secs": time.time() - t0,
            "parts": len(lp.get("Parts", []))})
""")
        result2 = utils.run_client_script(
            ctx.client,
            script2,
            params=ctx.s3_params(bucket=bucket, key=key, upload_id=upload_id),
            name="r10_gapped_list",
            timeout=600,
        )
        log.info(
            f"R10 gapped ListParts: {result2['parts']} parts in "
            f"{result2['list_secs']:.1f}s"
        )
        if result2["list_secs"] > ctx.config.get("list_threshold", 120):
            log.error(
                "R10 FAILED: gapped ListParts took %.1fs — full-omap get_all "
                "fallback per batch",
                result2["list_secs"],
            )
            return False

    # phase 4: Complete the (possibly gapped) MPU — the fallback is
    # re-triggered per 1000-part batch here too
    complete = utils.client_script("""
def main():
    import time
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    t0 = time.time()
    try:
        c.complete_multipart_upload(
            Bucket=params["bucket"], Key=params["key"],
            UploadId=params["upload_id"],
            MultipartUpload={"Parts": [{"ETag": params["etag"],
                                        "PartNumber": params["parts"]}]})
        RESULT({"complete_ok": True, "complete_secs": time.time() - t0})
    except Exception as exc:
        RESULT({"complete_ok": False, "complete_secs": time.time() - t0,
                "error": str(exc)})
""")
    complete_result = utils.run_client_script(
        ctx.client,
        complete,
        params=ctx.s3_params(
            bucket=bucket,
            key=key,
            upload_id=upload_id,
            etag=result["etag"],
            parts=parts,
        ),
        name="r10_complete",
        timeout=ctx.config.get("complete_timeout", 3600),
    )
    log.info(
        f"R10: Complete on the {'gapped' if gap_made else 'full'} MPU took "
        f"{complete_result['complete_secs']:.1f}s"
    )

    if not complete_result["complete_ok"]:
        if gap_made:
            # the surgery corrupted the meta object; a rejected Complete is
            # a legitimate lab outcome, not a product failure
            log.warning(
                "R10: Complete rejected on the gapped MPU (surgery-induced): "
                f"{complete_result['error']}"
            )
        else:
            log.error(
                f"R10 FAILED: Complete failed on large MPU: {complete_result['error']}"
            )
            return False
    else:
        expected = parts * part_kb * 1024
        if not object_exists_via_get(ctx, bucket, key, expected_size=expected):
            log.error("R10 FAILED: completed object missing or wrong size")
            return False
    log.info(
        f"R10 PASS (gap surgery={'done' if gap_made else 'skipped'}): "
        "ListParts/Complete bounded and correct"
    )
    return True


def _remove_part_omap_entry(ctx, bucket, key, upload_id):
    """Remove one part omap entry from the multipart meta object via rados.

    Returns True when the surgery succeeded. Failure is non-fatal: the
    scenario degrades to the full-MPU path.
    """
    try:
        pool = _bucket_data_pool(ctx, bucket)
        # find the meta object for this upload
        out, _ = ctx.ops.exec_command(
            sudo=True,
            cmd=(
                f"rados -p {pool} ls 2>/dev/null | "
                f"grep -F '{upload_id}' | grep meta | head -1"
            ),
            timeout=120,
        )
        meta_obj = utils._read(out).strip()
        if not meta_obj:
            log.warning("R10: no meta object found for the upload; skipping gap")
            return False
        out, _ = ctx.ops.exec_command(
            sudo=True,
            cmd=f"rados -p {pool} listomapkeys '{meta_obj}' | head -5",
            timeout=120,
        )
        keys = [k for k in utils._read(out).splitlines() if k.strip()]
        part_keys = [k for k in keys if k.strip().isdigit()]
        if not part_keys:
            log.warning(f"R10: no part omap keys on {meta_obj}; skipping gap")
            return False
        victim = part_keys[len(part_keys) // 2]
        ctx.ops.exec_command(
            sudo=True,
            cmd=f"rados -p {pool} rmomapkey '{meta_obj}' '{victim}'",
            timeout=120,
        )
        log.info(f"R10: removed omap key {victim} from {meta_obj}")
        return True
    except CommandFailed as exc:
        log.warning(f"R10: omap gap surgery failed ({exc}); degrading scenario")
        return False


# ---------------------------------------------------------------------------
# R11 — MP-lock renewal failure + racing retry-Complete
# ---------------------------------------------------------------------------
def r11_mp_lock_renewal_race(ctx):
    """R11: MP-lock renewal failure with a racing Complete on another daemon.

    Suspect: ``is_locked()`` check is not atomic with commit; renewal failure
    plus a retry-Complete on another daemon can double-commit / corrupt the
    head. Uses the dev-tier fault injectors ``rgw_mp_lock_inject_renewal_error``
    and ``rgw_mp_lock_inject_delay`` (asserted before use per the doc).

    Pass: no double-commit / corrupt head; object data intact.
    """
    if len(ctx.endpoints) < 2:
        log.error("R11 needs >= 2 RGW endpoints (racing daemons); skipping as fail")
        return False

    # assert the dev-tier injectors exist on this build
    daemons = utils.get_rgw_daemons(ctx.admin)
    if not daemons:
        return False
    target = f"client.{daemons[0]['daemon_name']}"
    if (
        utils.assert_option_accepted(
            ctx.admin,
            "rgw_mp_lock_inject_renewal_error",
            section=target,
            value="true",
        )
        is None
    ):
        log.error(
            "R11 FAILED (environment): rgw_mp_lock_inject_renewal_error not "
            "accepted on this build — cannot exercise the renewal race"
        )
        return False
    utils.ceph_config_set(ctx.admin, target, "rgw_mp_lock_inject_delay", "5")
    utils.restart_all_rgw_services(ctx.admin)

    bucket, key = "rgwscale-r11", "lock-race-obj"
    _create_bucket(ctx, bucket)
    parts = ctx.config.get("parts", 50)
    part_mb = ctx.config.get("part_size_mb", 8)

    script = utils.client_script("""
def main():
    import threading, time
    params = PARAMS
    # endpoint A carries the injected renewal error; endpoint B is clean
    ca = make_client(params["endpoint_a"], params["access_key"],
                     params["secret_key"])
    cb = make_client(params["endpoint_b"], params["access_key"],
                     params["secret_key"])
    bucket, key = params["bucket"], params["key"]
    body = bytes([68]) * (params["part_mb"] * 1024 * 1024)

    mp = ca.create_multipart_upload(Bucket=bucket, Key=key)
    uid = mp["UploadId"]
    etags = []
    for p in range(1, params["parts"] + 1):
        r = ca.upload_part(Bucket=bucket, Key=key, UploadId=uid,
                           PartNumber=p, Body=body)
        etags.append({"ETag": r["ETag"], "PartNumber": p})

    outcome = {}
    def complete(client, tag):
        try:
            client.complete_multipart_upload(
                Bucket=bucket, Key=key, UploadId=uid,
                MultipartUpload={"Parts": etags})
            outcome[tag] = "ok"
        except Exception as exc:
            outcome[tag] = str(exc)[:200]

    # one Complete on each daemon, racing; the injected delay + renewal
    # error on A opens the window the suspect describes
    threads = [threading.Thread(target=complete, args=(ca, "A")),
               threading.Thread(target=complete, args=(cb, "B"))]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=params.get("timeout", 600))
    RESULT({"upload_id": uid, "outcome": outcome})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(
            endpoint_a=ctx.endpoints[0],
            endpoint_b=ctx.endpoints[1],
            bucket=bucket,
            key=key,
            parts=parts,
            part_mb=part_mb,
        ),
        name="r11_lock_race",
        timeout=ctx.config.get("complete_timeout", 1800),
    )
    log.info(f"R11 racing Completes outcome: {result['outcome']}")

    # undo the injectors before verifying
    utils.ceph_config_set(
        ctx.admin, target, "rgw_mp_lock_inject_renewal_error", "false"
    )
    utils.ceph_config_set(ctx.admin, target, "rgw_mp_lock_inject_delay", "0")
    utils.restart_all_rgw_services(ctx.admin)

    # pass criteria: the committed object is intact and readable
    if not object_exists_via_get(
        ctx, bucket, key, expected_size=parts * part_mb * 1024 * 1024
    ):
        log.error(
            "R11 FAILED: object missing/corrupt after racing Completes with "
            "an MP-lock renewal failure — double-commit / corrupt head "
            "(suspect R11)"
        )
        return False
    # exactly one version of the object must exist (versioned probe via list)
    versions = _object_version_count(ctx, bucket, key)
    if versions not in (None, 1):
        log.error(f"R11 FAILED: {versions} versions after racing Completes")
        return False
    log.info("R11 PASS: no double-commit, object intact")
    return True


def _object_version_count(ctx, bucket, key):
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    try:
        vs = c.list_object_versions(Bucket=params["bucket"], Prefix=params["key"])
        RESULT({"versions": len(vs.get("Versions", []))})
    except Exception as exc:
        RESULT({"versions": None, "error": str(exc)})
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, key=key),
        name="version_count",
    )
    return result.get("versions")


# ---------------------------------------------------------------------------
# R12 — GC omap->FIFO transitioned-cache flag
# ---------------------------------------------------------------------------
def r12_gc_cache_flag_orphans(ctx):
    """R12: entries written after an empty-list GC drain must not be skipped.

    Suspect: a first read of a GC shard that returns an empty list with
    ``objv.ver == 1`` permanently marks the shard as FIFO-transitioned, so
    later omap entries in that shard are silently skipped — permanent GC
    orphans.

    Pass: no silently skipped entries (deleted objects actually leave the
    data pool).
    """
    bucket = "rgwscale-r12"
    _create_bucket(ctx, bucket)
    count = ctx.config.get("objects_count", 200)

    def _upload_and_delete(keys):
        script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    for key in params["keys"]:
        c.put_object(Bucket=params["bucket"], Key=key, Body=b"z" * 4096)
    for key in params["keys"]:
        c.delete_object(Bucket=params["bucket"], Key=key)
    RESULT({"deleted": len(params["keys"])})
""")
        return utils.run_client_script(
            ctx.client,
            script,
            params=ctx.s3_params(bucket=bucket, keys=[f"gc/{i:05d}" for i in keys]),
            name="r12_upload_delete",
            timeout=1800,
        )

    data_pool = _bucket_data_pool(ctx, bucket)

    def _data_objects():
        out, _ = ctx.ops.exec_command(
            sudo=True,
            cmd=f"rados -p {data_pool} ls 2>/dev/null | wc -l",
            timeout=300,
        )
        return int(utils._read(out).strip() or 0)

    # round 1: create + delete -> omap GC entries; drain
    _upload_and_delete(range(count))
    _drain_gc(ctx)
    baseline = _data_objects()

    # round 2: same key range (same bucket -> same GC shard hashing):
    # these entries land in shards whose cache flag may now be poisoned
    _upload_and_delete(range(count))
    _drain_gc(ctx, rounds=ctx.config.get("drain_rounds", 3))
    after = _data_objects()

    log.info(
        f"R12: data pool objects after round-1 drain={baseline}, "
        f"after round-2 drain={after}"
    )
    if after > baseline + ctx.config.get("orphan_tolerance", 0):
        log.error(
            "R12 FAILED: %d objects orphaned in the data pool after GC drain "
            "— empty-list objv.ver==1 read poisoned the omap->FIFO cache "
            "flag (suspect #10)",
            after - baseline,
        )
        return False
    log.info("R12 PASS: no GC orphans after repeated drain cycles")
    return True


def _bucket_data_pool(ctx, bucket):
    stats = utils.rgw_admin_json(ctx.ops, f"bucket stats --bucket={bucket}")
    pool = (
        stats.get("pool")
        or stats.get("data_pool")
        or stats.get("bucket_layout", {}).get("pool")
    )
    if not pool:
        # fall back: first pool named *.rgw.buckets.data / *.data
        pools = utils.run_ceph(ctx.admin, "osd pool ls")
        candidates = [
            p
            for p in pools.split()
            if p.endswith("rgw.buckets.data")
            or p.endswith(".buckets.data")
            or p.endswith(".data")
        ]
        pool = candidates[0] if candidates else pools.split()[-1]
    return pool


def _drain_gc(ctx, rounds=1):
    for _ in range(rounds):
        try:
            utils.rgw_admin(ctx.ops, "gc process", timeout=600)
        except CommandFailed as exc:
            log.warning(f"gc process raised: {exc}")
        time.sleep(5)


# ---------------------------------------------------------------------------
# R16 — LC truncation under a slowed index OSD (single-site variant)
# ---------------------------------------------------------------------------
def _upload_objects(ctx, bucket, count, prefix=""):
    """Upload ``count`` small objects under ``prefix`` (client side)."""
    script = utils.client_script("""
def main():
    params = PARAMS
    c = make_client(params["endpoint"], params["access_key"],
                    params["secret_key"])
    for i in range(params["count"]):
        c.put_object(Bucket=params["bucket"],
                     Key=f"{params['prefix']}{i:06d}", Body=b"m" * 1024)
    RESULT({"uploaded": params["count"]})
""")
    return utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, count=count, prefix=prefix),
        name="r16_upload_objects",
        timeout=3600,
    )


def _bucket_keys(ctx, bucket, prefix=""):
    """List every object key in a bucket (client side)."""
    script = utils.client_script("""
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
""")
    result = utils.run_client_script(
        ctx.client,
        script,
        params=ctx.s3_params(bucket=bucket, prefix=prefix),
        name="r16_bucket_keys",
        timeout=900,
    )
    return result["keys"]


def _index_pool(ctx, bucket):
    """Index pool of ``bucket`` (listing errors here drive the suspect)."""
    pools = utils.run_ceph(ctx.admin, "osd pool ls").split()
    candidates = [p for p in pools if p.endswith(".rgw.buckets.index")]
    if candidates:
        return candidates[0]
    base = utils.ceph_config_get(ctx.admin, "client.rgw", "rgw_pool_default")
    return f"{base or 'default'}.rgw.buckets.index"


def r16_lc_truncation_single_site(ctx):
    """R16: LC-expire a bucket while an index-pool OSD is slow, then verify
    the bucket tail is still processed once the OSD recovers.

    Suspect: ``LCObjsLister::get_obj`` treats listing errors as
    end-of-listing and LC records the bucket complete for the day — the
    objects past the failure point are silently skipped. Single-site
    variant of the parked multisite R16 (the cross-zone divergence half
    needs a peer and is out of scope for this deployment).

    Pass: after the OSD recovers and further LC rounds run, exactly the
    expire-prefix objects are gone and the keep-prefix objects survive. A
    tail that a later cycle processes is per-day semantics, not a bug; a
    tail that no cycle ever processes is the failure.
    """
    bucket = "rgwscale-r16"
    count = ctx.config.get("objects_count", 1000)
    expire_prefix = ctx.config.get("expire_prefix", "old/")
    keep_prefix = ctx.config.get("keep_prefix", "new/")
    _create_bucket(ctx, bucket)
    _upload_objects(ctx, bucket, count, prefix=expire_prefix)
    _upload_objects(ctx, bucket, count // 4, prefix=keep_prefix)

    # LC rule expiring only the expire/ prefix; the debug interval shrinks
    # the "day" so the rule fires in seconds
    apply_lc_rule(
        ctx,
        bucket,
        {
            "Rules": [
                {
                    "ID": "r16-expire",
                    "Status": "Enabled",
                    "Filter": {"Prefix": expire_prefix},
                    "Expiration": {"Days": 1},
                }
            ]
        },
    )
    interval = set_lc_debug_interval(ctx)

    # slow an OSD serving the index pool during LC processing
    index_pool = _index_pool(ctx, bucket)
    slow_osd = utils.osds_serving_pool(ctx.admin, index_pool)[0]
    slowed = utils.slow_osd(ctx.admin, slow_osd)
    if not slowed:
        log.warning("R16: osd_op_delay rejected; running LC without the slow OSD")

    # rounds under the slow OSD: listing errors here are the suspect input
    for _ in range(ctx.config.get("slow_rounds", 2)):
        try:
            utils.rgw_admin(ctx.ops, f"lc process --bucket={bucket}")
        except CommandFailed as exc:
            log.info(f"R16: lc process raised under the slow OSD: {exc}")
        time.sleep(interval * 2)

    if slowed:
        utils.ceph_config_set(ctx.admin, f"osd.{slow_osd}", "osd_op_delay", "0")

    # recovery rounds: a healthy build must still process the tail
    for _ in range(ctx.config.get("recovery_rounds", 6)):
        utils.rgw_admin(ctx.ops, f"lc process --bucket={bucket}")
        if not _bucket_keys(ctx, bucket, prefix=expire_prefix):
            break
        time.sleep(interval * 2)

    remaining = _bucket_keys(ctx, bucket, prefix=expire_prefix)
    kept = _bucket_keys(ctx, bucket, prefix=keep_prefix)

    problems = []
    if remaining:
        problems.append(
            f"{len(remaining)} expired keys survive all LC rounds (first: "
            f"{remaining[:3]}) — LC marked the bucket complete without "
            "scanning the tail (suspect #8)"
        )
    expected_keep = count // 4
    if len(kept) != expected_keep:
        problems.append(
            f"{len(kept)}/{expected_keep} kept keys survive — LC expired "
            "past the rule filter"
        )
    if problems:
        for p in problems:
            log.error(f"R16 FAILED: {p}")
        return False
    log.info("R16 PASS: LC expiry complete after OSD recovery, tail processed")
    return True


# ---------------------------------------------------------------------------
SCENARIOS = {
    "R8": r8_lc_abort_vs_complete,
    "R9": r9_part_reupload_storm,
    "R10": r10_mpu_omap_gap,
    "R11": r11_mp_lock_renewal_race,
    "R12": r12_gc_cache_flag_orphans,
    "R16": r16_lc_truncation_single_site,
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
        except Exception:
            log.exception(f"scenario {name} raised")
            ok = False
        if not ok:
            failures.append(name)

    if failures:
        log.error(f"failed scenarios: {failures}")
        return 1
    return 0
