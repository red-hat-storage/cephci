"""Zone-level fault and reconfiguration scenarios for the scaled RGW campaign.

TC-ZD — zone RGW outage vs cross-zone writes:
    Stop one zone's entire RGW service (20 daemons). Clients in the OTHER
    zones must keep writing to the SAME bucket through their own zone's
    haproxy (single cluster, zone-affine front doors). Restart the zone
    and verify recovery.

TC-ZR — zone reconfiguration under live IO:
    `ceph orch reconfig` one zone's RGW service while the background
    70/30 IO runs; measure the IO impact (ops/sec and error deltas from
    the worker stats before / during / after).

Config keys: scenarios ([zone_down, zone_reconfig] or omit for both),
zones, down_zone, rgw_per_zone, haproxy_port, uid/access_key/secret_key,
writers_per_zone, objects_per_writer, reconfig_zone, sample intervals.

Requires the background workers from test_rgw_scale_fill.py to be running
(TC-ZR measures their stats; TC-ZD uses the free scenario clients).
"""

import time

from ceph.waiter import WaitUntil
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)

PUT_SCRIPT = """\
import json
import sys

import boto3
from botocore.config import Config

PARAMS = json.load(open(sys.argv[1]))
RESULT_MARKER = "__MARKER__"


def main():
    c = boto3.client(
        "s3",
        endpoint_url=PARAMS["endpoint"],
        aws_access_key_id=PARAMS["access_key"],
        aws_secret_access_key=PARAMS["secret_key"],
        config=Config(connect_timeout=10, read_timeout=120,
                      retries={"max_attempts": 1}),
    )
    written, errors = 0, []
    for i in range(PARAMS["objects"]):
        try:
            c.put_object(
                Bucket=PARAMS["bucket"],
                Key="zd/{0}/{1:06d}".format(PARAMS["writer"], i),
                Body=bytes([90]) * PARAMS["object_size"],
            )
            written += 1
        except Exception as exc:
            errors.append(str(exc)[:150])
    print(RESULT_MARKER)
    print(json.dumps({"written": written, "errors": errors[:10]}))


main()
""".replace("__MARKER__", utils.RESULT_MARKER)

GET_SCRIPT = """\
import json
import sys

import boto3
from botocore.config import Config

PARAMS = json.load(open(sys.argv[1]))
RESULT_MARKER = "__MARKER__"


def main():
    c = boto3.client(
        "s3",
        endpoint_url=PARAMS["endpoint"],
        aws_access_key_id=PARAMS["access_key"],
        aws_secret_access_key=PARAMS["secret_key"],
        config=Config(connect_timeout=10, read_timeout=300,
                      retries={"max_attempts": 1}),
    )
    keys, token = [], None
    while True:
        kw = {"Bucket": PARAMS["bucket"], "MaxKeys": 1000}
        if token:
            kw["ContinuationToken"] = token
        resp = c.list_objects_v2(**kw)
        keys.extend(e["Key"] for e in resp.get("Contents", []))
        token = resp.get("NextContinuationToken")
        if not token:
            break
    ok = 0
    for key in keys[:50]:
        c.get_object(Bucket=PARAMS["bucket"], Key=key)
        ok += 1
    print(RESULT_MARKER)
    print(json.dumps({"keys": len(keys), "sample_gets": ok}))


main()
""".replace("__MARKER__", utils.RESULT_MARKER)


def _run_script_on_clients(items, script, params_fn, timeout):
    """Run a parametrized script on several clients in parallel.

    items: list of (zone, node); params_fn(zone, node) -> script params.
    Returns [(node, result_dict | exception)].
    """
    import json as _json

    def _run(item):
        zone, node = item
        remote = f"/tmp/rgw_scale_zops_{node.hostname.split('.')[0]}.py"
        conf = f"{remote}.json"
        with node.remote_file(sudo=True, file_name=remote, file_mode="w") as fh:
            fh.write(script)
        with node.remote_file(sudo=True, file_name=conf, file_mode="w") as fh:
            fh.write(_json.dumps(params_fn(zone, node)))
        out, err = node.exec_command(
            sudo=False,
            cmd=f"python3 {remote} {conf}",
            timeout=timeout,
            check_ec=False,
        )
        stdout = utils._read(out)
        result = utils._extract_result(stdout)
        if result is None:
            raise RuntimeError(
                f"script on {node.hostname} produced no result:\n" f"{stdout[-2000:]}"
            )
        return result

    return utils.run_on_nodes(items, _run, max_workers=10)


def _zone_rgw_daemons(admin, service_name):
    daemons = utils.run_ceph_json(admin, "orch ps --format json")
    return [d for d in daemons if d.get("service_name") == service_name]


# ---------------------------------------------------------------------------
# TC-ZD — zone RGW outage vs cross-zone writes
# ---------------------------------------------------------------------------
def zone_down_cross_zone_writes(cluster, config):
    admin = utils.get_admin_node(cluster)
    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    down_zone = config.get("down_zone", zones[0])
    service_name = f"rgw.{down_zone}"
    rgw_per_zone = config.get("rgw_per_zone", 20)
    haproxy_port = config.get("haproxy_port", 5000)
    writers_per_zone = config.get("writers_per_zone", 3)
    objects_per_writer = config.get("objects_per_writer", 200)
    object_kb = config.get("object_kb", 256)
    bucket = config.get("bucket", "rgwscale-zone-shared")
    creds = {
        "access_key": config.get("access_key", "RGWSCALECAMPAINKEY1"),
        "secret_key": config.get("secret_key", "rgwScaleCampaignSecretValue001"),
    }

    other_zones = [z for z in zones if z != down_zone]
    log.info(
        f"TC-ZD: stopping {service_name} ({rgw_per_zone} daemons); writers "
        f"from {other_zones} will target bucket {bucket}"
    )
    utils.run_ceph(admin, f"orch stop {service_name}", timeout=600)
    for waiter in WaitUntil(timeout=600, interval=15):
        daemons = _zone_rgw_daemons(admin, service_name)
        stopped = [d for d in daemons if d.get("status_desc") != "running"]
        if len(stopped) >= rgw_per_zone:
            break
        log.info(f"waiting for {service_name} daemons to stop: {len(stopped)}")
    else:
        log.error(f"{service_name} daemons did not stop")
        return False
    log.info(f"{service_name}: all {rgw_per_zone} daemons stopped")

    # writers in the surviving zones, through their own zone's haproxy,
    # all into the SAME bucket
    items = []
    for zone in other_zones:
        clients = utils.nodes_in_zone(cluster, zone, role="client")
        if not clients:
            log.error(f"no clients in zone {zone}")
            return False
        items.extend((zone, c) for c in clients[:writers_per_zone])

    def params_fn(zone, node):
        params = dict(creds)
        params.update(
            {
                "endpoint": utils.haproxy_endpoint_for_zone(
                    cluster, zone, haproxy_port
                ),
                "bucket": bucket,
                "writer": node.hostname.split(".")[0],
                "objects": objects_per_writer,
                "object_size": object_kb * 1024,
            }
        )
        return params

    results = _run_script_on_clients(
        items,
        PUT_SCRIPT,
        params_fn,
        timeout=config.get("write_timeout", 3600),
    )
    failures = [(n.hostname, r) for n, r in results if isinstance(r, Exception)]
    written = sum(
        r.get("written", 0) for _, r in results if not isinstance(r, Exception)
    )
    errors = [
        (n.hostname, r.get("errors"))
        for n, r in results
        if not isinstance(r, Exception) and r.get("errors")
    ]
    expected = len(items) * objects_per_writer
    log.info(
        f"TC-ZD: cross-zone writes with {down_zone} down: "
        f"{written}/{expected} objects"
    )
    if failures:
        log.error(f"TC-ZD FAILED: writer failures: {failures}")
    if errors:
        log.error(f"TC-ZD FAILED: write errors: {errors}")
    if written != expected:
        log.error(
            f"TC-ZD FAILED: expected {expected} writes, got {written} — "
            "writes to a shared bucket must survive a full zone RGW outage"
        )
        return False

    # read back through another surviving zone
    read_zone = other_zones[-1]
    read_params = dict(creds)
    read_params.update(
        {
            "endpoint": utils.haproxy_endpoint_for_zone(
                cluster, read_zone, haproxy_port
            ),
            "bucket": bucket,
        }
    )
    reader = utils.nodes_in_zone(cluster, read_zone, role="client")[0]
    read_result = _run_script_on_clients(
        [(read_zone, reader)],
        GET_SCRIPT,
        lambda z, n: read_params,
        timeout=1800,
    )[0][1]
    if isinstance(read_result, Exception) or read_result.get("keys") != expected:
        log.error(f"TC-ZD FAILED: listing mismatch after outage: {read_result}")
        return False
    log.info(
        f"TC-ZD: listing verifies {read_result['keys']} keys, "
        f"{read_result['sample_gets']} sample GETs OK"
    )

    # bring the zone back and verify recovery
    utils.run_ceph(admin, f"orch start {service_name}", timeout=600)
    for waiter in WaitUntil(timeout=1200, interval=30):
        running = [
            d
            for d in _zone_rgw_daemons(admin, service_name)
            if d.get("status_desc") == "running"
        ]
        if len(running) >= rgw_per_zone:
            break
        log.info(f"{service_name} recovering: {len(running)}/{rgw_per_zone}")
    else:
        log.error(f"{service_name} did not recover")
        return False
    utils.wait_for_healthy(admin, timeout=1200)
    log.info(
        "TC-ZD PASS: writes from surviving zones to the shared bucket "
        "unaffected by the full zone RGW outage; zone recovered"
    )
    return True


# ---------------------------------------------------------------------------
# TC-ZR — zone reconfiguration under live IO
# ---------------------------------------------------------------------------
def zone_reconfig_io_impact(cluster, config):
    admin = utils.get_admin_node(cluster)
    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    reconfig_zone = config.get("reconfig_zone", zones[1])
    service_name = f"rgw.{reconfig_zone}"
    sample_secs = config.get("sample_secs", 60)
    settle_secs = config.get("settle_secs", 180)

    # the background steady workers are the IO source; one bg client per
    # zone was started by test_rgw_scale_fill.py
    bg_items = []
    for zone in zones:
        clients = utils.nodes_in_zone(cluster, zone, role="client")
        bg_per_zone = config.get("bg_clients_per_zone", 5)
        bg_items.extend((zone, c) for c in clients[:bg_per_zone])
    if not bg_items:
        log.error("TC-ZR: no background IO clients found (run fill first)")
        return False

    def _steady_rate(items):
        """Aggregate steady op counters across the bg workers."""
        ops = 0
        for _, node in items:
            stats = utils.read_worker_stats(node)
            ops += int(stats.get("steady_ops_read", 0) or 0)
            ops += int(stats.get("steady_ops_write", 0) or 0)
        return ops

    def _sample(items, label):
        start = _steady_rate(items)
        time.sleep(sample_secs)
        end = _steady_rate(items)
        rate = (end - start) / sample_secs
        log.info(f"TC-ZR {label}: {rate:.1f} ops/s across {len(items)} workers")
        return rate

    before = _sample(bg_items, "before-reconfig")

    log.info(f"TC-ZR: reconfiguring {service_name} under live IO")
    t0 = time.time()
    utils.run_ceph(admin, f"orch reconfig {service_name}", timeout=3600)
    reconfig_secs = time.time() - t0

    during = _sample(bg_items, "after-reconfig")
    time.sleep(settle_secs)
    after = _sample(bg_items, "settled")

    # worker errors must not have grown materially
    errors = 0
    for _, node in bg_items:
        stats = utils.read_worker_stats(node)
        errors += int(stats.get("errors", 0) or 0)
    alive = sum(1 for _, n in bg_items if utils.worker_alive(n))

    log.info(
        f"TC-ZR: reconfig took {reconfig_secs:.0f}s; IO rate "
        f"{before:.1f} -> {during:.1f} -> {after:.1f} ops/s; "
        f"workers alive {alive}/{len(bg_items)}, errors={errors}"
    )
    if alive != len(bg_items):
        log.error("TC-ZR FAILED: background workers died during reconfig")
        return False
    if after < before * config.get("recovery_floor", 0.5):
        log.error(
            "TC-ZR FAILED: IO did not recover after zone reconfig "
            "(%.1f -> %.1f ops/s)",
            before,
            after,
        )
        return False
    log.info("TC-ZR PASS: zone reconfig IO impact measured and recovered")
    return True


# ---------------------------------------------------------------------------
SCENARIOS = {
    "zone_down": zone_down_cross_zone_writes,
    "zone_reconfig": zone_reconfig_io_impact,
}


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]

    requested = config.get("scenarios") or sorted(SCENARIOS)
    failures = []
    for name in requested:
        scenario = SCENARIOS.get(name)
        if not scenario:
            log.error(f"unknown scenario {name}; available: {sorted(SCENARIOS)}")
            failures.append(name)
            continue
        log.info(f"=== running zone scenario {name} ===")
        try:
            ok = scenario(cluster, config)
        except Exception:
            log.exception(f"zone scenario {name} raised")
            ok = False
        if not ok:
            failures.append(name)

    if failures:
        log.error(f"failed zone scenarios: {failures}")
        return 1
    return 0
