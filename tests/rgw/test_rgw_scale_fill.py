"""Fill the scaled cluster from the clients, then start the background 70/30 IO.

Phases:

  1. prepare: ensure boto3 on every client, create the campaign S3 user
     (fixed keys, created on the ops node)
  2. fill: every client runs the IO worker in s3 transport through its
     ZONE's haproxy, writing VARIED object sizes (object_size_range) until
     the cluster reaches fill_target_percent raw usage (~10%); the
     controller polls `ceph df` and flips workers off fill once the target
     is reached (per-worker byte limits act as the deterministic backstop)
  3. steady: the background subset (bg_clients_per_zone per zone) flips to
     the 70% read / 30% write mix and keeps running for the rest of the
     suite (controlled via the mode file); the remaining clients idle and
     are free for scenario validation

Config keys: zones, haproxy_port, uid, access_key, secret_key,
fill_target_percent, object_size_range, read_ratio, bg_clients_per_zone,
fill_timeout, bucket_prefix.
"""

import time

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from utility.log import Log

from tests.rgw.scale import utils

log = Log(__name__)


def _ensure_s3_user(ctx_ops, uid, access_key, secret_key):
    """Create the campaign S3 user with fixed keys (idempotent)."""
    try:
        utils.rgw_admin(ctx_ops, f"user info --uid={uid}")
        return
    except CommandFailed:
        pass
    utils.rgw_admin(
        ctx_ops,
        f"user create --uid={uid} --display-name={uid} "
        f"--access-key={access_key} --secret={secret_key} "
        f"--email={uid}@cephci.test",
    )


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]
    admin = utils.get_admin_node(cluster)

    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    haproxy_port = config.get("haproxy_port", 5000)
    uid = config.get("uid", "rgwscale")
    access_key = config.get("access_key", "RGWSCALECAMPAINKEY1")
    secret_key = config.get("secret_key", "rgwScaleCampaignSecretValue001")
    fill_target = config.get("fill_target_percent", 10)
    size_range = config.get(
        "object_size_range", [64 * 1024, 16 * 1024 * 1024]
    )
    read_ratio = config.get("read_ratio", 0.7)
    bg_per_zone = config.get("bg_clients_per_zone", 5)
    fill_timeout = config.get("fill_timeout", 86400)
    bucket_prefix = config.get("bucket_prefix", "rgwscale-fill")

    all_clients = []
    for zone in zones:
        zone_clients = utils.nodes_in_zone(cluster, zone, role="client")
        if not zone_clients:
            raise RuntimeError(f"no clients in zone {zone}")
        all_clients.extend((zone, c) for c in zone_clients)
    log.info(f"{len(all_clients)} clients across {len(zones)} zones")

    # ---- 1. prepare -------------------------------------------------------
    _ensure_s3_user(admin, uid, access_key, secret_key)

    def _prepare(item):
        zone, node = item
        node.exec_command(
            sudo=True,
            cmd=(
                "python3 -c 'import boto3' 2>/dev/null || "
                "dnf install -y python3-boto3 >/dev/null 2>&1 || "
                "pip3 install --user boto3 >/dev/null 2>&1 || true"
            ),
            timeout=900,
            check_ec=False,
        )
        out, _ = node.exec_command(
            sudo=True,
            cmd="python3 -c 'import boto3; print(1)'",
            check_ec=False,
            timeout=120,
        )
        if "1" not in utils._read(out):
            return RuntimeError(f"boto3 unavailable on {node.hostname}")
        return None

    failures = [r for _, r in utils.run_on_nodes(all_clients, _prepare) if r]
    if failures:
        log.error(f"client preparation failures: {failures}")
        return 1

    # ---- 2. fill ----------------------------------------------------------
    total_bytes, used_before = utils.cluster_capacity_bytes(admin)
    if not total_bytes:
        raise RuntimeError("could not read cluster capacity via ceph df")
    target_used = used_before + total_bytes * fill_target / 100.0
    per_worker = int(
        (target_used - used_before) / max(len(all_clients), 1)
    )
    log.info(
        f"fill target: {fill_target}% of {total_bytes / 2**40:.1f} TiB raw "
        f"-> {per_worker / 2**30:.1f} GiB per worker "
        f"({len(all_clients)} workers)"
    )

    for zone, node in all_clients:
        endpoint = utils.haproxy_endpoint_for_zone(cluster, zone, haproxy_port)
        cfg = {
            "mode": "fill",
            "mode_file": utils.worker_paths(node)["mode"],
            "stats_file": utils.worker_paths(node)["stats"],
            "transport": "s3",
            "s3": {
                "endpoint": endpoint,
                "access_key": access_key,
                "secret_key": secret_key,
                "bucket": f"{bucket_prefix}-{node.hostname.split('.')[0]}",
            },
            "object_size_range": size_range,
            "fill_bytes_limit": per_worker,
            "read_ratio": read_ratio,
            "stats_interval": 10,
            "index_cap": 50000,
            "start_jitter_max": 30,
        }
        utils.start_worker(node, cfg)

    # controller: poll ceph df until the target (or timeout / worker limits)
    reached = False
    for waiter in WaitUntil(timeout=fill_timeout, interval=120):
        _, used = utils.cluster_capacity_bytes(admin)
        written = _sum_worker_stat(all_clients, "fill_bytes_written")
        if used >= target_used:
            reached = True
            break
        # all workers hit their per-worker limit -> done even if raw usage
        # differs from the estimate (replication/overhead)
        if _all_workers_capped(all_clients, per_worker):
            reached = True
            break
        log.info(
            f"fill progress: {used / 2**40:.2f} / "
            f"{target_used / 2**40:.2f} TiB raw "
            f"({written / 2**40:.2f} TiB written by workers)"
        )
    _, used_after = utils.cluster_capacity_bytes(admin)
    if not reached and waiter.expired:
        log.error(f"fill did not reach {fill_target}% within {fill_timeout}s")
        return 1
    log.info(
        f"fill {'reached target' if reached else 'TIMED OUT'}: "
        f"{(used_after - used_before) / 2**40:.2f} TiB raw added "
        f"({(used_after - used_before) / total_bytes * 100:.1f}% of capacity)"
    )

    # ---- 3. background 70/30 subset; others idle for scenarios ------------
    bg_clients = []
    for zone in zones:
        zone_clients = utils.nodes_in_zone(cluster, zone, role="client")
        for node in zone_clients[:bg_per_zone]:
            bg_clients.append((zone, node))
    for zone, node in bg_clients:
        utils.set_worker_mode(node, "steady")
    log.info(
        f"{len(bg_clients)} background IO clients at "
        f"{read_ratio * 100:.0f}% read / {(1 - read_ratio) * 100:.0f}% write "
        f"({bg_per_zone} per zone); "
        f"{len(all_clients) - len(bg_clients)} clients free for scenarios"
    )

    # let the steady mix spin up and confirm it is producing IO
    time.sleep(60)
    ok = all(utils.worker_alive(node) for _, node in bg_clients)
    if not ok:
        log.error("some background workers died after switching to steady")
        return 1
    stats = _summarize(all_clients)
    log.info(f"worker stats after steady spin-up: {stats}")
    return 0


def _sum_worker_stat(items, key):
    total = 0
    for _, node in items:
        stats = utils.read_worker_stats(node)
        total += int(stats.get(key, 0) or 0)
    return total


def _all_workers_capped(items, per_worker):
    for _, node in items:
        stats = utils.read_worker_stats(node)
        if int(stats.get("fill_bytes_written", 0) or 0) < per_worker:
            return False
    return True


def _summarize(items):
    summary = {
        "workers": len(items),
        "alive": 0,
        "fill_bytes_written": 0,
        "steady_ops_read": 0,
        "steady_ops_write": 0,
        "errors": 0,
    }
    for _, node in items:
        stats = utils.read_worker_stats(node)
        if utils.worker_alive(node):
            summary["alive"] += 1
        for key in summary:
            if key != "alive" and key != "workers":
                summary[key] += int(stats.get(key, 0) or 0)
    return summary
