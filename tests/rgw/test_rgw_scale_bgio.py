"""Background IO control for the scaled RGW campaign.

Actions over the client IO workers started by test_rgw_scale_fill.py:

    stats - report per-zone and total worker stats (fill bytes, steady
            read/write ops, errors, liveness); no state change
    stop  - stop every worker cleanly (mode-file "stop") and report the
            final totals; used as the last suite step ("till testing is
            completed")

Config keys: action (stats | stop), zones, stop_timeout.
"""

from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]

    action = config.get("action", "stats")
    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    stop_timeout = config.get("stop_timeout", 300)

    items = []
    for zone in zones:
        for node in utils.nodes_in_zone(cluster, zone, role="client"):
            items.append((zone, node))
    if not items:
        log.error("no clients found for the requested zones")
        return 1

    if action == "stop":

        def _stop(item):
            zone, node = item
            return utils.stop_worker(node, timeout=stop_timeout)

        results = utils.run_on_nodes(items, _stop, max_workers=16)
        for (zone, node), stats in results:
            if isinstance(stats, Exception):
                log.error(f"stop failed on {node.hostname}: {stats}")
        log.info("all background IO workers stopped")

    totals = {
        "workers": len(items),
        "alive": 0,
        "fill_bytes_written": 0,
        "fill_ops_write": 0,
        "steady_ops_read": 0,
        "steady_ops_write": 0,
        "steady_bytes_read": 0,
        "steady_bytes_written": 0,
        "errors": 0,
    }
    per_zone = {}
    for zone, node in items:
        stats = utils.read_worker_stats(node)
        alive = utils.worker_alive(node)
        if alive:
            totals["alive"] += 1
        zone_totals = per_zone.setdefault(
            zone,
            {
                "workers": 0,
                "alive": 0,
                "errors": 0,
                "steady_ops_read": 0,
                "steady_ops_write": 0,
            },
        )
        zone_totals["workers"] += 1
        if alive:
            zone_totals["alive"] += 1
        for key in (
            "fill_bytes_written",
            "fill_ops_write",
            "steady_ops_read",
            "steady_ops_write",
            "steady_bytes_read",
            "steady_bytes_written",
            "errors",
        ):
            value = int(stats.get(key, 0) or 0)
            totals[key] += value
            if key in zone_totals:
                zone_totals[key] += value

    log.info(f"background IO totals: {totals}")
    for zone, zone_totals in sorted(per_zone.items()):
        log.info(f"  {zone}: {zone_totals}")

    if action == "stop":
        if totals["alive"]:
            log.error(f"{totals['alive']} workers still alive after stop")
            return 1
    return 0
