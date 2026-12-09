"""
Test module to verify Non-Resilient PG autoscaler behaviour with overlapping
CRUSH roots.

Covers functional and negative scenarios for non-resilient (size=1) pools
sharing OSDs with standard replicated pools across overlapping CRUSH roots.

Uses existing cephci RADOS helpers only; CRUSH hierarchy is composed via
shell patterns already used in replica-1 / stretch workflows.
"""

import time

from ceph.ceph_admin import CephAdmin
from ceph.rados import utils
from ceph.rados.core_workflows import RadosOrchestrator
from ceph.rados.mgr_workflows import MgrWorkflows
from ceph.rados.pool_workflows import PoolFunctions
from ceph.rados.utils import get_cluster_timestamp
from tests.rados.monitor_configurations import MonConfigMethods
from utility.log import Log

log = Log(__name__)

SKIP_OVERLAP_MSG = "skipping scaling due to overlapping roots"
DEFAULT_ROOT = "default"
CUSTOM_ROOT = "custom-root"
CUSTOM_ROOT_2 = "custom-root-2"
CUSTOM_ROOT_3 = "custom-root-3"
RULE_REPLICATED = "overlap_replicated"
RULE_SINGLE = "overlap_single"
RULE_SINGLE_2 = "overlap_single_2"
RULE_SINGLE_3 = "overlap_single_3"


def _is_power_of_two(value):
    """Return True if value is a positive power of two."""
    try:
        value = int(value)
    except (TypeError, ValueError):
        return False
    return value > 0 and (value & (value - 1)) == 0


def _shell(cephadm, cmd):
    """Execute a cephadm shell command and return (out, err)."""
    log.debug(f"Executing: {cmd}")
    return cephadm.shell([cmd])


def setup_custom_root(cephadm, rados_obj, root_name, osd_ids=None):
    """
    Create a custom CRUSH root and link selected OSDs under it so they
    remain under the default hierarchy as well (overlapping roots).

    OSDs are linked directly under the custom root for precise membership
    control (needed by asymmetric overlap scenarios). Pair with a crush
    rule that uses failure-domain type 'osd' for single-replica pools.

    Args:
        cephadm: CephAdmin object
        rados_obj: RadosOrchestrator object
        root_name: name of the custom root bucket
        osd_ids: optional list of OSD ids to link; defaults to all up OSDs
    Returns:
        list of linked OSD ids
    """
    if osd_ids is None:
        osd_ids = rados_obj.get_osd_list(status="up")

    try:
        _shell(cephadm, f"ceph osd crush add-bucket {root_name} root")
    except Exception as err:
        log.warning(f"add-bucket {root_name} (may already exist): {err}")

    for osd_id in osd_ids:
        _shell(cephadm, f"ceph osd crush link osd.{osd_id} root={root_name}")

    tree_out, _ = _shell(cephadm, "ceph osd tree")
    log.info(f"CRUSH tree after linking OSDs under {root_name}:\n{tree_out}")
    return list(osd_ids)


def create_root_crush_rule(cephadm, rule_name, root_name, failure_domain="host"):
    """
    Create a replicated crush rule taking the given root using existing CLI.

    Args:
        cephadm: CephAdmin object
        rule_name: crush rule name
        root_name: root bucket name for step take
        failure_domain: chooseleaf type (default: host)
    """
    cmd = (
        f"ceph osd crush rule create-replicated "
        f"{rule_name} {root_name} {failure_domain}"
    )
    try:
        _shell(cephadm, cmd)
    except Exception as err:
        # Rule may already exist from a prior incomplete cleanup; dump to confirm
        log.warning(f"create-replicated {rule_name} warning: {err}")
    dump, _ = _shell(cephadm, f"ceph osd crush rule dump {rule_name}")
    log.info(f"Crush rule {rule_name}:\n{dump}")


def enable_pool_size_one(mon_obj):
    """Allow creation of size=1 pools."""
    assert mon_obj.set_config(
        section="mon", name="mon_allow_pool_size_one", value=True
    ), "Failed to set mon_allow_pool_size_one"


def create_pool_on_rule(
    cephadm,
    rados_obj,
    pool_name,
    crush_rule,
    size=3,
    pg_num=16,
    pg_autoscale_mode="on",
    target_size_ratio=None,
    disable_pg_autoscale=False,
):
    """
    Create a pool mapped to a crush rule and configure size / autoscaler.

    Size=1 requires --yes-i-really-mean-it (same pattern as test_replica1.py).
    """
    pool_cfg = {
        "pool_name": pool_name,
        "pg_num": pg_num,
        "crush_rule": crush_rule,
    }
    if disable_pg_autoscale or pg_autoscale_mode == "off":
        pool_cfg["disable_pg_autoscale"] = True

    assert rados_obj.create_pool(**pool_cfg), f"Failed to create pool {pool_name}"

    if size == 1:
        out, _ = _shell(
            cephadm,
            f"ceph osd pool set {pool_name} size 1 --yes-i-really-mean-it",
        )
        log.info(out)
        rados_obj.set_pool_property(pool=pool_name, props="min_size", value=1)
    else:
        assert rados_obj.set_pool_property(
            pool=pool_name, props="size", value=size
        ), f"Failed to set size={size} on {pool_name}"

    if not disable_pg_autoscale:
        assert rados_obj.set_pool_property(
            pool=pool_name, props="pg_autoscale_mode", value=pg_autoscale_mode
        ), f"Failed to set pg_autoscale_mode={pg_autoscale_mode} on {pool_name}"

    if target_size_ratio is not None:
        assert rados_obj.autoscaler_pool_settings(
            pool_name=pool_name, target_size_ratio=target_size_ratio
        ), f"Failed to set target_size_ratio on {pool_name}"

    details = rados_obj.get_pool_details(pool=pool_name)
    log.info(f"Pool {pool_name} details: {details}")
    return pool_name


def configure_baseline_autoscaler(rados_obj, mon_obj, target_pg_per_osd=100):
    """Confirm / set baseline autoscaler parameters used by the test strategy."""
    assert rados_obj.configure_pg_autoscaler(
        default_mode="on", mon_target_pg_per_osd=target_pg_per_osd
    ), "Failed to configure PG autoscaler baseline"

    # Ensure noautoscale is not set (same pattern as test_pg_autoscale_flag.py)
    try:
        rados_obj.client.exec_command(cmd="ceph osd pool unset noautoscale", sudo=True)
    except Exception as err:
        log.debug(f"unset noautoscale (may already be unset): {err}")

    mon_obj.set_config(
        section="global",
        name="mon_pg_warn_max_per_osd",
        value="300",
    )
    time.sleep(5)

    target = mon_obj.get_config(section="global", param="mon_target_pg_per_osd")
    warn_max = mon_obj.get_config(section="global", param="mon_pg_warn_max_per_osd")
    default_mode = mon_obj.get_config(
        section="global", param="osd_pool_default_pg_autoscale_mode"
    )
    log.info(
        f"Baseline autoscaler params -> mon_target_pg_per_osd={target}, "
        f"mon_pg_warn_max_per_osd={warn_max}, "
        f"osd_pool_default_pg_autoscale_mode={default_mode}"
    )


def get_autoscale_status(rados_obj, pool_name=None):
    """Fetch autoscale-status via existing helper."""
    status = rados_obj.get_pg_autoscale_status(pool_name=pool_name)
    log.info(f"autoscale-status for {pool_name or 'all pools'}: {status}")
    return status


def verify_no_overlap_skip(rados_obj, mgr_obj, start_time):
    """
    Verify autoscaler did not abort due to overlapping roots.
    Checks both autoscale-status execution and active MGR journal logs.
    """
    # Command must succeed and return recommendations
    status = get_autoscale_status(rados_obj)
    if status is None:
        raise Exception("ceph osd pool autoscale-status returned empty/None")

    # Pretty-print path (same command used in test_pg_autoscale_flag.py)
    out, _ = rados_obj.client.exec_command(
        cmd="ceph osd pool autoscale-status", sudo=True, pretty_print=True
    )
    if SKIP_OVERLAP_MSG.lower() in str(out).lower():
        raise Exception(f"autoscale-status reported overlapping-root skip: {out}")

    end_time = get_cluster_timestamp(rados_obj.node)
    active_mgr = mgr_obj.get_active_mgr()
    try:
        mgr_logs = rados_obj.get_journalctl_log(
            start_time=start_time,
            end_time=end_time,
            daemon_type="mgr",
            daemon_id=active_mgr,
        )
        if SKIP_OVERLAP_MSG.lower() in mgr_logs.lower():
            raise Exception(
                f"MGR logs contain '{SKIP_OVERLAP_MSG}'. Overlapping roots "
                f"still cause autoscaler abort."
            )
        log.info("No 'skipping scaling due to overlapping roots' message in MGR logs")
    except Exception as err:
        # If journalctl collection fails, do not mask the overlap skip case;
        # re-raise only when the skip string was found above. For missing logs,
        # log and continue with status-based verification.
        if SKIP_OVERLAP_MSG.lower() in str(err).lower():
            raise
        log.warning(f"Unable to fully inspect MGR logs: {err}")

    return status


def verify_pool_has_pg_recommendation(rados_obj, pool_name):
    """Ensure NEW / target PG recommendations exist for the pool."""
    status = get_autoscale_status(rados_obj, pool_name=pool_name)
    if not status:
        raise Exception(f"No autoscale-status entry for pool {pool_name}")
    for key in ("pg_num_final", "pg_num_target"):
        if key in status and status[key] is not None:
            log.info(f"{pool_name}: {key}={status[key]}")
            return status
    raise Exception(
        f"Pool {pool_name} has no pg_num_final/pg_num_target recommendation: {status}"
    )


def verify_power_of_two_recommendation(rados_obj, pool_name):
    """Verify recommended PG count snaps to a valid power-of-two."""
    status = verify_pool_has_pg_recommendation(rados_obj, pool_name)
    final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
    if not _is_power_of_two(final_pg):
        raise Exception(
            f"Pool {pool_name} recommended PG count {final_pg} is not power-of-two"
        )
    log.info(f"{pool_name}: recommended PG {final_pg} is power-of-two")
    return final_pg


def estimate_root_pg_budget(num_osds, target_pg_per_osd, num_roots):
    """Expected per-root PG capacity when all OSDs are shared across roots."""
    return (num_osds * target_pg_per_osd) / float(num_roots)


def cleanup_pools(rados_obj, pools):
    """Delete test pools if present."""
    for pool in pools:
        try:
            if pool in rados_obj.list_pools():
                rados_obj.delete_pool(pool=pool)
                log.info(f"Deleted pool {pool}")
        except Exception as err:
            log.warning(f"Pool cleanup failed for {pool}: {err}")


def cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=None):
    """
    Best-effort cleanup of custom crush rules/roots created by the test.
    Does not modify the default root hierarchy beyond unlinking.
    """
    for rule in rules:
        try:
            _shell(cephadm, f"ceph osd crush rule rm {rule}")
        except Exception as err:
            log.warning(f"Unable to remove crush rule {rule}: {err}")

    if linked_osds:
        for root in roots:
            for osd_id in linked_osds:
                try:
                    _shell(
                        cephadm,
                        f"ceph osd crush unlink osd.{osd_id} root={root}",
                    )
                except Exception:
                    pass

    for root in roots:
        try:
            _shell(cephadm, f"ceph osd crush rm {root}")
        except Exception as err:
            log.warning(f"Unable to remove crush root {root}: {err}")


def setup_dual_root_env(
    cephadm,
    rados_obj,
    mon_obj,
    custom_root=CUSTOM_ROOT,
    replicated_rule=RULE_REPLICATED,
    single_rule=RULE_SINGLE,
    osd_ids=None,
    target_pg_per_osd=100,
):
    """
    Baseline dual-root environment:
      - default root + custom root sharing OSDs
      - replicated crush rule on default (failure-domain host)
      - single-replica crush rule on custom root (failure-domain osd)
    """
    enable_pool_size_one(mon_obj)
    configure_baseline_autoscaler(
        rados_obj, mon_obj, target_pg_per_osd=target_pg_per_osd
    )
    linked = setup_custom_root(
        cephadm, rados_obj, root_name=custom_root, osd_ids=osd_ids
    )
    create_root_crush_rule(
        cephadm, replicated_rule, DEFAULT_ROOT, failure_domain="host"
    )
    create_root_crush_rule(cephadm, single_rule, custom_root, failure_domain="osd")
    return linked


# ---------------------------------------------------------------------------
# Functional test cases
# ---------------------------------------------------------------------------


def tc_01_overlapping_root_execution(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-01: Overlapping Root Autoscaling Execution
    Autoscaler calculates PG distribution without aborting; no skip warning.
    """
    log.info("=== TC-01: Overlapping Root Autoscaling Execution ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                pool_name=config.get("pool_replicated", "pool_replicated"),
                crush_rule=RULE_REPLICATED,
                size=3,
                pg_autoscale_mode="on",
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                pool_name=config.get("pool_single", "pool_single"),
                crush_rule=RULE_SINGLE,
                size=1,
                pg_autoscale_mode="on",
                target_size_ratio=1.0,
            )
        )

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)
        for pool in pools:
            verify_pool_has_pg_recommendation(rados_obj, pool)

        # Distinct crush roots expected for the two pools
        root_ids = {
            pool: PoolFunctions(node=cephadm).get_pg_autoscaler_value(
                pool, "crush_root_id"
            )
            for pool in pools
        }
        log.info(f"crush_root_id map: {root_ids}")
        if len(set(root_ids.values())) < 2:
            raise Exception(
                f"Expected distinct crush_root_id values for overlapping roots, got {root_ids}"
            )
        log.info("TC-01 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_02_fractional_pg_budget(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-02: Fractional PG Budget Partitioning
    Shared OSD budget divided across 2 roots (~50 PGs/OSD/root when target=100).
    """
    log.info("=== TC-02: Fractional PG Budget Partitioning ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    target = int(config.get("mon_target_pg_per_osd", 100))
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        osd_list = rados_obj.get_osd_list(status="up")
        # Prefer 6 shared OSDs when available
        selected = osd_list[: min(6, len(osd_list))]
        linked = setup_dual_root_env(
            cephadm,
            rados_obj,
            mon_obj,
            osd_ids=selected,
            target_pg_per_osd=target,
        )

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "frac_pool_replicated",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "frac_pool_single",
                RULE_SINGLE,
                size=1,
                target_size_ratio=1.0,
            )
        )
        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        expected_per_root = estimate_root_pg_budget(len(selected), target, 2)
        log.info(
            f"Expected ~{expected_per_root} PGs capacity per root "
            f"({target}/2 per OSD across {len(selected)} OSDs)"
        )

        pool_obj = PoolFunctions(node=cephadm)
        totals = {}
        for pool in pools:
            status = verify_pool_has_pg_recommendation(rados_obj, pool)
            verify_power_of_two_recommendation(rados_obj, pool)
            root_id = pool_obj.get_pg_autoscaler_value(pool, "crush_root_id")
            size = rados_obj.get_pool_property(pool=pool, props="size")["size"]
            final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
            raw_pgs = final_pg * int(size)
            totals.setdefault(root_id, 0)
            totals[root_id] += raw_pgs
            log.info(
                f"{pool}: root={root_id}, pg_final={final_pg}, size={size}, raw_pgs={raw_pgs}"
            )

        # Total active PGs per OSD should remain within the global target threshold
        total_raw = sum(totals.values())
        per_osd = total_raw / float(len(selected))
        log.info(f"Approx total raw PGs/OSD across roots: {per_osd} (target={target})")
        # Allow headroom for other system pools; fail only on clear overshoot
        if per_osd > target * 1.5:
            raise Exception(
                f"Total PGs/OSD {per_osd} significantly exceeds target {target}"
            )
        log.info("TC-02 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_03_multi_pool_proportional(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-03: Multi-Pool Proportional Allocation per Root
    Knapsack optimizer distributes PGs fairly within custom root (2:1:1).
    """
    log.info("=== TC-03: Multi-Pool Proportional Allocation per Root ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "default_rep_pool",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=1.0,
            )
        )
        ratio_map = {
            "sr_pool1": 0.5,
            "sr_pool2": 0.25,
            "sr_pool3": 0.25,
        }
        for name, ratio in ratio_map.items():
            pools.append(
                create_pool_on_rule(
                    cephadm,
                    rados_obj,
                    name,
                    RULE_SINGLE,
                    size=1,
                    target_size_ratio=ratio,
                )
            )

        time.sleep(45)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        finals = {}
        for name in ratio_map:
            finals[name] = verify_power_of_two_recommendation(rados_obj, name)

        # Relative ordering should favour the 0.5 ratio pool
        if not (finals["sr_pool1"] >= finals["sr_pool2"]):
            raise Exception(f"Expected sr_pool1 PGs >= sr_pool2 PGs, got {finals}")
        if not (finals["sr_pool1"] >= finals["sr_pool3"]):
            raise Exception(f"Expected sr_pool1 PGs >= sr_pool3 PGs, got {finals}")

        # Default root pool should still receive a recommendation (not starved)
        verify_pool_has_pg_recommendation(rados_obj, "default_rep_pool")
        log.info(f"Custom-root PG finals (expect ~2:1:1): {finals}")
        log.info("TC-03 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_04_static_pool_prededuction(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-04: Static Pool Pre-Deduction in Overlapping Root
    Fixed PGs of autoscale=off pools are pre-subtracted from the root budget.
    """
    log.info("=== TC-04: Static Pool Pre-Deduction in Overlapping Root ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    static_pg = int(config.get("static_pg_num", 64))
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "static_sr_pool",
                RULE_SINGLE,
                size=1,
                pg_num=static_pg,
                pg_autoscale_mode="off",
                disable_pg_autoscale=True,
            )
        )
        # Ensure fixed pg_num remains
        rados_obj.set_pool_property(
            pool="static_sr_pool", props="pg_num", value=static_pg
        )
        rados_obj.set_pool_property(
            pool="static_sr_pool", props="pgp_num", value=static_pg
        )

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "dynamic_sr_pool",
                RULE_SINGLE,
                size=1,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "dynamic_rep_pool",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=1.0,
            )
        )

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        static_status = get_autoscale_status(rados_obj, pool_name="static_sr_pool")
        if static_status and static_status.get("pg_autoscale_mode") not in (
            "off",
            False,
        ):
            # mode may be string 'off'
            if str(static_status.get("pg_autoscale_mode")).lower() != "off":
                raise Exception(
                    f"static_sr_pool autoscale mode expected off, got {static_status}"
                )

        dyn = verify_pool_has_pg_recommendation(rados_obj, "dynamic_sr_pool")
        dyn_pg = int(dyn.get("pg_num_final", dyn.get("pg_num_target")))
        log.info(
            f"Static pool reserved {static_pg} PGs; dynamic custom-root "
            f"recommendation={dyn_pg}"
        )
        verify_pool_has_pg_recommendation(rados_obj, "dynamic_rep_pool")
        log.info("TC-04 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_05_data_ingestion_scaling(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-05: Data Ingestion & Autonomous Scaling under Load
    Concurrent writes into size=1 and size=3 pools; observe PG split / HEALTH_OK.
    """
    log.info("=== TC-05: Data Ingestion & Autonomous Scaling under Load ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)

        rep_pool = create_pool_on_rule(
            cephadm,
            rados_obj,
            "io_rep_pool",
            RULE_REPLICATED,
            size=3,
            pg_num=8,
            target_size_ratio=1.0,
        )
        sr_pool = create_pool_on_rule(
            cephadm,
            rados_obj,
            "io_sr_pool",
            RULE_SINGLE,
            size=1,
            pg_num=8,
            target_size_ratio=1.0,
        )
        pools.extend([rep_pool, sr_pool])

        init_rep = rados_obj.get_pool_property(pool=rep_pool, props="pg_num")["pg_num"]
        init_sr = rados_obj.get_pool_property(pool=sr_pool, props="pg_num")["pg_num"]
        log.info(f"Initial pg_num -> {rep_pool}:{init_rep}, {sr_pool}:{init_sr}")

        duration = int(config.get("rados_write_duration", 120))
        byte_size = config.get("byte_size", "1M")
        assert rados_obj.bench_write(
            pool_name=rep_pool,
            rados_write_duration=duration,
            byte_size=byte_size,
            background=True,
            verify_stats=False,
        )
        assert rados_obj.bench_write(
            pool_name=sr_pool,
            rados_write_duration=duration,
            byte_size=byte_size,
            background=True,
            verify_stats=False,
        )

        # Allow autoscaler evaluation / possible splits
        wait_secs = int(config.get("scale_wait_sec", 180))
        log.info(f"Waiting {wait_secs}s for autonomous PG scaling under load")
        time.sleep(wait_secs)

        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)
        for pool in pools:
            verify_pool_has_pg_recommendation(rados_obj, pool)

        # Wait for recovery / clean PGs
        assert rados_obj.wait_for_clean_pg_sets(
            timeout=int(config.get("clean_timeout", 3600)),
            sleep_interval=60,
        ), "Cluster PGs did not reach active+clean after scaling under load"

        health, _ = _shell(cephadm, "ceph health")
        log.info(f"Cluster health after scaling: {health}")
        log.info("TC-05 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_06_multi_root_overlap(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-06: Multi-Root Overlap (3+ Roots)
    Budget partitioned by 3 (~33 PGs/OSD/root when target=100).
    """
    log.info("=== TC-06: Multi-Root Overlap (3+ Roots) ===")
    pools = []
    roots = [CUSTOM_ROOT, CUSTOM_ROOT_2]
    rules = [RULE_REPLICATED, RULE_SINGLE, RULE_SINGLE_2]
    linked = []
    target = int(config.get("mon_target_pg_per_osd", 100))
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        enable_pool_size_one(mon_obj)
        configure_baseline_autoscaler(rados_obj, mon_obj, target_pg_per_osd=target)
        osd_list = rados_obj.get_osd_list(status="up")
        linked = list(osd_list)

        for root in roots:
            setup_custom_root(cephadm, rados_obj, root_name=root, osd_ids=osd_list)

        create_root_crush_rule(
            cephadm, RULE_REPLICATED, DEFAULT_ROOT, failure_domain="host"
        )
        create_root_crush_rule(cephadm, RULE_SINGLE, CUSTOM_ROOT, failure_domain="osd")
        create_root_crush_rule(
            cephadm, RULE_SINGLE_2, CUSTOM_ROOT_2, failure_domain="osd"
        )

        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "mroot_rep",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "mroot_sr1",
                RULE_SINGLE,
                size=1,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "mroot_sr2",
                RULE_SINGLE_2,
                size=1,
                target_size_ratio=1.0,
            )
        )

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        pool_obj = PoolFunctions(node=cephadm)
        root_ids = set()
        total_raw = 0
        for pool in pools:
            status = verify_pool_has_pg_recommendation(rados_obj, pool)
            root_ids.add(pool_obj.get_pg_autoscaler_value(pool, "crush_root_id"))
            size = rados_obj.get_pool_property(pool=pool, props="size")["size"]
            final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
            total_raw += final_pg * int(size)

        if len(root_ids) < 3:
            raise Exception(f"Expected 3 distinct crush roots, found {root_ids}")

        expected = estimate_root_pg_budget(len(osd_list), target, 3)
        per_osd = total_raw / float(len(osd_list))
        log.info(
            f"3-root expected ~{expected} PGs/root capacity; "
            f"observed total raw PGs/OSD={per_osd} (target={target})"
        )
        if per_osd > target * 1.5:
            raise Exception(
                f"Sum of PGs across 3 roots exceeds global ceiling: {per_osd} > {target}"
            )
        log.info("TC-06 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


# ---------------------------------------------------------------------------
# Negative / edge-case scenarios
# ---------------------------------------------------------------------------


def tc_neg_01_dynamic_topology(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-NEG-01: Dynamic Topology Change Under Active Load
    Add OSDs to one root / remove one from the shared set while I/O runs.
    """
    log.info("=== TC-NEG-01: Dynamic Topology Change Under Active Load ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        osd_list = rados_obj.get_osd_list(status="up")
        if len(osd_list) < 4:
            raise Exception("Need at least 4 OSDs for dynamic topology test")

        # Start with a subset linked to custom root; keep some OSDs to add later
        initial = (
            osd_list[:-3]
            if len(osd_list) > 3
            else osd_list[: max(1, len(osd_list) - 1)]
        )
        to_add = [oid for oid in osd_list if oid not in initial][:3]
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj, osd_ids=initial)

        pools.append(
            create_pool_on_rule(cephadm, rados_obj, "topo_rep", RULE_REPLICATED, size=3)
        )
        pools.append(
            create_pool_on_rule(cephadm, rados_obj, "topo_sr", RULE_SINGLE, size=1)
        )

        assert rados_obj.bench_write(
            pool_name="topo_rep",
            rados_write_duration=90,
            byte_size="512KB",
            background=True,
            verify_stats=False,
        )
        assert rados_obj.bench_write(
            pool_name="topo_sr",
            rados_write_duration=90,
            byte_size="512KB",
            background=True,
            verify_stats=False,
        )
        time.sleep(20)

        # Add OSDs into the custom root (expand membership)
        for osd_id in to_add:
            _shell(cephadm, f"ceph osd crush link osd.{osd_id} root={CUSTOM_ROOT}")
            linked.append(osd_id)
            log.info(f"Linked osd.{osd_id} into {CUSTOM_ROOT}")

        # Remove one OSD from the shared custom-root set
        remove_osd = initial[0]
        _shell(cephadm, f"ceph osd crush unlink osd.{remove_osd} root={CUSTOM_ROOT}")
        log.info(f"Unlinked osd.{remove_osd} from {CUSTOM_ROOT}")

        # Also mark one OSD out/in to force CRUSH map evaluation
        utils.set_osd_out(cephadm.cluster, remove_osd)
        time.sleep(15)
        utils.set_osd_in(cephadm.cluster, osd_id=remove_osd)
        time.sleep(30)

        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)
        for pool in pools:
            status = verify_pool_has_pg_recommendation(rados_obj, pool)
            final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
            if final_pg < 0:
                raise Exception(f"Negative PG recommendation for {pool}: {final_pg}")
        log.info("TC-NEG-01 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_neg_02_asymmetric_overlap(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-NEG-02: Asymmetric Root Overlap
    Root A (all), Root B (subset), Root C (complementary subset).
    """
    log.info("=== TC-NEG-02: Asymmetric Root Overlap ===")
    pools = []
    roots = [CUSTOM_ROOT, CUSTOM_ROOT_2, CUSTOM_ROOT_3]
    rules = [RULE_REPLICATED, RULE_SINGLE, RULE_SINGLE_2, RULE_SINGLE_3]
    linked = []
    target = int(config.get("mon_target_pg_per_osd", 100))
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        osd_list = sorted(rados_obj.get_osd_list(status="up"))
        if len(osd_list) < 6:
            log.warning(
                f"Only {len(osd_list)} OSDs available; asymmetric test will use available set"
            )
        mid = max(1, len(osd_list) // 2)
        root_a = osd_list
        root_b = osd_list[:mid]
        root_c = osd_list[mid:]

        enable_pool_size_one(mon_obj)
        configure_baseline_autoscaler(rados_obj, mon_obj, target_pg_per_osd=target)

        setup_custom_root(cephadm, rados_obj, CUSTOM_ROOT, osd_ids=root_a)
        setup_custom_root(cephadm, rados_obj, CUSTOM_ROOT_2, osd_ids=root_b)
        setup_custom_root(cephadm, rados_obj, CUSTOM_ROOT_3, osd_ids=root_c)
        linked = list(root_a)

        create_root_crush_rule(
            cephadm, RULE_REPLICATED, DEFAULT_ROOT, failure_domain="host"
        )
        create_root_crush_rule(cephadm, RULE_SINGLE, CUSTOM_ROOT, failure_domain="osd")
        create_root_crush_rule(
            cephadm, RULE_SINGLE_2, CUSTOM_ROOT_2, failure_domain="osd"
        )
        create_root_crush_rule(
            cephadm, RULE_SINGLE_3, CUSTOM_ROOT_3, failure_domain="osd"
        )

        pools.append(
            create_pool_on_rule(
                cephadm, rados_obj, "asym_a", RULE_SINGLE, size=1, target_size_ratio=1.0
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "asym_b",
                RULE_SINGLE_2,
                size=1,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "asym_c",
                RULE_SINGLE_3,
                size=1,
                target_size_ratio=1.0,
            )
        )
        # Also a default-root replicated pool overlapping all OSDs
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "asym_default",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=1.0,
            )
        )

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        # Constrained OSDs in root_b membership must not clearly explode past target
        total_raw = 0
        for pool in pools:
            status = verify_pool_has_pg_recommendation(rados_obj, pool)
            size = rados_obj.get_pool_property(pool=pool, props="size")["size"]
            final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
            total_raw += final_pg * int(size)

        # OSDs in the densest overlap (root_a ∩ root_b) should still be bounded
        constrained = root_b
        # Rough ceiling: each constrained OSD participates in >=2 roots
        per_constrained = total_raw / float(max(len(constrained), 1))
        log.info(
            f"Asymmetric constrained OSDs {constrained}: approx raw PGs/OSD={per_constrained}"
        )
        if per_constrained > target * 2:
            raise Exception(
                f"Constrained OSDs appear over-allocated: {per_constrained} vs target {target}"
            )
        log.info("TC-NEG-02 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_neg_03_oversubscribed_ratios(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-NEG-03: Over-Subscribed Target Ratios Across Overlapping Roots
    Ratios sum > 1.0 per root; MGR normalizes within each partition.
    """
    log.info(
        "=== TC-NEG-03: Over-Subscribed Target Ratios Across Overlapping Roots ==="
    )
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)

        # Root A (default) ratios sum to 1.5
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "over_a1",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=0.9,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "over_a2",
                RULE_REPLICATED,
                size=3,
                target_size_ratio=0.6,
            )
        )
        # Root B (custom) ratios sum to 1.2
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "over_b1",
                RULE_SINGLE,
                size=1,
                target_size_ratio=0.7,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "over_b2",
                RULE_SINGLE,
                size=1,
                target_size_ratio=0.5,
            )
        )

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        pool_obj = PoolFunctions(node=cephadm)
        for pool in pools:
            status = verify_pool_has_pg_recommendation(rados_obj, pool)
            eff = status.get("effective_target_ratio")
            if eff is not None:
                log.info(f"{pool}: effective_target_ratio={eff}")
            # Ensure normalized / bounded recommendation
            final_pg = int(status.get("pg_num_final", status.get("pg_num_target")))
            if final_pg <= 0:
                raise Exception(f"Invalid PG recommendation for {pool}: {final_pg}")
            verify_power_of_two_recommendation(rados_obj, pool)
            _ = pool_obj.get_pg_autoscaler_value(pool, "crush_root_id")

        log.info("TC-NEG-03 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_neg_04_rapid_mode_toggling(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-NEG-04: Rapid Autoscale Mode Toggling on Shared Pools
    Toggle on -> off -> warn; verify MGR/autoscaler state stays consistent.
    """
    log.info("=== TC-NEG-04: Rapid Autoscale Mode Toggling on Shared Pools ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)
        pools.append(
            create_pool_on_rule(
                cephadm, rados_obj, "toggle_rep", RULE_REPLICATED, size=3
            )
        )
        pools.append(
            create_pool_on_rule(cephadm, rados_obj, "toggle_sr", RULE_SINGLE, size=1)
        )

        modes = ["on", "off", "warn", "on", "off", "warn", "on"]
        iterations = int(config.get("toggle_iterations", len(modes)))
        for idx in range(iterations):
            mode = modes[idx % len(modes)]
            for pool in pools:
                assert rados_obj.set_pool_property(
                    pool=pool, props="pg_autoscale_mode", value=mode
                ), f"Failed to set pg_autoscale_mode={mode} on {pool}"
            time.sleep(2)

        time.sleep(15)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        for pool in pools:
            status = get_autoscale_status(rados_obj, pool_name=pool)
            mode = str(status.get("pg_autoscale_mode")).lower()
            if mode != "on":
                raise Exception(
                    f"Expected final pg_autoscale_mode=on for {pool}, got {mode}"
                )
            # Stale/negative targets must not persist
            final_pg = status.get("pg_num_final", status.get("pg_num_target"))
            if final_pg is not None and int(final_pg) < 0:
                raise Exception(f"Stale/negative PG target for {pool}: {final_pg}")
        log.info("TC-NEG-04 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def tc_neg_05_mgr_failover(cephadm, rados_obj, mon_obj, mgr_obj, config):
    """
    TC-NEG-05: Active MGR Failover During Multi-Root Scaling
    Fail active MGR during scaling; standby must take over with stable targets.
    """
    log.info("=== TC-NEG-05: Active MGR Failover During Multi-Root Scaling ===")
    pools = []
    roots = [CUSTOM_ROOT]
    rules = [RULE_REPLICATED, RULE_SINGLE]
    linked = []
    start_time = get_cluster_timestamp(rados_obj.node)
    try:
        linked = setup_dual_root_env(cephadm, rados_obj, mon_obj)
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "failover_rep",
                RULE_REPLICATED,
                size=3,
                pg_num=8,
                target_size_ratio=1.0,
            )
        )
        pools.append(
            create_pool_on_rule(
                cephadm,
                rados_obj,
                "failover_sr",
                RULE_SINGLE,
                size=1,
                pg_num=8,
                target_size_ratio=1.0,
            )
        )

        # Heavy write to encourage PG split activity
        assert rados_obj.bench_write(
            pool_name="failover_rep",
            rados_write_duration=90,
            byte_size="1M",
            background=True,
            verify_stats=False,
        )
        assert rados_obj.bench_write(
            pool_name="failover_sr",
            rados_write_duration=90,
            byte_size="1M",
            background=True,
            verify_stats=False,
        )
        time.sleep(20)

        pre_targets = {
            pool: get_autoscale_status(rados_obj, pool_name=pool) for pool in pools
        }
        active_before = mgr_obj.get_active_mgr()
        log.info(f"Active MGR before fail: {active_before}")
        mgr_obj.set_mgr_fail()

        # Wait for standby takeover
        end_wait = time.time() + 180
        active_after = active_before
        while time.time() < end_wait:
            active_after = mgr_obj.get_active_mgr()
            if active_after and active_after != active_before:
                break
            time.sleep(5)
        log.info(f"Active MGR after fail: {active_after}")

        time.sleep(30)
        verify_no_overlap_skip(rados_obj, mgr_obj, start_time)

        for pool in pools:
            post = verify_pool_has_pg_recommendation(rados_obj, pool)
            pre = pre_targets.get(pool) or {}
            log.info(
                f"{pool}: pre_target={pre.get('pg_num_final')}, "
                f"post_target={post.get('pg_num_final')}"
            )
            final_pg = int(post.get("pg_num_final", post.get("pg_num_target")))
            if final_pg <= 0:
                raise Exception(
                    f"Orphaned/invalid PG target after MGR failover: {pool}"
                )

        # Ensure no crash dumped during failover window is checked by run() finally
        log.info("TC-NEG-05 passed")
    finally:
        cleanup_pools(rados_obj, pools)
        cleanup_crush_artifacts(cephadm, roots, rules, linked_osds=linked)


def run(ceph_cluster, **kw):
    """
    Entry point for overlapping CRUSH-root PG autoscaler scenarios.

    Independent scenarios are selected via config flags, e.g.:
      tc_01_overlapping_root_execution: true
      tc_02_fractional_pg_budget: true
      ...

    Returns:
        0 on pass, 1 on fail
    """
    log.info(run.__doc__)
    config = kw.get("config", {})
    cephadm = CephAdmin(cluster=ceph_cluster, **config)
    rados_obj = RadosOrchestrator(node=cephadm)
    mon_obj = MonConfigMethods(rados_obj=rados_obj)
    mgr_obj = MgrWorkflows(node=cephadm)

    scenarios = [
        ("tc_01_overlapping_root_execution", tc_01_overlapping_root_execution),
        ("tc_02_fractional_pg_budget", tc_02_fractional_pg_budget),
        ("tc_03_multi_pool_proportional", tc_03_multi_pool_proportional),
        ("tc_04_static_pool_prededuction", tc_04_static_pool_prededuction),
        ("tc_05_data_ingestion_scaling", tc_05_data_ingestion_scaling),
        ("tc_06_multi_root_overlap", tc_06_multi_root_overlap),
        ("tc_neg_01_dynamic_topology", tc_neg_01_dynamic_topology),
        ("tc_neg_02_asymmetric_overlap", tc_neg_02_asymmetric_overlap),
        ("tc_neg_03_oversubscribed_ratios", tc_neg_03_oversubscribed_ratios),
        ("tc_neg_04_rapid_mode_toggling", tc_neg_04_rapid_mode_toggling),
        ("tc_neg_05_mgr_failover", tc_neg_05_mgr_failover),
    ]

    selected = [(name, fn) for name, fn in scenarios if config.get(name)]
    if not selected:
        log.error(
            "No overlapping-root autoscaler scenario selected in config. "
            "Set one of: " + ", ".join(name for name, _ in scenarios)
        )
        return 1

    start_time = get_cluster_timestamp(rados_obj.node)
    log.debug(f"Test workflow started. Start time: {start_time}")
    try:
        osd_count = len(rados_obj.get_osd_list(status="up"))
        if osd_count < 3:
            raise Exception(
                f"Cluster has only {osd_count} up OSDs; need >= 3 for overlapping-root tests"
            )
        log.info(f"Running scenarios: {[name for name, _ in selected]}")
        for name, fn in selected:
            log.info(f"\n******** Starting scenario: {name} ********\n")
            fn(cephadm, rados_obj, mon_obj, mgr_obj, config)
            log.info(f"\n******** Completed scenario: {name} ********\n")
    except Exception as e:
        log.error(f"Failed with exception: {e.__doc__}")
        log.exception(e)
        rados_obj.log_cluster_health()
        return 1
    finally:
        log.info(
            "\n \n ************** Execution of finally block begins here *************** \n \n"
        )
        try:
            mon_obj.remove_config(
                section="global", name="osd_pool_default_pg_autoscale_mode"
            )
            mon_obj.remove_config(section="global", name="mon_target_pg_per_osd")
            mon_obj.remove_config(section="global", name="mon_pg_warn_max_per_osd")
            mon_obj.remove_config(section="mon", name="mon_allow_pool_size_one")
        except Exception as err:
            log.warning(f"Config cleanup warning: {err}")
        rados_obj.log_cluster_health()
        test_end_time = get_cluster_timestamp(rados_obj.node)
        log.debug(
            f"Test workflow completed. Start time: {start_time}, End time: {test_end_time}"
        )
        if rados_obj.check_crash_status(start_time=start_time, end_time=test_end_time):
            log.error("Test failed due to crash at the end of test")
            return 1
    return 0
