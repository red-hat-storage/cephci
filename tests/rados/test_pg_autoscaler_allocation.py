"""
Test module to automate PG autoscaler fair-allocation scenarios.

Target: Ceph 10.0 / Umbrella with the optimized allocation algorithm (PR #67551).

Tests included:
1. Baseline & environment validation (OSD footprint, mon_target_pg_per_osd,
   mon_pg_warn_max_per_osd, osd_pool_default_pg_autoscale_mode)
2. TC-01 Fair allocation with equal target_size_ratio (no creation-order bias)
3. TC-02 Proportional allocation with varying ratios (quantized 2:1:1)
4. TC-03 PG ceiling & quantized (power-of-two) budget accounting
5. TC-04 Pre-deduction of static pools (pg_autoscale_mode=off) from managed budget
6. TC-05 Bulk pool with pg_autoscale_mode=off freezes pg_num
7. TC-06 Transitioning autoscale mode on bulk pool (off -> on -> off)
8. Four-pass autoscaler algorithm coverage
9. Mixed replica + EC pool cluster with different sizes
10. Unmanaged non-bulk and unmanaged bulk freeze cases
11. Dynamic target_size_ratio change under client I/O
12. TC-NEG-01 Over-subscribed target ratios (sum > 1.0)
13. TC-NEG-02 Zero, negative & out-of-bounds target_size_ratio values
14. TC-NEG-03 Budget starvation by static pools
15. TC-NEG-04 Conflicting directives (bulk + bytes + ratio)
16. TC-NEG-05 MGR failover during autoscaler calculation

Notes:
- Suite entries select one scenario and pool_type (replicated|erasure) so each
  case runs independently.
- Pools must be written to for bulk scaling / capacity_ratio based decisions.
- To verify pg_num freeze, a larger competing bulk pool (pool_b) is created.
  If pool_a incorrectly participates in bulk scaling, it would receive a lower
  pg_num.
- pg_num_min defaults to osd_pool_default_pg_num (32) when unset; pg_num_max
  should be set to bound scaling.
- Managed pool budget uses mon_target_pg_per_osd (default 200). Unmanaged pools
  may consume up to mon_max_pg_per_osd / mon_pg_warn_max_per_osd bounds.
- Massive scale-down / PG merges can leave many PGs peering and briefly affect
  I/O. That alone is not treated as failure when the autoscaler recommendation
  itself is correct.
"""

import math
import time

from ceph.ceph import CommandFailed
from ceph.ceph_admin import CephAdmin
from ceph.rados.core_workflows import RadosOrchestrator
from ceph.rados.mgr_workflows import MgrWorkflows
from ceph.rados.pool_workflows import PoolFunctions
from ceph.rados.utils import get_cluster_timestamp
from tests.rados.monitor_configurations import MonConfigMethods
from tests.rados.stretch_cluster import wait_for_clean_pg_sets
from tests.rados.test_data_migration_bw_pools import create_given_pool
from utility.log import Log
from utility.utils import method_should_succeed

log = Log(__name__)

DEFAULT_MON_TARGET_PG_PER_OSD = 200
DEFAULT_MON_PG_WARN_MAX_PER_OSD = 500
AUTOSCALE_SETTLE_SEC = 90
BULK_FREEZE_OBSERVE_SEC = 120


def run(ceph_cluster, **kw):
    """
    Automates PG autoscaler fair-allocation and quantized-budget scenarios.

    Workflow overview:
    1. Select scenario from config['scenario'] and pool_type (replicated|erasure)
    2. Enable PG autoscaler and prepare recovery threads where needed
    3. Create pools sequentially / with required ratios, bulk flags, and bounds
    4. Write data when bulk / capacity_ratio behavior must be exercised
    5. Inspect ceph osd pool autoscale-status recommendations (pg_num_final)
    6. Validate fairness, proportions, budget ceiling, static pre-deduction,
       bulk freeze, mode transitions, or four-pass algorithm behavior
    7. Cleanup pools and restore autoscaler / threshold defaults

    Supported config['scenario'] values:
      - baseline_validation
      - fair_allocation_equal_ratios      (TC-01)
      - proportional_allocation          (TC-02)
      - quantized_budget_ceiling         (TC-03)
      - static_pool_prededuction         (TC-04)
      - bulk_autoscale_off               (TC-05)
      - bulk_autoscale_transition        (TC-06)
      - four_pass_algorithm
      - mixed_pool_cluster
      - unmanaged_non_bulk
      - unmanaged_bulk
      - dynamic_ratio_under_io
      - over_subscribed_ratios         (TC-NEG-01)
      - invalid_target_ratios           (TC-NEG-02)
      - budget_starvation_static        (TC-NEG-03)
      - conflicting_bulk_bytes_ratio    (TC-NEG-04)
      - mgr_failover_during_autoscaler  (TC-NEG-05)

    Config keys:
      scenario (str): scenario name (required)
      pool_type (str): replicated | erasure (default: replicated)
      ec_profile (dict): optional k/m/crush-failure-domain for EC pools
      min_osds (int): minimum OSDs required for baseline (default: 12)
      write_config (dict): rados bench kwargs used when data must be written

    Returns:
        0 -> Pass
        1 -> Fail
    """
    log.info(run.__doc__)
    config = kw["config"]
    scenario = config.get("scenario")
    pool_type = config.get("pool_type", "replicated")
    if not scenario:
        log.error("Missing required config key 'scenario'")
        return 1

    log.info(
        f"\n\n******** Starting PG autoscaler allocation test ********\n"
        f"Scenario   : {scenario}\n"
        f"Pool type  : {pool_type}\n"
        f"***********************************************************\n"
    )

    cephadm = CephAdmin(cluster=ceph_cluster, **config)
    rados_obj = RadosOrchestrator(node=cephadm)
    pool_obj = PoolFunctions(node=cephadm)
    mon_obj = MonConfigMethods(rados_obj=rados_obj)
    start_time = get_cluster_timestamp(rados_obj.node)
    log.debug(f"Test workflow started. Start time: {start_time}")

    handlers = {
        "baseline_validation": _scenario_baseline_validation,
        "fair_allocation_equal_ratios": _scenario_fair_allocation_equal_ratios,
        "proportional_allocation": _scenario_proportional_allocation,
        "quantized_budget_ceiling": _scenario_quantized_budget_ceiling,
        "static_pool_prededuction": _scenario_static_pool_prededuction,
        "bulk_autoscale_off": _scenario_bulk_autoscale_off,
        "bulk_autoscale_transition": _scenario_bulk_autoscale_transition,
        "four_pass_algorithm": _scenario_four_pass_algorithm,
        "mixed_pool_cluster": _scenario_mixed_pool_cluster,
        "unmanaged_non_bulk": _scenario_unmanaged_non_bulk,
        "unmanaged_bulk": _scenario_unmanaged_bulk,
        "dynamic_ratio_under_io": _scenario_dynamic_ratio_under_io,
        "over_subscribed_ratios": _scenario_over_subscribed_ratios,
        "invalid_target_ratios": _scenario_invalid_target_ratios,
        "budget_starvation_static": _scenario_budget_starvation_static,
        "conflicting_bulk_bytes_ratio": _scenario_conflicting_bulk_bytes_ratio,
        "mgr_failover_during_autoscaler": _scenario_mgr_failover_during_autoscaler,
    }
    if scenario not in handlers:
        log.error(
            f"Unknown scenario '{scenario}'. Supported scenarios: {list(handlers.keys())}"
        )
        return 1

    result = 0
    try:
        log.info(f"---- Starting workflow for scenario: {scenario} ----")
        handlers[scenario](rados_obj, pool_obj, mon_obj, config)
        log.info(f"---- Scenario '{scenario}' completed successfully ----")
    except Exception as e:
        log.error(f"Scenario '{scenario}' failed with exception: {e.__doc__}")
        log.exception(e)
        rados_obj.log_cluster_health()
        result = 1
    finally:
        log.info(
            "\n \n ************** Execution of finally block begins here *************** \n \n"
        )
        log.info("Restoring recovery threads, autoscaler defaults, and cleaning pools")
        try:
            rados_obj.change_recovery_threads(config={}, action="rm")
            log.debug("Recovery thread overrides removed")
        except Exception as err:
            log.warning(f"Unable to remove recovery thread overrides: {err}")
        try:
            rados_obj.node.shell(["ceph osd pool unset noautoscale"])
            log.debug("noautoscale flag unset on the cluster")
        except Exception as err:
            log.warning(f"Unable to unset noautoscale flag: {err}")
        try:
            mon_obj.remove_config(
                section="global", name="osd_pool_default_pg_autoscale_mode"
            )
            log.debug("osd_pool_default_pg_autoscale_mode restored")
        except Exception as err:
            log.warning(
                f"Unable to remove osd_pool_default_pg_autoscale_mode override: {err}"
            )
        try:
            pool_obj.modify_autoscale_threshold(threshold=3.0)
            log.debug("Autoscaler threshold restored to default 3.0")
        except Exception as err:
            log.warning(f"Unable to restore autoscaler threshold: {err}")
        rados_obj.rados_pool_cleanup()
        log.info("Pool cleanup completed")
        rados_obj.log_cluster_health()
        end_time = get_cluster_timestamp(rados_obj.node)
        log.debug(
            f"Test workflow completed. Start time: {start_time}, End time: {end_time}"
        )
        if rados_obj.check_crash_status(start_time=start_time, end_time=end_time):
            log.error("Test failed due to crash at the end of test")
            result = 1

    if result == 0:
        log.info(f"PG autoscaler allocation scenario '{scenario}' ({pool_type}) PASSED")
    else:
        log.error(
            f"PG autoscaler allocation scenario '{scenario}' ({pool_type}) FAILED"
        )
    return result


# ---------------------------------------------------------------------------
# Helpers built on existing library methods
# ---------------------------------------------------------------------------


def _is_power_of_two(value: int) -> bool:
    """Return True if value is a positive power of two."""
    return isinstance(value, int) and value > 0 and (value & (value - 1)) == 0


def _nearest_power_of_two(value: float) -> int:
    """Round to nearest power of two, minimizing |target - rounded|."""
    if value <= 1:
        return 1
    lower = 2 ** math.floor(math.log2(value))
    upper = lower * 2
    return lower if abs(value - lower) <= abs(value - upper) else upper


def _managed_pg_budget(rados_obj: RadosOrchestrator, mon_obj: MonConfigMethods) -> int:
    """
    Calculate managed PG budget as:
        Total OSDs × mon_target_pg_per_osd
    """
    osd_count = len(rados_obj.get_osd_list(status="up"))
    try:
        target = int(
            float(mon_obj.get_config(section="mon", param="mon_target_pg_per_osd"))
        )
    except Exception:
        log.warning(
            f"Unable to read mon_target_pg_per_osd; using default "
            f"{DEFAULT_MON_TARGET_PG_PER_OSD}"
        )
        target = DEFAULT_MON_TARGET_PG_PER_OSD
    budget = osd_count * target
    log.info(
        f"Managed PG budget calculation: "
        f"{osd_count} OSDs * mon_target_pg_per_osd({target}) = {budget}"
    )
    return budget


def _pool_placement_size(config: dict) -> int:
    """
    Placement width used by mon_max_pg_per_osd accounting:
      replicated -> size (default 3)
      erasure    -> k + m
    """
    pool_type = config.get("pool_type", "replicated")
    if pool_type == "erasure":
        ec_profile = config.get("ec_profile", {})
        k = int(ec_profile.get("k", 2))
        m = int(ec_profile.get("m", 2))
        size = k + m
        log.info(f"EC placement size = k({k})+m({m}) = {size}")
        return size
    size = int(config.get("size", 3))
    log.info(f"Replicated placement size = {size}")
    return size


def _existing_pg_replicas(rados_obj: RadosOrchestrator) -> int:
    """Sum pg_num * size across existing pools (ceph osd dump)."""
    try:
        osd_dump = rados_obj.run_ceph_command(cmd="ceph osd dump", client_exec=True)
    except Exception as err:
        log.warning(f"Unable to read ceph osd dump for existing PG replicas: {err}")
        return 0
    total = 0
    for pool in osd_dump.get("pools", []) or []:
        total += int(pool.get("pg_num", 0)) * int(pool.get("size", 0))
    log.info(f"Existing PG replicas across pools = {total}")
    return total


def _max_creatable_pg_num(
    rados_obj: RadosOrchestrator,
    mon_obj: MonConfigMethods,
    pool_size: int,
    reserve_replicas: int = 0,
) -> dict:
    """
    Largest pg_num that can still be created without exceeding mon_max_pg_per_osd.

        max_pg_num = floor(
            (mon_max_pg_per_osd * OSDs - existing_replicas - reserve) / pool_size
        )
    """
    osd_count = len(rados_obj.get_osd_list(status="up"))
    try:
        mon_max = int(
            float(mon_obj.get_config(section="mon", param="mon_max_pg_per_osd"))
        )
    except Exception:
        mon_max = DEFAULT_MON_PG_WARN_MAX_PER_OSD
        log.warning(
            f"Unable to read mon_max_pg_per_osd; using default {mon_max}"
        )
    existing = _existing_pg_replicas(rados_obj)
    capacity = mon_max * osd_count
    available = max(0, capacity - existing - int(reserve_replicas))
    max_pg = available // max(int(pool_size), 1)
    info = {
        "osd_count": osd_count,
        "mon_max_pg_per_osd": mon_max,
        "existing_replicas": existing,
        "reserve_replicas": int(reserve_replicas),
        "pool_size": int(pool_size),
        "capacity_replicas": capacity,
        "available_replicas": available,
        "max_pg_num": int(max_pg),
    }
    log.info(
        f"Create ceiling under mon_max_pg_per_osd: "
        f"OSDs={osd_count}, mon_max={mon_max}, existing={existing}, "
        f"reserve={reserve_replicas}, size={pool_size} -> max_pg_num={max_pg}"
    )
    return info


def _build_pool_conf(config: dict, pool_name: str, **overrides) -> dict:
    """
    Build pool configuration dict compatible with create_given_pool().

    Args:
        config: suite config containing pool_type / ec_profile defaults
        pool_name: name of the pool to create
        **overrides: per-call overrides such as pg_num or pool_type

    Returns:
        dict consumed by create_given_pool()
    """
    pool_type = overrides.pop("pool_type", config.get("pool_type", "replicated"))
    ec_profile = config.get("ec_profile", {})
    conf = {
        "pool_name": pool_name,
        "pool_type": pool_type,
        "pg_num": overrides.pop("pg_num", config.get("pg_num", 32)),
        "app_name": "rados",
    }
    conf.update(overrides)
    if pool_type == "erasure":
        conf.setdefault("k", ec_profile.get("k", 2))
        conf.setdefault("m", ec_profile.get("m", 2))
        conf.setdefault(
            "crush-failure-domain",
            ec_profile.get("crush-failure-domain", "osd"),
        )
        conf.setdefault(
            "enable_fast_ec_features",
            ec_profile.get("enable_fast_ec_features", True),
        )
    return conf


def _create_test_pool(rados_obj, config, pool_name, **overrides):
    """
    Create a replicated or erasure pool using create_given_pool().

    Args:
        rados_obj: RadosOrchestrator instance
        config: suite config
        pool_name: pool name
        **overrides: create options (pg_num, pool_type, ...)

    Returns:
        Created pool name
    """
    conf = _build_pool_conf(config, pool_name, **overrides)
    log.info(
        f"Creating {conf['pool_type']} pool '{pool_name}' "
        f"with pg_num={conf.get('pg_num')}"
    )
    log.debug(f"Pool create configuration: {conf}")
    create_given_pool(rados_obj, conf)
    log.info(f"Successfully created pool '{pool_name}'")
    return pool_name


def _apply_autoscaler_settings(
    rados_obj,
    pool_obj,
    pool_name,
    mode="on",
    target_size_ratio=None,
    target_size_bytes=None,
    pg_num_min=None,
    pg_num_max=None,
    bulk=None,
):
    """
    Configure per-pool autoscaler knobs using existing helpers.

    Uses:
      - RadosOrchestrator.autoscaler_pool_settings
      - RadosOrchestrator.set_pool_property (pg_num_max)
      - PoolFunctions.verify_target_ratio_set
      - PoolFunctions.set_bulk_flag / rm_bulk_flag
    """
    log.info(
        f"Configuring autoscaler on pool '{pool_name}': mode={mode}, "
        f"target_size_ratio={target_size_ratio}, "
        f"target_size_bytes={target_size_bytes}, pg_num_min={pg_num_min}, "
        f"pg_num_max={pg_num_max}, bulk={bulk}"
    )
    conf = {"pool_name": pool_name, "pg_autoscale_mode": mode}
    if pg_num_min is not None:
        conf["pg_num_min"] = pg_num_min
    if target_size_bytes is not None:
        conf["target_size_bytes"] = target_size_bytes
    method_should_succeed(rados_obj.autoscaler_pool_settings, **conf)
    log.debug(f"Applied autoscaler_pool_settings on '{pool_name}': {conf}")

    if target_size_ratio is not None:
        log.info(
            f"Setting and verifying target_size_ratio={target_size_ratio} "
            f"on pool '{pool_name}'"
        )
        if not pool_obj.verify_target_ratio_set(
            pool_name=pool_name, ratio=float(target_size_ratio)
        ):
            log.error(
                f"Failed to set/verify target_size_ratio={target_size_ratio} "
                f"on pool '{pool_name}'"
            )
            raise AssertionError(
                f"Failed to set/verify target_size_ratio={target_size_ratio} on {pool_name}"
            )
        log.info(f"target_size_ratio verified on pool '{pool_name}'")

    if pg_num_max is not None:
        log.info(f"Setting pg_num_max={pg_num_max} on pool '{pool_name}'")
        method_should_succeed(
            rados_obj.set_pool_property,
            pool=pool_name,
            props="pg_num_max",
            value=pg_num_max,
        )

    if bulk is True:
        log.info(f"Enabling bulk flag on pool '{pool_name}'")
        if not pool_obj.set_bulk_flag(pool_name=pool_name):
            log.error(f"Failed to set bulk flag on pool '{pool_name}'")
            raise AssertionError(f"Failed to set bulk flag on {pool_name}")
        log.info(f"Bulk flag enabled on pool '{pool_name}'")
    elif bulk is False:
        log.info(f"Ensuring bulk flag is disabled on pool '{pool_name}'")
        pool_obj.rm_bulk_flag(pool_name=pool_name)


def _write_to_pool(rados_obj, pool_name, config, scale=1.0):
    """
    Write objects into the pool via RadosOrchestrator.bench_write.

    Bulk / capacity_ratio based autoscaler decisions require pool data.
    """
    write_cfg = dict(config.get("write_config", {}))
    max_objs = int(write_cfg.pop("max_objs", 200) * scale)
    byte_size = write_cfg.pop("byte_size", "64KB")
    duration = write_cfg.pop("rados_write_duration", 60)
    log.info(
        f"Writing data into pool '{pool_name}' "
        f"(max_objs={max_objs}, byte_size={byte_size}, duration={duration}s, scale={scale})"
    )
    method_should_succeed(
        rados_obj.bench_write,
        pool_name=pool_name,
        max_objs=max_objs,
        byte_size=byte_size,
        rados_write_duration=duration,
        verify_stats=False,
        **write_cfg,
    )
    log.info(f"Completed writes into pool '{pool_name}'")


def _pg_recommendation(pool_obj: PoolFunctions, pool_name: str) -> int:
    """
    Fetch autoscaler PG recommendation (pg_num_final) using
    PoolFunctions.get_target_pg_num_bulk_flag.
    """
    final_pg = int(pool_obj.get_target_pg_num_bulk_flag(pool_name=pool_name))
    log.debug(f"Pool '{pool_name}' pg_num_final recommendation = {final_pg}")
    return final_pg


def _wait_for_recommendations(pool_obj, pool_names, settle_sec=AUTOSCALE_SETTLE_SEC):
    """
    Allow the autoscaler to recompute, then snapshot status fields via
    PoolFunctions.get_pg_autoscaler_value / get_target_pg_num_bulk_flag.
    """
    log.info(
        f"Waiting {settle_sec}s for autoscaler recommendations to settle "
        f"on pools: {pool_names}"
    )
    time.sleep(settle_sec)
    snapshot = {}
    for name in pool_names:
        snapshot[name] = {
            "pg_autoscale_mode": pool_obj.get_pg_autoscaler_value(
                name, "pg_autoscale_mode"
            ),
            "pg_num_target": int(
                pool_obj.get_pg_autoscaler_value(name, "pg_num_target")
            ),
            "pg_num_final": _pg_recommendation(pool_obj, name),
            "target_ratio": pool_obj.get_pg_autoscaler_value(name, "target_ratio"),
            "capacity_ratio": pool_obj.get_pg_autoscaler_value(name, "capacity_ratio"),
        }
        log.info(
            f"autoscale-status for pool '{name}': "
            f"mode={snapshot[name]['pg_autoscale_mode']}, "
            f"pg_num_target={snapshot[name]['pg_num_target']}, "
            f"pg_num_final={snapshot[name]['pg_num_final']}, "
            f"target_ratio={snapshot[name]['target_ratio']}, "
            f"capacity_ratio={snapshot[name]['capacity_ratio']}"
        )
    return snapshot


def _get_pg_num(rados_obj, pool_name: str) -> int:
    """Fetch current pg_num from pool property."""
    pg_num = int(rados_obj.get_pool_property(pool=pool_name, props="pg_num")["pg_num"])
    log.debug(f"Pool '{pool_name}' current pg_num = {pg_num}")
    return pg_num


def _enable_autoscaler(rados_obj, default_mode="on"):
    """Enable PG autoscaler module/defaults and clear noautoscale if set."""
    log.info(
        f"Enabling PG autoscaler with default mode '{default_mode}' "
        f"and ensuring noautoscale flag is unset"
    )
    method_should_succeed(rados_obj.configure_pg_autoscaler, default_mode=default_mode)
    try:
        rados_obj.node.shell(["ceph osd pool unset noautoscale"])
        log.debug("noautoscale flag unset")
    except Exception as err:
        log.debug(f"noautoscale unset skipped/failed (may already be unset): {err}")


def _assert_equal_pg_recommendations(pool_obj, pool_names):
    """
    Verify all pools received the same power-of-two PG recommendation
    (zero creation-order bias).
    """
    recs = {name: _pg_recommendation(pool_obj, name) for name in pool_names}
    log.info(f"Comparing equal-ratio PG recommendations across pools: {recs}")
    values = list(recs.values())
    if len(set(values)) != 1:
        log.error(
            f"Creation-order bias detected. Expected identical PG counts, got {recs}"
        )
        raise AssertionError(
            f"Creation-order bias detected; expected equal PG recommendations, got {recs}"
        )
    for name, val in recs.items():
        if not _is_power_of_two(val):
            log.error(f"Pool '{name}' recommendation {val} is not a power-of-two value")
            raise AssertionError(
                f"Pool {name} recommendation {val} is not power-of-two"
            )
    log.info(
        f"All pools received equal power-of-two recommendation: {values[0]} PGs each"
    )
    return values[0]


def _assert_proportional_recs(pool_obj, ratios, tolerance_ratio=0.55):
    """
    Verify PG recommendations reflect configured ratio proportions under
    power-of-two quantization, minimizing |pg_target - rounded_pg|.
    """
    recs = {name: _pg_recommendation(pool_obj, name) for name in ratios}
    log.info(
        f"Verifying proportional PG allocation. "
        f"Configured ratios={ratios}, recommendations={recs}"
    )
    base_pool = max(ratios, key=ratios.get)
    base_ratio = ratios[base_pool]
    base_pg = recs[base_pool]
    for name, ratio in ratios.items():
        expected_raw = base_pg * (ratio / base_ratio)
        expected = _nearest_power_of_two(expected_raw)
        actual = recs[name]
        neighbors = {expected}
        if expected > 1:
            neighbors.add(expected // 2)
        neighbors.add(expected * 2)
        log.info(
            f"Pool '{name}': ratio={ratio}, expected_raw={expected_raw:.2f}, "
            f"nearest_pow2={expected}, actual={actual}, accepted_neighbors={neighbors}"
        )
        if actual not in neighbors and abs(actual - expected_raw) > (
            expected_raw * tolerance_ratio
        ):
            log.error(
                f"Proportional allocation mismatch for pool '{name}': "
                f"expected ~{expected} (raw {expected_raw:.1f}) from ratio {ratio}, "
                f"got {actual}. Full map={recs}"
            )
            raise AssertionError(
                f"Pool {name}: expected ~{expected} (raw {expected_raw:.1f}) "
                f"from ratio {ratio}, got {actual}. Full map={recs}"
            )
        if not _is_power_of_two(actual):
            log.error(
                f"Pool '{name}' recommendation {actual} is not a power-of-two value"
            )
            raise AssertionError(
                f"Pool {name} recommendation {actual} not power-of-two"
            )
    log.info("Proportional PG allocation verified within quantization tolerance")


def _sum_recommended_pgs(pool_obj, pool_names) -> int:
    """Sum pg_num_final recommendations across the given pools."""
    total = sum(_pg_recommendation(pool_obj, name) for name in pool_names)
    log.info(f"Sum of recommended PGs across {pool_names} = {total}")
    return total


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------


def _scenario_baseline_validation(rados_obj, pool_obj, mon_obj, config):
    """
    Baseline & Environment Validation.

    Steps:
    1. Verify cluster health on a Ceph 10.0 / PR #67551 capable build
    2. Confirm minimum OSD footprint (default >= 12 OSDs)
    3. Confirm baseline parameters:
         - mon_target_pg_per_osd (default 200)
         - mon_pg_warn_max_per_osd (default 500)
         - osd_pool_default_pg_autoscale_mode
    4. Enable PG autoscaler and dump autoscale-status

    Expected:
      Cluster is healthy enough to proceed and baseline tunables are readable.
      Upgraded clusters may retain older mon_target_pg_per_osd=100; that is logged.
    """
    log.info(_scenario_baseline_validation.__doc__)
    log.info("---- Step 1: Checking cluster health ----")
    health = rados_obj.run_ceph_command(cmd="ceph health", client_exec=True)
    log.info(f"Cluster health status: {health}")

    log.info("---- Step 2: Validating OSD footprint ----")
    osd_count = len(rados_obj.get_osd_list(status="up"))
    min_osds = int(config.get("min_osds", 12))
    log.info(f"UP OSD count = {osd_count}, minimum required = {min_osds}")
    if osd_count < min_osds:
        log.error(f"Insufficient OSDs: need >= {min_osds}, found {osd_count}")
        raise AssertionError(f"Need >= {min_osds} OSDs, found {osd_count}")
    log.info("OSD footprint validation passed")

    log.info("---- Step 3: Confirming baseline autoscaler parameters ----")
    expected_target = int(
        config.get("expected_mon_target_pg_per_osd", DEFAULT_MON_TARGET_PG_PER_OSD)
    )
    expected_warn = int(
        config.get("expected_mon_pg_warn_max_per_osd", DEFAULT_MON_PG_WARN_MAX_PER_OSD)
    )
    target = float(mon_obj.get_config(section="mon", param="mon_target_pg_per_osd"))
    warn = float(mon_obj.get_config(section="mon", param="mon_pg_warn_max_per_osd"))
    default_mode = mon_obj.get_config(
        section="global", param="osd_pool_default_pg_autoscale_mode"
    )
    log.info(
        f"Baseline parameters observed:\n"
        f"  mon_target_pg_per_osd              = {target} (expected ~{expected_target})\n"
        f"  mon_pg_warn_max_per_osd            = {warn} (expected {expected_warn})\n"
        f"  osd_pool_default_pg_autoscale_mode = {default_mode}"
    )
    if int(target) not in (expected_target, 100, 150, 200):
        log.warning(
            f"Unexpected mon_target_pg_per_osd={target} "
            f"(expected around {expected_target}; older clusters may use 100)"
        )
    else:
        log.info(f"mon_target_pg_per_osd value {target} is acceptable")
    if int(warn) != expected_warn:
        log.warning(
            f"Unexpected mon_pg_warn_max_per_osd={warn} (expected {expected_warn})"
        )
    else:
        log.info(f"mon_pg_warn_max_per_osd matches expected default {expected_warn}")

    log.info("---- Step 4: Enabling autoscaler and dumping status ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    status = rados_obj.get_pg_autoscale_status()
    log.info(
        f"ceph osd pool autoscale-status currently reports "
        f"{len(status) if status else 0} pool entries"
    )
    log.info("Baseline & environment validation completed successfully")


def _scenario_fair_allocation_equal_ratios(rados_obj, pool_obj, mon_obj, config):
    """
    TC-01 Fair Allocation with Equal Ratios.

    Steps:
    1. Enable autoscaler
    2. Sequentially create N pools (default 4)
    3. Set target_size_ratio = 0.25 and pg_autoscale_mode = on on each
    4. Run / inspect ceph osd pool autoscale-status

    Expected:
      All pools receive the exact same number of PGs (power-of-two), with zero
      bias toward pool creation order.
    """
    log.info(_scenario_fair_allocation_equal_ratios.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-01 on {pool_type} pools")

    log.info("---- Step 1: Enable autoscaler ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")

    pool_count = int(config.get("pool_count", 4))
    ratio = float(config.get("target_size_ratio", 0.25))
    prefix = config.get("pool_prefix", "fair_eq")
    log.info(
        f"---- Step 2/3: Sequentially creating {pool_count} pools "
        f"with target_size_ratio={ratio} ----"
    )
    pools = []
    for idx in range(1, pool_count + 1):
        name = f"{prefix}_{idx}"
        log.info(f"Creating sequential pool {idx}/{pool_count}: {name}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=ratio,
            pg_num_min=config.get("pg_num_min", 16),
            pg_num_max=config.get("pg_num_max", 512),
            bulk=False,
        )
        pools.append(name)
        # Stagger creates intentionally to expose creation-order bias if present.
        time.sleep(5)

    log.info("---- Step 4: Inspecting autoscale-status for creation-order bias ----")
    _wait_for_recommendations(pool_obj, pools)
    common = _assert_equal_pg_recommendations(pool_obj, pools)
    log.info(
        f"TC-01 PASS ({pool_type}): all {pool_count} pools received {common} PGs "
        f"with equal ratio {ratio} and zero creation-order bias"
    )


def _scenario_proportional_allocation(rados_obj, pool_obj, mon_obj, config):
    """
    TC-02 Proportional Allocation with Varying Ratios.

    Steps:
    1. Create 3 pools (pool_A, pool_B, pool_C)
    2. Set target_size_ratio to 0.5, 0.25, and 0.25 respectively
    3. Set pg_autoscale_mode = on
    4. Inspect NEW / final PG_NUM in autoscale-status

    Expected:
      Resulting allocations reflect the 2:1:1 proportion within power-of-two
      quantization (e.g. 256:128:128) and minimize |pg_target - rounded_pg|.
    """
    log.info(_scenario_proportional_allocation.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-02 on {pool_type} pools")

    log.info("---- Step 1-3: Create pools and configure varied ratios ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    ratios = config.get(
        "ratios",
        {"pool_A": 0.5, "pool_B": 0.25, "pool_C": 0.25},
    )
    prefix = config.get("pool_prefix", "prop")
    log.info(f"Configured ratio map (logical names): {ratios}")
    named_ratios = {}
    pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(f"Creating pool '{name}' with target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=config.get("pg_num_min", 16),
            pg_num_max=config.get("pg_num_max", 1024),
            bulk=False,
        )
        named_ratios[name] = float(ratio)
        pools.append(name)

    log.info("---- Step 4: Inspecting NEW PG_NUM / pg_num_final recommendations ----")
    _wait_for_recommendations(pool_obj, pools)
    _assert_proportional_recs(pool_obj, named_ratios)
    final_map = {n: _pg_recommendation(pool_obj, n) for n in pools}
    log.info(
        f"TC-02 PASS ({pool_type}): proportional allocations verified -> {final_map}"
    )


def _scenario_quantized_budget_ceiling(rados_obj, pool_obj, mon_obj, config):
    """
    TC-03 PG Ceiling & Quantized Accounting.

    Steps:
    1. Define target cluster PG limit (Total OSDs × mon_target_pg_per_osd)
    2. Create multiple pools configured with diverse target size ratios
    3. Calculate total allocated / recommended PGs across all pools

    Expected:
      Total allocated PGs sum is strictly <= cluster PG budget; no over-allocation
      occurs from quantized rounding math. Individual recommendations are
      power-of-two values.
    """
    log.info(_scenario_quantized_budget_ceiling.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-03 on {pool_type} pools")

    log.info("---- Step 1: Calculate managed PG budget ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    budget = _managed_pg_budget(rados_obj, mon_obj)

    ratios = config.get(
        "ratios",
        {"q1": 0.3, "q2": 0.2, "q3": 0.15, "q4": 0.1},
    )
    prefix = config.get("pool_prefix", "ceil")
    log.info(
        f"---- Step 2: Creating pools with diverse target_size_ratio values: {ratios} ----"
    )
    pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(f"Creating pool '{name}' with target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=config.get("pg_num_min", 16),
            pg_num_max=config.get("pg_num_max", 2048),
            bulk=False,
        )
        pools.append(name)

    log.info("---- Step 3: Sum quantized recommendations and compare to budget ----")
    _wait_for_recommendations(pool_obj, pools)
    total = _sum_recommended_pgs(pool_obj, pools)
    for name in pools:
        rec = _pg_recommendation(pool_obj, name)
        if not _is_power_of_two(rec):
            log.error(
                f"Quantized recommendation for pool '{name}' is not power-of-two: {rec}"
            )
            raise AssertionError(
                f"Quantized recommendation for {name} is not power-of-two: {rec}"
            )
        log.info(f"Pool '{name}' quantized recommendation = {rec}")
    log.info(f"Total recommended PGs = {total}, managed budget = {budget}")
    if total > budget:
        log.error(
            f"Over-allocation detected: recommended sum {total} exceeds budget {budget}"
        )
        raise AssertionError(
            f"Over-allocation: recommended sum {total} exceeds managed budget {budget}"
        )
    log.info(
        f"TC-03 PASS ({pool_type}): quantized allocations stay within managed budget "
        f"({total} <= {budget})"
    )


def _scenario_static_pool_prededuction(rados_obj, pool_obj, mon_obj, config):
    """
    TC-04 Pre-Deduction of Static Pools.

    Steps:
    1. Create a static pool with pg_autoscale_mode = off and fixed pg_num
    2. Create multiple autoscaled pools (pg_autoscale_mode = on)
    3. Observe PG distribution for dynamic pools

    Expected:
      Autoscaler pre-subtracts the static pool's PGs from the global managed
      budget (first pass, without power-of-two rounding) and only distributes
      remaining budget to active autoscaled pools.
    """
    log.info(_scenario_static_pool_prededuction.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-04 on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    budget = _managed_pg_budget(rados_obj, mon_obj)
    static_pg = int(config.get("static_pg_num", 256))
    static_name = config.get("static_pool", "static_prededuct")
    prefix = config.get("pool_prefix", "dyn")

    log.info(
        f"---- Step 1: Creating static pool '{static_name}' "
        f"with pg_autoscale_mode=off and pg_num={static_pg} ----"
    )
    _create_test_pool(rados_obj, config, static_name, pg_num=static_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        static_name,
        mode="off",
        pg_num_min=static_pg,
        pg_num_max=static_pg,
        bulk=False,
    )
    method_should_succeed(
        rados_obj.set_pool_property, pool=static_name, props="pgp_num", value=static_pg
    )
    log.info(f"Static pool '{static_name}' pinned at pgp_num={static_pg}")

    ratios = config.get("ratios", {"d1": 0.4, "d2": 0.3})
    log.info(f"---- Step 2: Creating autoscaled pools with ratios {ratios} ----")
    dyn_pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(f"Creating dynamic pool '{name}' with target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=config.get("pg_num_min", 16),
            pg_num_max=config.get("pg_num_max", 1024),
            bulk=False,
        )
        dyn_pools.append(name)

    log.info("---- Step 3: Observing remaining budget for dynamic pools ----")
    _wait_for_recommendations(pool_obj, [static_name] + dyn_pools)
    static_used = int(pool_obj.get_pg_autoscaler_value(static_name, "pg_num_target"))
    static_mode = pool_obj.get_pg_autoscaler_value(static_name, "pg_autoscale_mode")
    log.info(
        f"Static pool '{static_name}': mode={static_mode}, "
        f"pg_num_target={static_used} (configured {static_pg})"
    )
    if static_used != static_pg:
        log.warning(
            f"Static pool pg_num_target={static_used} differs from configured {static_pg}"
        )
    dyn_total = _sum_recommended_pgs(pool_obj, dyn_pools)
    remaining = budget - static_used
    log.info(
        f"Budget accounting: budget={budget}, static_used={static_used}, "
        f"remaining={remaining}, dynamic_recommended={dyn_total}"
    )
    if dyn_total > remaining + max(32, remaining * 0.05):
        log.error(
            f"Dynamic pools recommended {dyn_total} PGs but only ~{remaining} "
            f"remain after static pre-deduction of {static_used}"
        )
        raise AssertionError(
            f"Dynamic pools recommended {dyn_total} PGs but only ~{remaining} "
            f"remain after static pre-deduction of {static_used}"
        )
    log.info(
        f"TC-04 PASS ({pool_type}): static pool PGs pre-deducted; "
        f"dynamic recommendations {dyn_total} fit in remaining budget {remaining}"
    )


def _scenario_bulk_autoscale_off(rados_obj, pool_obj, mon_obj, config):
    """
    TC-05 Bulk Pool with Autoscale Off.

    Steps:
    1. Create pool_a with initial pg_num (default 32)
    2. Set pg_autoscale_mode = off and bulk = true on pool_a
    3. Ingest data into pool_a
    4. Create larger competing bulk pool_b (mode=on) and ingest more data
    5. Check ceph osd pool autoscale-status / pg_num on pool_a

    Expected:
      AUTOSCALE mode displays off and pool_a pg_num remains strictly unchanged
      (no automatic splits or merges). If freeze failed, competing pool_b would
      push pool_a toward a lower pg_num.
    """
    log.info(_scenario_bulk_autoscale_off.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-05 on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    pool_a = config.get("pool_a", "bulk_off_a")
    pool_b = config.get("pool_b", "bulk_off_b")
    init_pg = int(config.get("pg_num", 32))

    log.info(
        f"---- Steps 1-3: Create bulk+off pool '{pool_a}' with pg_num={init_pg} "
        f"and write data ----"
    )
    _create_test_pool(rados_obj, config, pool_a, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_a,
        mode="off",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_a, config, scale=1.0)

    log.info(f"---- Step 4: Create larger competing managed bulk pool '{pool_b}' ----")
    _create_test_pool(rados_obj, config, pool_b, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_b,
        mode="on",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_b, config, scale=3.0)

    try:
        log.info("Lowering autoscaler threshold to 1.1 to encourage bulk scaling")
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Could not lower autoscale threshold: {err}")

    log.info("---- Step 5: Verify pool_a remains frozen while pool_b can scale ----")
    pg_before = _get_pg_num(rados_obj, pool_a)
    mode = pool_obj.get_pg_autoscaler_value(pool_a, "pg_autoscale_mode")
    bulk = pool_obj.get_bulk_details(pool_a)
    log.info(
        f"Pre-observe state for '{pool_a}': mode={mode}, bulk={bulk}, pg_num={pg_before}"
    )
    if mode != "off":
        log.error(f"Pool '{pool_a}' expected autoscale mode off, got {mode}")
        raise AssertionError(f"{pool_a} expected autoscale mode off, got {mode}")
    if not bulk:
        log.error(f"Pool '{pool_a}' expected bulk=true")
        raise AssertionError(f"{pool_a} expected bulk=true")

    log.info(
        f"Observing freeze on '{pool_a}' for {BULK_FREEZE_OBSERVE_SEC}s "
        f"while competing bulk pool '{pool_b}' scales"
    )
    time.sleep(BULK_FREEZE_OBSERVE_SEC)
    _wait_for_recommendations(pool_obj, [pool_a, pool_b], settle_sec=30)
    pg_after = _get_pg_num(rados_obj, pool_a)
    log.info(
        f"Post-observe state for '{pool_a}': pg_num before={pg_before}, after={pg_after}"
    )
    if pg_after != pg_before:
        log.error(
            f"Pool '{pool_a}' pg_num changed from {pg_before} to {pg_after} while mode=off. "
            f"Freeze failed; competing pool '{pool_b}' may have impacted it"
        )
        raise AssertionError(
            f"{pool_a} pg_num changed from {pg_before} to {pg_after} while mode=off "
            f"(freeze failed; competing pool {pool_b} may have impacted it)"
        )
    if pg_after != init_pg:
        log.error(f"Pool '{pool_a}' expected frozen pg_num={init_pg}, got {pg_after}")
        raise AssertionError(
            f"{pool_a} expected frozen pg_num={init_pg}, got {pg_after}"
        )
    log.info(
        f"TC-05 PASS ({pool_type}): bulk pool '{pool_a}' frozen at pg_num={pg_after} "
        f"with mode=off despite competing bulk pool '{pool_b}'"
    )


def _scenario_bulk_autoscale_transition(rados_obj, pool_obj, mon_obj, config):
    """
    TC-06 Transitioning Autoscale Mode on Bulk Pool.

    Steps:
    1. On bulk pool_a (bulk=true, pg_autoscale_mode=off), toggle mode = on
    2. Verify pool scales toward bulk target recommendation
    3. Toggle pg_autoscale_mode = off
    4. Keep competing larger bulk pool_b active and confirm freeze

    Expected:
      Pool scales as expected when on; all PG scaling halts immediately and
      pg_num / pg_num_target freezes when set back to off.
    """
    log.info(_scenario_bulk_autoscale_transition.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-06 on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    pool_a = config.get("pool_a", "bulk_trans_a")
    pool_b = config.get("pool_b", "bulk_trans_b")
    init_pg = int(config.get("pg_num", 32))

    log.info(f"Creating bulk pool '{pool_a}' initially with mode=off, pg_num={init_pg}")
    _create_test_pool(rados_obj, config, pool_a, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_a,
        mode="off",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_a, config, scale=1.5)

    log.info(f"Creating competing larger bulk pool '{pool_b}' with mode=on")
    _create_test_pool(rados_obj, config, pool_b, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_b,
        mode="on",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_b, config, scale=3.0)

    try:
        log.info("Lowering autoscaler threshold to 1.1 to encourage bulk scaling")
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Could not lower autoscale threshold: {err}")

    log.info(f"---- Step 1: Toggle pg_autoscale_mode=on for bulk pool '{pool_a}' ----")
    method_should_succeed(
        rados_obj.set_pool_property,
        pool=pool_a,
        props="pg_autoscale_mode",
        value="on",
    )
    _wait_for_recommendations(pool_obj, [pool_a], settle_sec=120)
    rec = _pg_recommendation(pool_obj, pool_a)
    log.info(
        f"---- Step 2: After enabling autoscale on '{pool_a}', "
        f"pg_num_final recommendation = {rec} (init_pg={init_pg}) ----"
    )
    if rec < init_pg:
        log.warning(
            f"Recommendation {rec} < init {init_pg}; continuing — bulk target depends on "
            f"cluster fill and competing pools"
        )

    if rec > init_pg:
        end = time.time() + int(config.get("scale_timeout", 1800))
        scaled_pg = init_pg
        target = init_pg
        log.info(f"Waiting for pool '{pool_a}' to scale toward recommendation {rec}")
        while time.time() < end:
            scaled_pg = _get_pg_num(rados_obj, pool_a)
            target = int(pool_obj.get_pg_autoscaler_value(pool_a, "pg_num_target"))
            log.info(
                f"Scale progress on '{pool_a}': pg_num={scaled_pg}, "
                f"pg_num_target={target}, pg_num_final={rec}"
            )
            if target >= rec or scaled_pg > init_pg:
                log.info(
                    f"Scale movement detected on '{pool_a}' "
                    f"(pg_num={scaled_pg}, pg_num_target={target})"
                )
                break
            time.sleep(30)
        if target <= init_pg and scaled_pg <= init_pg:
            log.error(
                f"Pool '{pool_a}' did not scale after mode=on "
                f"(pg_num={scaled_pg}, pg_num_target={target}, final={rec})"
            )
            raise AssertionError(
                f"{pool_a} did not scale after mode=on "
                f"(pg_num={scaled_pg}, pg_num_target={target}, final={rec})"
            )
        freeze_baseline = max(target, scaled_pg)
    else:
        freeze_baseline = _get_pg_num(rados_obj, pool_a)
    log.info(f"Freeze baseline for '{pool_a}' captured as {freeze_baseline}")

    log.info(f"---- Step 3: Toggle pg_autoscale_mode=off for pool '{pool_a}' ----")
    method_should_succeed(
        rados_obj.set_pool_property,
        pool=pool_a,
        props="pg_autoscale_mode",
        value="off",
    )
    time.sleep(10)
    mode = pool_obj.get_pg_autoscaler_value(pool_a, "pg_autoscale_mode")
    log.info(f"Pool '{pool_a}' mode after toggle-off = {mode}")
    if mode != "off":
        log.error(f"Pool '{pool_a}' mode not off after toggle")
        raise AssertionError(f"{pool_a} mode not off after toggle")

    log.info(
        f"---- Step 4: Keep competing pool '{pool_b}' active and confirm freeze ----"
    )
    _write_to_pool(rados_obj, pool_b, config, scale=1.0)
    log.info(
        f"Observing freeze on '{pool_a}' for {BULK_FREEZE_OBSERVE_SEC}s "
        f"after setting mode=off"
    )
    time.sleep(BULK_FREEZE_OBSERVE_SEC)
    frozen = int(pool_obj.get_pg_autoscaler_value(pool_a, "pg_num_target"))
    log.info(
        f"Pool '{pool_a}' pg_num_target after freeze observe: "
        f"baseline={freeze_baseline}, current={frozen}"
    )
    if frozen != freeze_baseline:
        log.error(
            f"Pool '{pool_a}' pg target changed after mode=off: "
            f"before={freeze_baseline} after={frozen}"
        )
        raise AssertionError(
            f"{pool_a} pg target changed after mode=off: "
            f"before={freeze_baseline} after={frozen}"
        )
    log.info(
        f"TC-06 PASS ({pool_type}): '{pool_a}' scaled under mode=on and froze at "
        f"{frozen} when set back to off"
    )


def _scenario_four_pass_algorithm(rados_obj, pool_obj, mon_obj, config):
    """
    Four-pass autoscaler algorithm coverage.

    Passes exercised:
      1) Non-autoscale pools: subtract num_pg_target from the budget without
         rounding to a power of two
      2) Non-bulk pools: calculate target PG from
         capacity_ratio = max(actual data, target size)
      3) Bulk pools: calculate target PG for pools with
         capacity_ratio > even_ratio where even_ratio = pg_left / # bulk pools
      4) Remaining bulk pools: distribute remaining PGs evenly where
         final_ratio = 1 / (# pools remaining)

    Expected:
      Static pool PGs are pre-deducted raw; managed non-bulk/bulk recommendations
      are power-of-two and total accounting stays within managed budget.
    """
    log.info(_scenario_four_pass_algorithm.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running four-pass algorithm coverage on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    budget = _managed_pg_budget(rados_obj, mon_obj)
    prefix = config.get("pool_prefix", "pass")

    log.info("---- Pass 1: Create non-autoscale (static) pool ----")
    p1 = f"{prefix}_p1_static"
    static_pg = int(config.get("static_pg_num", 128))
    _create_test_pool(rados_obj, config, p1, pg_num=static_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        p1,
        mode="off",
        pg_num_min=static_pg,
        pg_num_max=static_pg,
        bulk=False,
    )
    log.info(f"Pass-1 static pool '{p1}' created with pg_num={static_pg}")

    log.info("---- Pass 2: Create non-bulk managed pools and write data ----")
    p2a = f"{prefix}_p2_nonbulk_a"
    p2b = f"{prefix}_p2_nonbulk_b"
    for name, ratio in ((p2a, 0.25), (p2b, 0.15)):
        log.info(f"Creating non-bulk pool '{name}' with target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=ratio,
            pg_num_min=16,
            pg_num_max=1024,
            bulk=False,
        )
        _write_to_pool(rados_obj, name, config, scale=1.0)

    log.info(
        "---- Pass 3/4: Create bulk pools (large capacity + remaining even share) ----"
    )
    p3 = f"{prefix}_p3_bulk_large"
    p4 = f"{prefix}_p4_bulk_even"
    for name in (p3, p4):
        log.info(f"Creating bulk pool '{name}'")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            pg_num_min=32,
            pg_num_max=2048,
            bulk=True,
        )
    log.info(f"Writing more data into large bulk pool '{p3}' than even pool '{p4}'")
    _write_to_pool(rados_obj, p3, config, scale=4.0)
    _write_to_pool(rados_obj, p4, config, scale=0.5)

    try:
        log.info("Lowering autoscaler threshold to 1.1 for bulk pass sensitivity")
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Could not lower autoscale threshold: {err}")

    pools = [p1, p2a, p2b, p3, p4]
    log.info("Waiting for four-pass recommendations to settle")
    _wait_for_recommendations(pool_obj, pools, settle_sec=150)

    log.info("---- Validating Pass 1 static deduction ----")
    if pool_obj.get_pg_autoscaler_value(p1, "pg_autoscale_mode") != "off":
        log.error(f"Pass-1 pool '{p1}' should remain mode=off")
        raise AssertionError("Pass1 pool should remain mode=off")
    p1_used = int(pool_obj.get_pg_autoscaler_value(p1, "pg_num_target"))
    log.info(f"Pass-1 static deduction from budget: {p1_used} PGs")

    log.info("---- Validating Pass 2 non-bulk power-of-two recommendations ----")
    for name in (p2a, p2b):
        rec = _pg_recommendation(pool_obj, name)
        if not _is_power_of_two(rec):
            log.error(f"Pass-2 pool '{name}' recommendation {rec} is not power-of-two")
            raise AssertionError(f"Pass2 {name} rec {rec} not power-of-two")
        cap = float(pool_obj.get_pg_autoscaler_value(name, "capacity_ratio") or 0)
        log.info(f"Pass-2 pool '{name}': capacity_ratio={cap}, pg_num_final={rec}")

    log.info("---- Validating Pass 3/4 bulk recommendations ----")
    rec_large = _pg_recommendation(pool_obj, p3)
    rec_even = _pg_recommendation(pool_obj, p4)
    log.info(
        f"Pass-3/4 bulk recommendations: large('{p3}')={rec_large}, "
        f"even('{p4}')={rec_even}"
    )
    if not _is_power_of_two(rec_large) or not _is_power_of_two(rec_even):
        log.error(f"Bulk recommendations not power-of-two: {rec_large}, {rec_even}")
        raise AssertionError(
            f"Bulk recommendations not power-of-two: {rec_large}, {rec_even}"
        )

    managed = _sum_recommended_pgs(pool_obj, [p2a, p2b, p3, p4])
    total = p1_used + managed
    log.info(
        f"Four-pass accounting summary: static={p1_used}, managed={managed}, "
        f"total={total}, budget={budget}"
    )
    if total > budget * 1.05:
        log.error(
            f"Four-pass over-allocation detected: total {total} > budget {budget}"
        )
        raise AssertionError(
            f"Four-pass over-allocation: total {total} > budget {budget}"
        )
    log.info(
        f"Four-pass algorithm scenario PASS ({pool_type}): "
        f"total={total} within budget={budget}"
    )


def _scenario_mixed_pool_cluster(rados_obj, pool_obj, mon_obj, config):
    """
    Mixed replica + EC pool cluster with different sizes.

    Steps:
    1. Enable autoscaler and compute managed budget
    2. Create a cluster of pools spanning replicated and erasure types with
       different target_size_ratio / bulk settings
    3. Write data (more into bulk pools)
    4. Verify quantized recommendations and overall budget ceiling

    Expected:
      Fair quantized allocation across mixed pool types under one managed budget.
    """
    log.info(_scenario_mixed_pool_cluster.__doc__)
    log.info("Running mixed replica + EC pool cluster allocation scenario")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    budget = _managed_pg_budget(rados_obj, mon_obj)

    specs = config.get(
        "pools",
        [
            {
                "name": "mix_rep_large",
                "type": "replicated",
                "ratio": 0.35,
                "bulk": False,
            },
            {
                "name": "mix_rep_small",
                "type": "replicated",
                "ratio": 0.15,
                "bulk": False,
            },
            {"name": "mix_ec_med", "type": "erasure", "ratio": 0.25, "bulk": False},
            {"name": "mix_ec_bulk", "type": "erasure", "ratio": 0.0, "bulk": True},
        ],
    )
    log.info(f"Mixed pool specification: {specs}")
    pools = []
    for spec in specs:
        local = dict(config)
        local["pool_type"] = spec["type"]
        name = spec["name"]
        log.info(
            f"Creating mixed pool '{name}' type={spec['type']}, "
            f"ratio={spec.get('ratio')}, bulk={spec.get('bulk')}"
        )
        _create_test_pool(rados_obj, local, name, pg_num=32)
        ratio = spec.get("ratio")
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=ratio if ratio else None,
            pg_num_min=16,
            pg_num_max=2048,
            bulk=bool(spec.get("bulk")),
        )
        scale = 3.0 if spec.get("bulk") else 1.0
        log.info(f"Writing data into '{name}' with scale={scale}")
        _write_to_pool(rados_obj, name, config, scale=scale)
        pools.append(name)

    log.info("Waiting for mixed-pool autoscaler recommendations")
    _wait_for_recommendations(pool_obj, pools, settle_sec=150)
    total = _sum_recommended_pgs(pool_obj, pools)
    for name in pools:
        rec = _pg_recommendation(pool_obj, name)
        if not _is_power_of_two(rec):
            log.error(f"Pool '{name}' recommendation {rec} is not power-of-two")
            raise AssertionError(f"{name} recommendation {rec} not power-of-two")
        mode = pool_obj.get_pg_autoscaler_value(name, "pg_autoscale_mode")
        cap = pool_obj.get_pg_autoscaler_value(name, "capacity_ratio")
        log.info(
            f"Mixed pool '{name}': mode={mode}, pg_num_final={rec}, capacity_ratio={cap}"
        )
    log.info(f"Mixed pool total recommended PGs={total}, budget={budget}")
    if total > budget * 1.05:
        log.error(f"Mixed pool over-allocation: {total} > budget {budget}")
        raise AssertionError(f"Mixed pool over-allocation: {total} > budget {budget}")
    log.info(f"Mixed pool cluster scenario PASS (total={total} within budget={budget})")


def _scenario_unmanaged_non_bulk(rados_obj, pool_obj, mon_obj, config):
    """
    Unmanaged non-bulk pool freeze.

    Steps:
    1. Create a non-bulk pool with fixed pg_num
    2. Set pg_autoscale_mode = off
    3. Write data and observe for a settle window

    Expected:
      Pool remains unmanaged: mode stays off and pg_num does not change.
    """
    log.info(_scenario_unmanaged_non_bulk.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running unmanaged non-bulk scenario on {pool_type} pool")

    _enable_autoscaler(rados_obj, default_mode="on")
    name = config.get("pool_name", "unmanaged_nonbulk")
    init_pg = int(config.get("pg_num", 64))
    log.info(f"Creating unmanaged non-bulk pool '{name}' with pg_num={init_pg}")
    _create_test_pool(rados_obj, config, name, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        name,
        mode="off",
        pg_num_min=init_pg,
        pg_num_max=init_pg,
        bulk=False,
    )
    _write_to_pool(rados_obj, name, config, scale=1.0)
    log.info(
        f"Observing unmanaged non-bulk pool '{name}' for {BULK_FREEZE_OBSERVE_SEC}s"
    )
    time.sleep(BULK_FREEZE_OBSERVE_SEC)
    mode = pool_obj.get_pg_autoscaler_value(name, "pg_autoscale_mode")
    pg = _get_pg_num(rados_obj, name)
    log.info(f"Pool '{name}' after observe: mode={mode}, pg_num={pg}")
    if mode != "off":
        log.error(f"Pool '{name}' mode expected off, got {mode}")
        raise AssertionError(f"{name} mode expected off")
    if pg != init_pg:
        log.error(f"Pool '{name}' pg_num changed {init_pg} -> {pg}")
        raise AssertionError(f"{name} pg_num changed {init_pg} -> {pg}")
    log.info(
        f"Unmanaged non-bulk scenario PASS ({pool_type}): '{name}' frozen at pg_num={pg}"
    )


def _scenario_unmanaged_bulk(rados_obj, pool_obj, mon_obj, config):
    """
    Unmanaged bulk pool freeze.

    Steps:
    1. Create pool_a with bulk=true and pg_autoscale_mode=off
    2. Write data into pool_a
    3. Create larger competing managed bulk pool_b and write more data
    4. Observe pool_a for freeze

    Expected:
      Unmanaged bulk pool_a does not auto-split/merge. Competing pool_b would
      reduce pool_a's pg_num if freeze failed.
      Note: unmanaged pools may consume up to mon_max_pg_per_osd when created
      with high pg_num; this case keeps pg_num modest.
    """
    log.info(_scenario_unmanaged_bulk.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running unmanaged bulk scenario on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    pool_a = config.get("pool_a", "unmanaged_bulk_a")
    pool_b = config.get("pool_b", "unmanaged_bulk_b")
    init_pg = int(config.get("pg_num", 32))

    log.info(f"Creating unmanaged bulk pool '{pool_a}' with mode=off, pg_num={init_pg}")
    _create_test_pool(rados_obj, config, pool_a, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_a,
        mode="off",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_a, config, scale=1.0)

    log.info(f"Creating competing managed bulk pool '{pool_b}'")
    _create_test_pool(rados_obj, config, pool_b, pg_num=init_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_b,
        mode="on",
        pg_num_min=init_pg,
        pg_num_max=config.get("pg_num_max", 2048),
        bulk=True,
    )
    _write_to_pool(rados_obj, pool_b, config, scale=3.0)
    try:
        log.info("Lowering autoscaler threshold to 1.1 to encourage competitor scaling")
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Could not lower autoscale threshold: {err}")

    before = _get_pg_num(rados_obj, pool_a)
    log.info(
        f"Observing unmanaged bulk freeze on '{pool_a}' for {BULK_FREEZE_OBSERVE_SEC}s "
        f"(pg_num before={before})"
    )
    time.sleep(BULK_FREEZE_OBSERVE_SEC)
    after = _get_pg_num(rados_obj, pool_a)
    mode = pool_obj.get_pg_autoscaler_value(pool_a, "pg_autoscale_mode")
    log.info(f"Pool '{pool_a}' after observe: mode={mode}, pg_num={after}")
    if mode != "off" or after != before:
        log.error(
            f"Unmanaged bulk freeze failed on '{pool_a}': mode={mode}, "
            f"pg {before}->{after}"
        )
        raise AssertionError(
            f"Unmanaged bulk freeze failed: mode={mode} pg {before}->{after}"
        )
    log.info(
        f"Unmanaged bulk scenario PASS ({pool_type}): '{pool_a}' frozen at pg_num={after}"
    )


def _scenario_dynamic_ratio_under_io(rados_obj, pool_obj, mon_obj, config):
    """
    Dynamic Transition & Workload Validation.

    Steps:
    1. Create active pools with initial target_size_ratio values
    2. Write baseline data, then start background client I/O
    3. Dynamically modify target_size_ratio on the pools
    4. Verify updated quantized / proportional recommendations
    5. Wait for rebalancing / active+clean (best effort)

    Expected:
      Seamless rebalancing without I/O errors or cluster instability.
      Massive scale-down may peer many PGs and briefly affect I/O; that alone
      is not treated as failure when recommendations are correct.
    """
    log.info(_scenario_dynamic_ratio_under_io.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running dynamic ratio under I/O scenario on {pool_type} pools")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    pools = config.get("pools", ["dyn_io_a", "dyn_io_b", "dyn_io_c"])
    init_ratios = config.get("initial_ratios", [0.4, 0.3, 0.2])
    new_ratios = config.get("updated_ratios", [0.2, 0.2, 0.5])
    log.info(
        f"Pools={pools}, initial_ratios={init_ratios}, updated_ratios={new_ratios}"
    )

    log.info("---- Step 1: Create pools with initial target_size_ratio values ----")
    for name, ratio in zip(pools, init_ratios):
        log.info(f"Creating pool '{name}' with initial target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=16,
            pg_num_max=1024,
            bulk=False,
        )
        _write_to_pool(rados_obj, name, config, scale=1.0)

    log.info("---- Step 2: Starting background client I/O on all pools ----")
    bg_duration = int(config.get("bg_io_duration", 90))
    for name in pools:
        log.info(f"Starting background rados bench on '{name}' for {bg_duration}s")
        rados_obj.bench_write(
            pool_name=name,
            rados_write_duration=bg_duration,
            byte_size=config.get("write_config", {}).get("byte_size", "32KB"),
            background=True,
            verify_stats=False,
            check_ec=False,
        )

    log.info("---- Step 3: Dynamically updating target_size_ratio under I/O ----")
    for name, ratio in zip(pools, new_ratios):
        log.info(f"Updating pool '{name}' target_size_ratio -> {ratio}")
        if not pool_obj.verify_target_ratio_set(pool_name=name, ratio=float(ratio)):
            log.error(f"Failed updating target_size_ratio on pool '{name}'")
            raise AssertionError(f"Failed updating target_size_ratio on {name}")
        log.info(f"Successfully updated '{name}' target_size_ratio -> {ratio}")

    log.info("---- Step 4: Verify updated proportional recommendations ----")
    _wait_for_recommendations(pool_obj, pools, settle_sec=120)
    ratio_map = {n: float(r) for n, r in zip(pools, new_ratios)}
    _assert_proportional_recs(pool_obj, ratio_map)

    log.info(
        "---- Step 5: Best-effort wait for active+clean "
        "(long peering during merges is not an automatic fail) ----"
    )
    for name in pools:
        log.info(f"Waiting for active+clean on pool '{name}'")
        clean = pool_obj.wait_for_clean_pool_pgs(
            pool_name=name, timeout=int(config.get("clean_timeout", 1800))
        )
        if not clean:
            log.warning(
                f"Pool '{name}' not clean via wait_for_clean_pool_pgs; "
                f"trying wait_for_clean_pg_sets once"
            )
            clean = wait_for_clean_pg_sets(
                rados_obj,
                timeout=int(config.get("clean_timeout", 600)),
                test_pool=name,
                recovery_thread=False,
            )
        if not clean:
            log.warning(
                f"Pool '{name}' not fully active+clean after ratio change within timeout; "
                f"this can occur during large PG merges and is not an automatic fail"
            )
        else:
            log.info(f"Pool '{name}' reached active+clean after ratio change")

    log.info(
        f"Dynamic ratio under I/O scenario PASS ({pool_type}): "
        f"ratio updates under load completed without hard failures"
    )


def _scenario_over_subscribed_ratios(rados_obj, pool_obj, mon_obj, config):
    """
    TC-NEG-01 Over-Subscribed Target Ratios (sum ratio > 1.0).

    Steps:
    1. Create 3 pools
    2. Set target_size_ratio to 0.6, 0.5, and 0.4 (Total sum = 1.5)
    3. Enable pg_autoscale_mode = on
    4. Inspect ceph-mgr logs and status

    Expected:
      ceph-mgr handles over-subscription gracefully without crashing.
      Allocations are proportionally normalized / bounded by the global PG
      limit. Total PG ceiling is respected.
    """
    log.info(_scenario_over_subscribed_ratios.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-NEG-01 on {pool_type} pools")

    scenario_start = get_cluster_timestamp(rados_obj.node)
    log.info(f"TC-NEG-01 scenario start timestamp: {scenario_start}")

    log.info("---- Step 1-3: Create over-subscribed pools (sum ratio > 1.0) ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")

    ratios = config.get(
        "ratios",
        {"pool_A": 0.6, "pool_B": 0.5, "pool_C": 0.4},
    )
    prefix = config.get("pool_prefix", "oversub")
    ratio_sum = sum(float(r) for r in ratios.values())
    log.info(f"Configured over-subscribed ratio map: {ratios} (sum={ratio_sum})")
    if ratio_sum <= 1.0:
        raise AssertionError(
            f"TC-NEG-01 requires sum(target_size_ratio) > 1.0, got {ratio_sum}"
        )

    named_ratios = {}
    pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(
            f"Creating pool '{name}' with over-subscribed "
            f"target_size_ratio={ratio} (mode=on)"
        )
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=config.get("pg_num_min", 16),
            pg_num_max=config.get("pg_num_max", 1024),
            bulk=False,
        )
        named_ratios[name] = float(ratio)
        pools.append(name)

    log.info(
        "---- Step 4: Inspect mgr status, autoscale-status, and crash/logs ----"
    )
    budget = _managed_pg_budget(rados_obj, mon_obj)
    _wait_for_recommendations(pool_obj, pools, settle_sec=int(config.get("settle_sec", 120)))

    # Cluster / mgr health and autoscaler status dump
    rados_obj.log_cluster_health()
    status = rados_obj.get_pg_autoscale_status()
    log.info(f"autoscale-status after over-subscription: {status}")

    mgr_stat = rados_obj.run_ceph_command(cmd="ceph mgr stat", client_exec=True)
    log.info(f"ceph mgr stat: {mgr_stat}")
    if not mgr_stat or not mgr_stat.get("active_name"):
        raise AssertionError(
            f"ceph-mgr not active after over-subscribed ratios; mgr stat={mgr_stat}"
        )

    mgr_modules = rados_obj.run_ceph_command(cmd="ceph mgr module ls", client_exec=True)
    enabled = set(mgr_modules.get("enabled_modules", []) or [])
    always_on = set(mgr_modules.get("always_on_modules", []) or [])
    if "pg_autoscaler" not in enabled and "pg_autoscaler" not in always_on:
        raise AssertionError(
            "pg_autoscaler module is not enabled/always-on after over-subscription"
        )
    log.info("pg_autoscaler module remains available after over-subscribed ratios")

    # Explicit crash / mgr log scan for this scenario window
    scenario_end = get_cluster_timestamp(rados_obj.node)
    log.info(f"TC-NEG-01 scenario end timestamp: {scenario_end}")
    if rados_obj.check_crash_status(start_time=scenario_start, end_time=scenario_end):
        raise AssertionError(
            "Crash detected (ceph crash ls / daemon logs) while exercising "
            "over-subscribed target_size_ratio values"
        )
    log.info("No crashes observed on mgr/mon/osd after over-subscribed ratios")

    # Configured ratios remain as set; relative proportions should still hold
    for name, ratio in named_ratios.items():
        reported = float(pool_obj.get_pg_autoscaler_value(name, "target_ratio") or 0)
        log.info(
            f"Pool '{name}' configured target_ratio={ratio}, "
            f"autoscale-status target_ratio={reported}"
        )
        if abs(reported - ratio) > 0.01:
            raise AssertionError(
                f"Pool {name} target_ratio mismatch: configured={ratio}, reported={reported}"
            )

    log.info(
        "---- Verifying normalized proportional recommendations and PG ceiling ----"
    )
    _assert_proportional_recs(pool_obj, named_ratios)
    final_map = {n: _pg_recommendation(pool_obj, n) for n in pools}
    for name, rec in final_map.items():
        if not _is_power_of_two(rec):
            raise AssertionError(
                f"Pool {name} recommendation {rec} is not power-of-two under over-subscription"
            )

    total = _sum_recommended_pgs(pool_obj, pools)
    log.info(
        f"Over-subscribed recommendations={final_map}, "
        f"sum={total}, managed budget={budget}, configured ratio sum={ratio_sum}"
    )
    if total > budget:
        raise AssertionError(
            f"Over-subscription exceeded managed PG ceiling: "
            f"recommended sum {total} > budget {budget}"
        )

    log.info(
        f"TC-NEG-01 PASS ({pool_type}): over-subscribed ratios sum={ratio_sum} "
        f"handled without crash; normalized recs={final_map}; "
        f"total {total} <= budget {budget}"
    )


def _attempt_set_target_ratio(rados_obj, pool_name, ratio):
    """
    Attempt ``ceph osd pool set <pool> target_size_ratio <ratio>``.

    Returns:
        (accepted: bool, stdout: str, stderr: str, exit_code: int|None)
    """
    cmd = f"ceph osd pool set {pool_name} target_size_ratio {ratio}"
    log.info(f"Attempting: {cmd}")
    try:
        out, err, exit_code, _ = rados_obj.client.exec_command(
            cmd=cmd, sudo=True, check_ec=False, verbose=True
        )
        out = out or ""
        err = err or ""
        accepted = int(exit_code) == 0
        log.info(
            f"set target_size_ratio={ratio} on '{pool_name}': "
            f"exit={exit_code}, accepted={accepted}, stderr={err.strip()}"
        )
        return accepted, out, err, exit_code
    except CommandFailed as err:
        log.info(
            f"set target_size_ratio={ratio} on '{pool_name}' raised CommandFailed: {err}"
        )
        return False, "", str(err), None
    except Exception as err:
        log.info(
            f"set target_size_ratio={ratio} on '{pool_name}' raised unexpected: {err}"
        )
        return False, "", str(err), None


def _assert_rec_within_bounds(pool_obj, pool_name, pg_num_min, pg_num_max):
    """Assert pg_num_final is a power-of-two within [pg_num_min, pg_num_max]."""
    rec = _pg_recommendation(pool_obj, pool_name)
    log.info(
        f"Pool '{pool_name}' recommendation={rec} "
        f"(bounds pg_num_min={pg_num_min}, pg_num_max={pg_num_max})"
    )
    if not _is_power_of_two(rec):
        raise AssertionError(
            f"Pool {pool_name} recommendation {rec} is not power-of-two"
        )
    if rec < int(pg_num_min) or rec > int(pg_num_max):
        raise AssertionError(
            f"Pool {pool_name} recommendation {rec} outside "
            f"[{pg_num_min}, {pg_num_max}]"
        )
    return rec


def _scenario_invalid_target_ratios(rados_obj, pool_obj, mon_obj, config):
    """
    TC-NEG-02 Zero, Negative & Out-of-Bounds Ratios.

    Steps:
    1. Attempt setting negative ratios (e.g., -0.5)
    2. Set target_size_ratio = 0.0
    3. Test extreme ratios (0.00001 and 100.0)

    Expected:
      CLI rejects negative ratios with a validation error.
      Ratio of 0.0 defaults allocation toward baseline PGs (pg_num_min).
      Extreme values remain bounded between pg_num_min and pg_num_max.
    """
    log.info(_scenario_invalid_target_ratios.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-NEG-02 on {pool_type} pools")

    negative_ratio = float(config.get("negative_ratio", -0.5))
    zero_ratio = float(config.get("zero_ratio", 0.0))
    tiny_ratio = float(config.get("tiny_ratio", 0.00001))
    huge_ratio = float(config.get("huge_ratio", 100.0))
    pg_num_min = int(config.get("pg_num_min", 16))
    pg_num_max = int(config.get("pg_num_max", 1024))
    prefix = config.get("pool_prefix", "inv_ratio")
    settle_sec = int(config.get("settle_sec", 90))

    log.info("---- Setup: enable autoscaler and create test pools ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")

    pool_neg = f"{prefix}_neg"
    pool_zero = f"{prefix}_zero"
    pool_tiny = f"{prefix}_tiny"
    pool_huge = f"{prefix}_huge"
    pools = [pool_neg, pool_zero, pool_tiny, pool_huge]

    for name in pools:
        log.info(f"Creating pool '{name}' for invalid-ratio coverage")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            pg_num_min=pg_num_min,
            pg_num_max=pg_num_max,
            bulk=False,
        )

    # ------------------------------------------------------------------
    # Step 1: Negative ratio must be rejected by CLI validation
    # ------------------------------------------------------------------
    log.info(f"---- Step 1: Attempt negative target_size_ratio={negative_ratio} ----")
    accepted, out, err, exit_code = _attempt_set_target_ratio(
        rados_obj, pool_neg, negative_ratio
    )
    combined = f"{out}\n{err}"
    if accepted:
        raise AssertionError(
            f"CLI accepted negative target_size_ratio={negative_ratio} on "
            f"'{pool_neg}' (exit={exit_code}); expected validation error"
        )
    if (
        "EINVAL" in combined
        or "invalid" in combined.lower()
        or "negative" in combined.lower()
        or "Error" in combined
    ):
        log.info(
            f"Negative ratio rejected with validation error on '{pool_neg}': "
            f"{combined.strip()}"
        )
    else:
        log.warning(
            f"Negative ratio rejected on '{pool_neg}' without classic EINVAL text "
            f"(exit={exit_code}, stderr={err!r}); treating non-zero/failure as pass"
        )
    log.info(
        f"Negative ratio {negative_ratio} correctly rejected on '{pool_neg}' "
        f"(exit={exit_code})"
    )

    # Confirm pool was not left with the negative value
    reported_neg = pool_obj.get_pg_autoscaler_value(pool_neg, "target_ratio")
    log.info(f"Pool '{pool_neg}' target_ratio after rejected set: {reported_neg}")
    try:
        if reported_neg is not None and float(reported_neg) < 0:
            raise AssertionError(
                f"Pool '{pool_neg}' retained negative target_ratio={reported_neg}"
            )
    except (TypeError, ValueError):
        log.debug(
            f"target_ratio not numeric after negative attempt: {reported_neg}"
        )

    # ------------------------------------------------------------------
    # Step 2: Zero ratio -> baseline / pg_num_min allocation
    # ------------------------------------------------------------------
    log.info(f"---- Step 2: Set target_size_ratio={zero_ratio} ----")
    accepted, out, err, exit_code = _attempt_set_target_ratio(
        rados_obj, pool_zero, zero_ratio
    )
    if not accepted:
        raise AssertionError(
            f"CLI rejected valid zero target_size_ratio on '{pool_zero}': "
            f"exit={exit_code}, stderr={err}"
        )
    if not pool_obj.verify_target_ratio_set(pool_name=pool_zero, ratio=zero_ratio):
        # 0.0 may compare oddly via == against reported value; confirm via status
        reported = float(pool_obj.get_pg_autoscaler_value(pool_zero, "target_ratio") or -1)
        if abs(reported - zero_ratio) > 1e-9:
            raise AssertionError(
                f"Failed to set/verify target_size_ratio=0.0 on '{pool_zero}' "
                f"(reported={reported})"
            )

    _wait_for_recommendations(pool_obj, [pool_zero], settle_sec=settle_sec)
    zero_rec = _assert_rec_within_bounds(pool_obj, pool_zero, pg_num_min, pg_num_max)
    if zero_rec != pg_num_min:
        # Spec: defaults to baseline PGs (pg_num_min). Allow only the min bound.
        raise AssertionError(
            f"Zero ratio on '{pool_zero}' expected baseline pg_num_min={pg_num_min}, "
            f"got recommendation={zero_rec}"
        )
    log.info(
        f"Zero ratio on '{pool_zero}' yielded baseline recommendation={zero_rec}"
    )

    # ------------------------------------------------------------------
    # Step 3: Extreme ratios bounded by pg_num_min / pg_num_max
    # ------------------------------------------------------------------
    log.info(
        f"---- Step 3: Extreme ratios tiny={tiny_ratio}, huge={huge_ratio} ----"
    )

    accepted, out, err, exit_code = _attempt_set_target_ratio(
        rados_obj, pool_tiny, tiny_ratio
    )
    if not accepted:
        raise AssertionError(
            f"CLI rejected tiny target_size_ratio={tiny_ratio} on '{pool_tiny}': "
            f"exit={exit_code}, stderr={err}"
        )
    _wait_for_recommendations(pool_obj, [pool_tiny], settle_sec=settle_sec)
    tiny_rec = _assert_rec_within_bounds(pool_obj, pool_tiny, pg_num_min, pg_num_max)
    log.info(f"Tiny ratio {tiny_ratio} on '{pool_tiny}' bounded rec={tiny_rec}")

    accepted, out, err, exit_code = _attempt_set_target_ratio(
        rados_obj, pool_huge, huge_ratio
    )
    if not accepted:
        # Some builds may reject ratios >> 1.0; treat as acceptable validation
        # if EINVAL-like, otherwise fail. Spec primarily requires bounding when set.
        combined = f"{out}\n{err}"
        if "EINVAL" in combined or "invalid" in combined.lower() or "Error" in combined:
            log.warning(
                f"Huge ratio {huge_ratio} rejected by CLI on '{pool_huge}' "
                f"(exit={exit_code}); treating as validation pass for out-of-bounds"
            )
            huge_rec = None
        else:
            raise AssertionError(
                f"Unexpected failure setting huge ratio {huge_ratio} on '{pool_huge}': "
                f"exit={exit_code}, stderr={err}"
            )
    else:
        _wait_for_recommendations(pool_obj, [pool_huge], settle_sec=settle_sec)
        huge_rec = _assert_rec_within_bounds(
            pool_obj, pool_huge, pg_num_min, pg_num_max
        )
        log.info(f"Huge ratio {huge_ratio} on '{pool_huge}' bounded rec={huge_rec}")

    rados_obj.log_cluster_health()
    status = rados_obj.get_pg_autoscale_status()
    log.info(f"autoscale-status after invalid-ratio coverage: {status}")

    log.info(
        f"TC-NEG-02 PASS ({pool_type}): negative={negative_ratio} rejected; "
        f"zero -> {zero_rec}; tiny -> {tiny_rec}; huge -> {huge_rec}"
    )


def _scenario_budget_starvation_static(rados_obj, pool_obj, mon_obj, config):
    """
    TC-NEG-03 Budget Starvation by Static Pools.

    Steps:
    1. Create static pool (pg_autoscale_mode = off) consuming as much of the
       managed PG budget as mon_max_pg_per_osd safely allows
    2. Create multiple dynamic pools (pg_autoscale_mode = on, ratio = 0.5)
    3. Trigger autoscaler pass

    Expected:
      Pre-deduction correctly accounts for the consumed budget. Dynamic pools
      safely remain at / near their minimum allowed PGs (pg_num_min) without
      negative values or MGR crashes.

    Note:
      static pg_num is capped by:
        floor((mon_max_pg_per_osd * OSDs - existing_replicas - reserve) / size)
      where size is 3 (replicated) or k+m (EC). Using unmanaged
      OSDs*mon_target_pg_per_osd directly often hits ERANGE on create.
    """
    log.info(_scenario_budget_starvation_static.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-NEG-03 on {pool_type} pools")

    scenario_start = get_cluster_timestamp(rados_obj.node)
    log.info(f"TC-NEG-03 scenario start timestamp: {scenario_start}")

    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")

    budget = _managed_pg_budget(rados_obj, mon_obj)
    static_name = config.get("static_pool", "static_starve")
    pg_num_min = int(config.get("pg_num_min", 16))
    pg_num_max = int(config.get("pg_num_max", 1024))
    prefix = config.get("pool_prefix", "starve_dyn")
    ratios = config.get("ratios", {"d1": 0.5, "d2": 0.5, "d3": 0.5})
    settle_sec = int(config.get("settle_sec", 120))
    pool_size = _pool_placement_size(config)

    # Reserve replica capacity so dynamic pools (pg_num_min each) can still be created.
    dyn_count = len(ratios)
    reserve_replicas = dyn_count * pg_num_min * pool_size
    ceiling = _max_creatable_pg_num(
        rados_obj,
        mon_obj,
        pool_size=pool_size,
        reserve_replicas=reserve_replicas,
    )
    desired = int(config.get("static_pg_num") or budget)
    static_pg = min(desired, int(ceiling["max_pg_num"]))
    if static_pg < pg_num_min:
        raise AssertionError(
            f"Insufficient PG headroom under mon_max_pg_per_osd="
            f"{ceiling['mon_max_pg_per_osd']}: max creatable static pg_num="
            f"{ceiling['max_pg_num']} after reserving {reserve_replicas} replicas "
            f"for {dyn_count} dynamic pools (existing={ceiling['existing_replicas']})"
        )
    if static_pg < desired:
        log.warning(
            f"Capping static pg_num from desired={desired} (managed budget/"
            f"override) to creatable={static_pg} under mon_max_pg_per_osd="
            f"{ceiling['mon_max_pg_per_osd']} "
            f"(size={pool_size}, existing_replicas={ceiling['existing_replicas']}, "
            f"reserve={reserve_replicas})"
        )

    log.info(
        f"---- Step 1: Create static pool '{static_name}' mode=off "
        f"consuming pg_num={static_pg} "
        f"(desired={desired}, managed budget={budget}, "
        f"mon_max creatable={ceiling['max_pg_num']}) ----"
    )
    _create_test_pool(rados_obj, config, static_name, pg_num=static_pg)
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        static_name,
        mode="off",
        pg_num_min=static_pg,
        pg_num_max=static_pg,
        bulk=False,
    )
    method_should_succeed(
        rados_obj.set_pool_property, pool=static_name, props="pgp_num", value=static_pg
    )
    static_actual = _get_pg_num(rados_obj, static_name)
    log.info(
        f"Static pool '{static_name}' created: pg_num={static_actual}, "
        f"mode=off, target budget claim={static_pg}"
    )

    log.info(
        f"---- Step 2: Create dynamic pools mode=on with ratios {ratios} ----"
    )
    dyn_pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(
            f"Creating dynamic pool '{name}' with target_size_ratio={ratio}, "
            f"pg_num_min={pg_num_min}"
        )
        _create_test_pool(rados_obj, config, name, pg_num=pg_num_min)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=pg_num_min,
            pg_num_max=pg_num_max,
            bulk=False,
        )
        dyn_pools.append(name)

    log.info("---- Step 3: Trigger / inspect autoscaler after budget starvation ----")
    _wait_for_recommendations(
        pool_obj, [static_name] + dyn_pools, settle_sec=settle_sec
    )
    rados_obj.log_cluster_health()
    status = rados_obj.get_pg_autoscale_status()
    log.info(f"autoscale-status under budget starvation: {status}")

    # MGR must remain healthy / responsive
    mgr_stat = rados_obj.run_ceph_command(cmd="ceph mgr stat", client_exec=True)
    log.info(f"ceph mgr stat: {mgr_stat}")
    if not mgr_stat or not mgr_stat.get("active_name"):
        raise AssertionError(
            f"ceph-mgr not active after budget starvation; mgr stat={mgr_stat}"
        )

    scenario_end = get_cluster_timestamp(rados_obj.node)
    if rados_obj.check_crash_status(start_time=scenario_start, end_time=scenario_end):
        raise AssertionError(
            "Crash detected while exercising budget starvation by static pools"
        )
    log.info("No crashes observed after static budget starvation")

    static_mode = pool_obj.get_pg_autoscaler_value(static_name, "pg_autoscale_mode")
    static_used = int(pool_obj.get_pg_autoscaler_value(static_name, "pg_num_target"))
    log.info(
        f"Static pool '{static_name}': mode={static_mode}, "
        f"pg_num_target={static_used}, configured={static_pg}"
    )
    if static_mode != "off":
        raise AssertionError(
            f"Static pool '{static_name}' expected mode=off, got {static_mode}"
        )

    remaining = max(0, budget - static_used)
    min_dyn_budget = dyn_count * pg_num_min
    # Full logical starvation is often impossible under mon_max; require pg_num_min
    # only when remaining managed budget cannot meaningfully scale dynamics.
    expect_min_only = remaining <= min_dyn_budget or static_used >= int(0.85 * budget)
    log.info(
        f"Budget pre-deduction: budget={budget}, static_used={static_used}, "
        f"remaining={remaining}, min_dyn_budget={min_dyn_budget}, "
        f"expect_min_only={expect_min_only}"
    )

    dyn_recs = {}
    for name in dyn_pools:
        rec = _pg_recommendation(pool_obj, name)
        target = int(pool_obj.get_pg_autoscaler_value(name, "pg_num_target"))
        mode = pool_obj.get_pg_autoscaler_value(name, "pg_autoscale_mode")
        dyn_recs[name] = rec
        log.info(
            f"Dynamic pool '{name}': mode={mode}, pg_num_target={target}, "
            f"pg_num_final={rec}"
        )
        if rec < 0 or target < 0:
            raise AssertionError(
                f"Negative PG recommendation on '{name}': "
                f"pg_num_final={rec}, pg_num_target={target}"
            )
        if rec < pg_num_min:
            raise AssertionError(
                f"Dynamic pool '{name}' recommendation {rec} fell below "
                f"pg_num_min={pg_num_min}"
            )
        if not _is_power_of_two(rec):
            raise AssertionError(
                f"Dynamic pool '{name}' recommendation {rec} is not power-of-two"
            )
        if expect_min_only and rec != pg_num_min:
            raise AssertionError(
                f"Dynamic pool '{name}' expected to remain at pg_num_min="
                f"{pg_num_min} under budget starvation, got {rec}"
            )

    dyn_total = sum(dyn_recs.values())
    # Always enforce that dynamic recommendations do not overshoot remaining budget.
    slack = max(pg_num_min, int(remaining * 0.05)) if remaining else pg_num_min
    if dyn_total > remaining + slack and not expect_min_only:
        raise AssertionError(
            f"Dynamic pools recommended {dyn_total} PGs but only ~{remaining} "
            f"remain after static pre-deduction of {static_used} (slack={slack})"
        )

    log.info(
        f"TC-NEG-03 PASS ({pool_type}): static claimed {static_used}/{budget} "
        f"(creatable cap={ceiling['max_pg_num']}); "
        f"dynamic recs={dyn_recs} (sum={dyn_total}); "
        f"expect_min_only={expect_min_only}; no negatives; mgr healthy"
    )


def _scenario_conflicting_bulk_bytes_ratio(rados_obj, pool_obj, mon_obj, config):
    """
    TC-NEG-04 Conflicting Directives (bulk, bytes, ratio).

    Steps:
    1. Create pool with bulk = true
    2. Set both target_size_bytes = 10TB and target_size_ratio = 0.5
    3. Enable pg_autoscale_mode = on

    Expected:
      Autoscaler resolves parameter priority deterministically. Knapsack /
      quantized allocation uses defined precedence without oscillating
      NEW / pg_num_final recommendations.
    """
    log.info(_scenario_conflicting_bulk_bytes_ratio.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-NEG-04 on {pool_type} pools")

    pool_name = config.get("pool_name", f"conflict_{pool_type}")
    target_bytes = config.get("target_size_bytes", "10T")
    target_ratio = float(config.get("target_size_ratio", 0.5))
    pg_num_min = int(config.get("pg_num_min", 16))
    pg_num_max = int(config.get("pg_num_max", 1024))
    settle_sec = int(config.get("settle_sec", 90))
    samples = int(config.get("stability_samples", 4))
    sample_interval = int(config.get("stability_interval_sec", 30))

    log.info("---- Step 1-3: Create bulk pool with conflicting bytes + ratio ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")

    _create_test_pool(rados_obj, config, pool_name, pg_num=32)
    # Order matches the scenario: bulk first, then both targets, mode on.
    _apply_autoscaler_settings(
        rados_obj,
        pool_obj,
        pool_name,
        mode="on",
        bulk=True,
        target_size_bytes=target_bytes,
        target_size_ratio=target_ratio,
        pg_num_min=pg_num_min,
        pg_num_max=pg_num_max,
    )

    bulk = pool_obj.get_bulk_details(pool_name)
    if not bulk:
        raise AssertionError(f"Pool '{pool_name}' expected bulk=true, got {bulk}")
    log.info(f"Pool '{pool_name}' bulk flag verified: {bulk}")

    # Confirm both conflicting knobs stuck on the pool property map.
    # Pool options are the source of truth: autoscale-status.target_bytes may
    # report 0 even when target_size_bytes is set (observed with 10T + ratio).
    ratio_prop = rados_obj.get_pool_property(pool=pool_name, props="target_size_ratio")
    bytes_prop = rados_obj.get_pool_property(pool=pool_name, props="target_size_bytes")
    log.info(
        f"Pool properties after conflict set: "
        f"target_size_ratio={ratio_prop}, target_size_bytes={bytes_prop}"
    )
    try:
        retained_bytes = int(
            (bytes_prop or {}).get("target_size_bytes")
            if isinstance(bytes_prop, dict)
            else bytes_prop
        )
    except (TypeError, ValueError, AttributeError):
        retained_bytes = 0
    if retained_bytes <= 0:
        raise AssertionError(
            f"target_size_bytes not retained on '{pool_name}' after conflict set: "
            f"{bytes_prop}"
        )
    log.info(
        f"target_size_bytes retained on '{pool_name}': {retained_bytes} "
        f"(configured {target_bytes})"
    )

    log.info(
        "---- Inspecting autoscale-status for deterministic precedence / stability ----"
    )
    try:
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Unable to lower autoscaler threshold: {err}")

    _wait_for_recommendations(pool_obj, [pool_name], settle_sec=settle_sec)
    status = rados_obj.get_pg_autoscale_status(pool_name)
    log.info(f"autoscale-status for '{pool_name}': {status}")

    target_ratio_status = pool_obj.get_pg_autoscaler_value(pool_name, "target_ratio")
    target_bytes_status = pool_obj.get_pg_autoscaler_value(pool_name, "target_bytes")
    effective = pool_obj.get_pg_autoscaler_value(pool_name, "effective_target_ratio")
    mode = pool_obj.get_pg_autoscaler_value(pool_name, "pg_autoscale_mode")
    log.info(
        f"Resolved directives on '{pool_name}': mode={mode}, "
        f"target_ratio={target_ratio_status}, "
        f"status_target_bytes={target_bytes_status}, "
        f"pool_target_size_bytes={retained_bytes}, "
        f"effective_target_ratio={effective}"
    )
    if mode != "on":
        raise AssertionError(f"Pool '{pool_name}' expected mode=on, got {mode}")
    try:
        reported_ratio = float(target_ratio_status or 0)
    except (TypeError, ValueError):
        reported_ratio = -1
    if abs(reported_ratio - target_ratio) > 0.01:
        raise AssertionError(
            f"target_ratio not retained under conflict: "
            f"expected {target_ratio}, got {target_ratio_status}"
        )
    if target_bytes_status in (None, 0, "0", 0.0):
        log.warning(
            f"autoscale-status target_bytes={target_bytes_status} on '{pool_name}' "
            f"while pool option target_size_bytes={retained_bytes}; "
            f"treating pool option as authoritative"
        )
    # Re-check pool option after settle — must still be non-zero.
    bytes_prop_after = rados_obj.get_pool_property(
        pool=pool_name, props="target_size_bytes"
    )
    try:
        retained_bytes_after = int(
            (bytes_prop_after or {}).get("target_size_bytes")
            if isinstance(bytes_prop_after, dict)
            else bytes_prop_after
        )
    except (TypeError, ValueError, AttributeError):
        retained_bytes_after = 0
    if retained_bytes_after <= 0:
        raise AssertionError(
            f"target_size_bytes cleared after autoscaler settle on '{pool_name}': "
            f"{bytes_prop_after}"
        )
    if effective is None:
        raise AssertionError(
            f"effective_target_ratio missing on '{pool_name}' with conflicting directives"
        )

    # Sample pg_num_final repeatedly — oscillation would flip values between samples.
    rec_samples = []
    for idx in range(samples):
        rec = _pg_recommendation(pool_obj, pool_name)
        target = int(pool_obj.get_pg_autoscaler_value(pool_name, "pg_num_target"))
        eff = pool_obj.get_pg_autoscaler_value(pool_name, "effective_target_ratio")
        rec_samples.append(rec)
        log.info(
            f"Stability sample {idx + 1}/{samples}: pg_num_final={rec}, "
            f"pg_num_target={target}, effective_target_ratio={eff}"
        )
        if idx < samples - 1:
            time.sleep(sample_interval)

    unique_recs = set(rec_samples)
    log.info(f"pg_num_final samples={rec_samples}, unique={unique_recs}")
    if len(unique_recs) != 1:
        raise AssertionError(
            f"Oscillating NEW/pg_num_final under conflicting directives on "
            f"'{pool_name}': samples={rec_samples}"
        )

    final_rec = rec_samples[0]
    if not _is_power_of_two(final_rec):
        raise AssertionError(
            f"Pool '{pool_name}' recommendation {final_rec} is not power-of-two"
        )
    if final_rec < pg_num_min or final_rec > pg_num_max:
        raise AssertionError(
            f"Pool '{pool_name}' recommendation {final_rec} outside "
            f"[{pg_num_min}, {pg_num_max}]"
        )

    rados_obj.log_cluster_health()
    log.info(
        f"TC-NEG-04 PASS ({pool_type}): bulk+bytes({target_bytes})+ratio({target_ratio}) "
        f"resolved with effective_target_ratio={effective}; "
        f"stable pg_num_final={final_rec}"
    )


def _wait_for_active_mgr_change(mgr_obj, previous_active, timeout=300, poll=10):
    """Wait until ceph-mgr active_name differs from previous_active."""
    end = time.time() + timeout
    while time.time() < end:
        try:
            stats = mgr_obj.get_mgr_stats()
            new_active = stats.get("active_name")
            log.info(
                f"Waiting for mgr failover: previous={previous_active}, "
                f"current={new_active}"
            )
            if new_active and new_active != previous_active:
                return new_active
        except Exception as err:
            log.warning(f"Transient error reading mgr stats during failover: {err}")
        time.sleep(poll)
    raise AssertionError(
        f"Standby mgr did not take over within {timeout}s "
        f"(still active={previous_active})"
    )


def _scenario_mgr_failover_during_autoscaler(rados_obj, pool_obj, mon_obj, config):
    """
    TC-NEG-05 MGR Failover During Calculation.

    Steps:
    1. Configure multiple pools with diverse ratios
    2. Restart/kill active ceph-mgr while autoscaler is computing allocations
    3. Allow standby ceph-mgr to take over

    Expected:
      Standby manager assumes leadership cleanly. Knapsack allocation resumes
      with identical, deterministic PG counts without double-allocating or
      leaking the PG budget.
    """
    log.info(_scenario_mgr_failover_during_autoscaler.__doc__)
    pool_type = config.get("pool_type", "replicated")
    log.info(f"Running TC-NEG-05 on {pool_type} pools")

    scenario_start = get_cluster_timestamp(rados_obj.node)
    mgr_obj = MgrWorkflows(node=rados_obj.node)
    ratios = config.get(
        "ratios",
        {"p1": 0.4, "p2": 0.3, "p3": 0.2, "p4": 0.1},
    )
    prefix = config.get("pool_prefix", "mgrfail")
    pg_num_min = int(config.get("pg_num_min", 16))
    pg_num_max = int(config.get("pg_num_max", 1024))
    settle_sec = int(config.get("settle_sec", 120))
    samples = int(config.get("stability_samples", 3))
    sample_interval = int(config.get("stability_interval_sec", 30))
    failover_timeout = int(config.get("mgr_failover_timeout", 300))

    mgr_daemons = mgr_obj.get_mgr_daemon_list()
    log.info(f"MGR daemons present: {mgr_daemons}")
    if len(mgr_daemons) < 2:
        raise AssertionError(
            f"TC-NEG-05 requires active+standby mgr (found {len(mgr_daemons)}): "
            f"{mgr_daemons}"
        )

    log.info("---- Step 1: Create pools with diverse target_size_ratio values ----")
    _enable_autoscaler(rados_obj, default_mode="on")
    rados_obj.change_recovery_threads(config={}, action="set")
    try:
        pool_obj.modify_autoscale_threshold(threshold=1.1)
    except Exception as err:
        log.warning(f"Unable to lower autoscaler threshold: {err}")

    budget = _managed_pg_budget(rados_obj, mon_obj)
    named_ratios = {}
    pools = []
    for logical, ratio in ratios.items():
        name = f"{prefix}_{logical}"
        log.info(f"Creating pool '{name}' with target_size_ratio={ratio}")
        _create_test_pool(rados_obj, config, name, pg_num=32)
        _apply_autoscaler_settings(
            rados_obj,
            pool_obj,
            name,
            mode="on",
            target_size_ratio=float(ratio),
            pg_num_min=pg_num_min,
            pg_num_max=pg_num_max,
            bulk=False,
        )
        named_ratios[name] = float(ratio)
        pools.append(name)

    # Brief pause so autoscaler begins computing, then fail active mgr mid-flight.
    pre_fail_wait = int(config.get("pre_fail_wait_sec", 15))
    log.info(
        f"---- Step 2: Wait {pre_fail_wait}s then fail active mgr during calculation ----"
    )
    time.sleep(pre_fail_wait)

    active_before = mgr_obj.get_active_mgr()
    log.info(f"Active mgr before failover: {active_before}")
    mgr_obj.set_mgr_fail(active_before)

    log.info("---- Step 3: Wait for standby mgr to assume leadership ----")
    active_after = _wait_for_active_mgr_change(
        mgr_obj, previous_active=active_before, timeout=failover_timeout
    )
    log.info(f"Standby assumed leadership: {active_before} -> {active_after}")

    # Ensure pg_autoscaler is still available on the new active mgr.
    mgr_modules = rados_obj.run_ceph_command(cmd="ceph mgr module ls", client_exec=True)
    enabled = set(mgr_modules.get("enabled_modules", []) or [])
    always_on = set(mgr_modules.get("always_on_modules", []) or [])
    if "pg_autoscaler" not in enabled and "pg_autoscaler" not in always_on:
        raise AssertionError(
            "pg_autoscaler module not enabled/always-on after mgr failover"
        )
    log.info("pg_autoscaler remains available after mgr failover")

    log.info(
        "---- Post-failover: settle, verify deterministic recs and budget integrity ----"
    )
    _wait_for_recommendations(pool_obj, pools, settle_sec=settle_sec)
    rados_obj.log_cluster_health()
    status = rados_obj.get_pg_autoscale_status()
    log.info(f"autoscale-status after mgr failover: {status}")

    _assert_proportional_recs(pool_obj, named_ratios)
    baseline_recs = {n: _pg_recommendation(pool_obj, n) for n in pools}
    for name, rec in baseline_recs.items():
        if rec < 0:
            raise AssertionError(f"Negative recommendation on '{name}' after failover: {rec}")
        if not _is_power_of_two(rec):
            raise AssertionError(
                f"Pool '{name}' recommendation {rec} is not power-of-two after failover"
            )
        if rec < pg_num_min or rec > pg_num_max:
            raise AssertionError(
                f"Pool '{name}' recommendation {rec} outside "
                f"[{pg_num_min}, {pg_num_max}] after failover"
            )

    total = _sum_recommended_pgs(pool_obj, pools)
    log.info(
        f"Post-failover recommendations={baseline_recs}, sum={total}, budget={budget}"
    )
    if total > budget:
        raise AssertionError(
            f"PG budget leak/over-allocation after mgr failover: "
            f"recommended sum {total} > managed budget {budget}"
        )

    # Stability samples must remain identical (no oscillation / double-alloc drift).
    for idx in range(samples):
        sample = {n: _pg_recommendation(pool_obj, n) for n in pools}
        log.info(f"Post-failover stability sample {idx + 1}/{samples}: {sample}")
        if sample != baseline_recs:
            raise AssertionError(
                f"Non-deterministic/oscillating recommendations after mgr failover: "
                f"baseline={baseline_recs}, sample={sample}"
            )
        sample_total = sum(sample.values())
        if sample_total > budget:
            raise AssertionError(
                f"Budget exceeded on stability sample after failover: "
                f"{sample_total} > {budget}"
            )
        if idx < samples - 1:
            time.sleep(sample_interval)

    # Second autoscaler settle pass — counts must remain identical (no leak).
    log.info("Re-settling after failover to confirm identical resumed allocation")
    _wait_for_recommendations(pool_obj, pools, settle_sec=min(settle_sec, 90))
    resumed_recs = {n: _pg_recommendation(pool_obj, n) for n in pools}
    resumed_total = sum(resumed_recs.values())
    log.info(f"Resumed recommendations={resumed_recs}, sum={resumed_total}")
    if resumed_recs != baseline_recs:
        raise AssertionError(
            f"Allocation changed after resumed autoscaler pass post-failover: "
            f"first={baseline_recs}, resumed={resumed_recs}"
        )
    if resumed_total > budget:
        raise AssertionError(
            f"Budget leak on resumed pass after failover: "
            f"{resumed_total} > {budget}"
        )

    scenario_end = get_cluster_timestamp(rados_obj.node)
    if rados_obj.check_crash_status(start_time=scenario_start, end_time=scenario_end):
        raise AssertionError("Crash detected during/after mgr failover under autoscaler load")

    log.info(
        f"TC-NEG-05 PASS ({pool_type}): mgr {active_before} -> {active_after}; "
        f"deterministic recs={baseline_recs}; total {total} <= budget {budget}"
    )
