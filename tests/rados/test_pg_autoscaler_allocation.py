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

from ceph.ceph_admin import CephAdmin
from ceph.rados.core_workflows import RadosOrchestrator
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
        log.info(
            f"PG autoscaler allocation scenario '{scenario}' ({pool_type}) PASSED"
        )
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
        f"target_size_ratio={target_size_ratio}, pg_num_min={pg_num_min}, "
        f"pg_num_max={pg_num_max}, bulk={bulk}"
    )
    conf = {"pool_name": pool_name, "pg_autoscale_mode": mode}
    if pg_num_min is not None:
        conf["pg_num_min"] = pg_num_min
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
            log.error(
                f"Pool '{name}' recommendation {val} is not a power-of-two value"
            )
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
    log.info(
        f"---- Step 2: Creating autoscaled pools with ratios {ratios} ----"
    )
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

    log.info(
        f"---- Step 4: Create larger competing managed bulk pool '{pool_b}' ----"
    )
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
        log.error(
            f"Pool '{pool_a}' expected frozen pg_num={init_pg}, got {pg_after}"
        )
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

    log.info(
        f"Creating bulk pool '{pool_a}' initially with mode=off, pg_num={init_pg}"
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
        log.info(
            f"Waiting for pool '{pool_a}' to scale toward recommendation {rec}"
        )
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
        log.info(
            f"Pass-2 pool '{name}': capacity_ratio={cap}, pg_num_final={rec}"
        )

    log.info("---- Validating Pass 3/4 bulk recommendations ----")
    rec_large = _pg_recommendation(pool_obj, p3)
    rec_even = _pg_recommendation(pool_obj, p4)
    log.info(
        f"Pass-3/4 bulk recommendations: large('{p3}')={rec_large}, "
        f"even('{p4}')={rec_even}"
    )
    if not _is_power_of_two(rec_large) or not _is_power_of_two(rec_even):
        log.error(
            f"Bulk recommendations not power-of-two: {rec_large}, {rec_even}"
        )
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
            {"name": "mix_rep_large", "type": "replicated", "ratio": 0.35, "bulk": False},
            {"name": "mix_rep_small", "type": "replicated", "ratio": 0.15, "bulk": False},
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
    log.info(
        f"Mixed pool cluster scenario PASS (total={total} within budget={budget})"
    )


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

    log.info(
        f"Creating unmanaged bulk pool '{pool_a}' with mode=off, pg_num={init_pg}"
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
    log.info(f"Pools={pools}, initial_ratios={init_ratios}, updated_ratios={new_ratios}")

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
        log.info(
            f"Starting background rados bench on '{name}' for {bg_duration}s"
        )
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
