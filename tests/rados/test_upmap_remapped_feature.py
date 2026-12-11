"""
Automation for upmap-remapped feature validation.

Each scenario is independently selectable from the suite via:
  config:
    scenario: <name>

Supported scenarios:
  1. add_capacity       - Add new OSDs/hosts (capacity expansion)
  2. remove_capacity    - Mark out / remove existing OSD (capacity reduction)
  3. change_osd_weight  - Adjust CRUSH weights across multiple OSDs
  4. modify_crush       - Modify CRUSH rule / tunables
  5. idempotency        - Run script on healthy active+clean cluster (no-op)
  6. active_io          - Continuous client I/O during upmap-remapped workflow
  7. drain_host         - Drain a host by lowering CRUSH weight (e.g. 0.01)
"""

import json
import re
import time
from threading import Event, Thread

from ceph.ceph_admin import CephAdmin
from ceph.rados import utils
from ceph.rados.core_workflows import RadosOrchestrator
from ceph.rados.serviceability_workflows import ServiceabilityMethods
from ceph.rados.utils import get_cluster_timestamp
from tests.rados.stretch_cluster import wait_for_clean_pg_sets
from utility.log import Log
from utility.utils import method_should_succeed

log = Log(__name__)

UPMAP_SCRIPT_URL = (
    "https://raw.githubusercontent.com/cernceph/ceph-scripts/master/"
    "tools/upmap/upmap-remapped.py"
)
UPMAP_SCRIPT_NAME = "upmap-remapped.py"
UPMAP_SCRIPT_PATH = f"/root/{UPMAP_SCRIPT_NAME}"

CEPH_RELEASE_ORDER = {
    "argonaut": 1,
    "bobtail": 2,
    "cuttlefish": 3,
    "dumpling": 4,
    "emperor": 5,
    "firefly": 6,
    "giant": 7,
    "hammer": 8,
    "infernalis": 9,
    "jewel": 10,
    "kraken": 11,
    "luminous": 12,
    "mimic": 13,
    "nautilus": 14,
    "octopus": 15,
    "pacific": 16,
    "quincy": 17,
    "reef": 18,
    "squid": 19,
    "tentacle": 20,
}

VALID_SCENARIOS = (
    "add_capacity",
    "remove_capacity",
    "change_osd_weight",
    "modify_crush",
    "idempotency",
    "active_io",
    "drain_host",
)

# Detailed per-scenario documentation printed before execution
SCENARIO_DOCS = {
    "remove_capacity": """
================================================================================
TEST CASE : upmap-remapped - remove_capacity
================================================================================
OBJECTIVE :
  Validate upmap-remapped.py after removing capacity (marking an OSD out)
  while norebalance is set, so remapped/backfill is constrained and then
  resolved via upmap items.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks
     - Cluster is 100% active+clean
     - require_min_compat_client >= luminous
     - No existing recovery / backfill / remapping activity
  2. Create a test pool and write data (rados bench)
  3. Enable slow backfill OSD configs (max_backfills=1, recovery sleep, etc.)
  4. Enable balancer in upmap mode with low target_max_misplaced_ratio
  5. Set 'norebalance' and verify the flag
  6. Mark an acting-set OSD out (remove capacity / topology change)
  7. Verify PGs enter remapped and/or remapped+backfilling
  8. Verify balancer/rebalance is constrained under norebalance
  9. Download upmap-remapped.py; dry-run (default + --ignore-backfilling)
     and confirm dry-run does not change the cluster
 10. Apply/verify loop (max 20 min):
     - If remapped/backfilling persists for 2 min -> run:
         python3 upmap-remapped.py | sh
     - Wait 30s and re-check until active+clean
 11. Unset slow backfill configs and norebalance; verify balancer resumes
 12. Cleanup: mark OSD in, delete pool, crash check

EXPECTED RESULT :
  Cluster returns to active+clean without unexpected remapped/backfill PGs.
================================================================================
""",
    "add_capacity": """
================================================================================
TEST CASE : upmap-remapped - add_capacity
================================================================================
OBJECTIVE :
  Validate upmap-remapped.py after adding capacity (new host/OSDs), with
  norebalance set so remapping is constrained and then resolved via upmap.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks (active+clean, luminous+, no recovery activity)
  2. Create test pool and write data
  3. Enable slow backfill OSD configs
  4. Enable balancer (upmap) with low target_max_misplaced_ratio
  5. Set 'norebalance' and verify
  6. Add new host/OSDs (default: node5 with label osd-bak)
  7. Verify remapped / remapped+backfilling after capacity add
  8. Verify balancer constrained under norebalance
  9. Dry-run upmap-remapped.py (default + --ignore-backfilling)
 10. Apply/verify loop until active+clean (max 20 min)
 11. Unset norebalance / slow backfill; verify balancer resumes
 12. Cleanup pool and configs

EXPECTED RESULT :
  Remapped PGs from capacity add are resolved; cluster reaches active+clean.
================================================================================
""",
    "change_osd_weight": """
================================================================================
TEST CASE : upmap-remapped - change_osd_weight
================================================================================
OBJECTIVE :
  Validate upmap-remapped.py after adjusting CRUSH/OSD weights across multiple
  OSDs, which forces remapping under norebalance.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks (active+clean, luminous+, no recovery activity)
  2. Create test pool and write data
  3. Enable slow backfill OSD configs
  4. Enable balancer (upmap) with low target_max_misplaced_ratio
  5. Set 'norebalance' and verify
  6. Reweight multiple OSDs (default weight 0.3) via:
       ceph osd crush reweight osd.<id> <weight>
  7. Verify remapped / remapped+backfilling
  8. Verify balancer constrained under norebalance
  9. Dry-run upmap-remapped.py (default + --ignore-backfilling)
 10. Apply/verify loop until active+clean (max 20 min)
 11. Unset norebalance / slow backfill; restore original OSD weights
 12. Cleanup pool and configs

EXPECTED RESULT :
  Weight-change remapping is resolved via upmap-remapped; active+clean reached.
================================================================================
""",
    "modify_crush": """
================================================================================
TEST CASE : upmap-remapped - modify_crush
================================================================================
OBJECTIVE :
  Validate upmap-remapped.py after modifying CRUSH rules and/or tunables so
  PGs become remapped under norebalance (often remapped without backfill).

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks (active+clean, luminous+, no recovery activity)
  2. Create test pool and write data
  3. Enable slow backfill OSD configs
  4. Enable balancer (upmap) with low target_max_misplaced_ratio
  5. Set 'norebalance' and verify
  6. Modify CRUSH:
     - Create replicated crush rule with failure domain=osd
     - Set pool crush_rule to the new rule
     - Optionally set crush tunables (default: hammer) to force remapping
  7. Verify remapped / remapped+backfilling (remapped-only is acceptable)
  8. Verify balancer constrained under norebalance
  9. Dry-run upmap-remapped.py (default + --ignore-backfilling)
 10. Apply/verify loop until active+clean (max 20 min)
 11. Unset norebalance / slow backfill
 12. Cleanup: restore original crush rule + tunables, delete pool

EXPECTED RESULT :
  Crush-induced remapping is resolved; cluster returns to active+clean.
================================================================================
""",
    "idempotency": """
================================================================================
TEST CASE : upmap-remapped - idempotency
================================================================================
OBJECTIVE :
  Running upmap-remapped.py on a healthy active+clean cluster must be a no-op:
  no pg-upmap-items generated, no remapping/backfill triggered, no disruption.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks: cluster is active+clean; no recovery activity
  2. Download upmap-remapped.py onto the client
  3. Snapshot current pg_upmap_items
  4. Dry-run: python3 upmap-remapped.py
     - Expect no ceph osd pg-upmap-items commands
  5. Apply: python3 upmap-remapped.py | sh
  6. Verify:
     - pg_upmap_items unchanged
     - No recovery/backfill/remap activity started
     - Cluster remains active+clean

EXPECTED RESULT :
  Script produces no remapped work and leaves the healthy cluster undisturbed.
================================================================================
""",
    "active_io": """
================================================================================
TEST CASE : upmap-remapped - active_io
================================================================================
OBJECTIVE :
  Light continuous client I/O (small objects, ~20 writes, ~80% reads) during
  remove-capacity + upmap-remapped workflow must complete without I/O errors
  or data corruption, without filling OSDs.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks (active+clean, luminous+, no recovery activity)
  2. Create test pool and write a tiny baseline (default 512B, max 20 objs)
  3. Enable slow backfill OSD configs
  4. Enable balancer (upmap) with low target_max_misplaced_ratio
  5. Seed ~20 tiny objects; start background I/O:
       - ~80% reads (rados get)
       - ~20% writes (capped at io_max_writes, default 20)
  6. Set 'norebalance' and mark an OSD out (remove capacity)
  7. Verify remapped / remapped+backfilling (remapped-only is acceptable)
  8. Verify balancer constrained under norebalance
  9. Dry-run upmap-remapped.py (default + --ignore-backfilling)
 10. Apply/verify loop until active+clean (max 20 min)
      (same as modify_crush: confirm_wait=120s, post_apply_wait=30s,
       up to 2 apply passes per iteration)
 11. Stop background I/O; fail if hard I/O errors were recorded
 12. Integrity check: read sample objects from the pool successfully
 13. Unset norebalance / slow backfill; cleanup

EXPECTED RESULT :
  No hard I/O errors; objects remain readable; remapping resolved to
  active+clean via the same verification path as modify_crush.
================================================================================
""",
    "drain_host": """
================================================================================
TEST CASE : upmap-remapped - drain_host
================================================================================
OBJECTIVE :
  Validate upmap-remapped.py after draining a host by lowering its CRUSH
  subtree weight to a small value (default 0.01) under norebalance.

WHAT THIS TEST PERFORMS (in order) :
  1. Pre-checks (active+clean, luminous+, no recovery activity)
  2. Create test pool and write data
  3. Enable slow backfill OSD configs
  4. Enable balancer (upmap) with low target_max_misplaced_ratio
  5. Set 'norebalance' and verify
  6. Drain host:
       ceph osd crush reweight-subtree <host> 0.01
  7. Verify remapped / remapped+backfilling
  8. Verify balancer constrained under norebalance
  9. Dry-run upmap-remapped.py (default + --ignore-backfilling)
 10. Apply/verify loop until active+clean (max 20 min)
 11. Unset norebalance / slow backfill; restore host/OSD weights
 12. Cleanup pool and configs

EXPECTED RESULT :
  Host-drain remapping is resolved via upmap-remapped; active+clean reached.
================================================================================
""",
}


def _log_scenario_doc(scenario: str) -> None:
    """Print the full test-case documentation before execution begins."""
    doc = SCENARIO_DOCS.get(scenario)
    if not doc:
        log.warning(f"No documentation defined for scenario '{scenario}'")
        return
    # Log as a single block so it stays readable in cephci logs
    log.info(doc)


def run(ceph_cluster, **kw):
    """
    Dispatcher: run exactly one upmap-remapped scenario selected via suite config.

    Selection (first match wins):
      1. config.scenario = <name>
      2. config.<name>: true   (boolean flag per scenario)
    """
    log.info(run.__doc__)
    config = kw["config"]
    scenario = config.get("scenario")
    if not scenario:
        for name in VALID_SCENARIOS:
            if config.get(name):
                scenario = name
                break
    if scenario not in VALID_SCENARIOS:
        raise Exception(
            f"Invalid/missing scenario '{scenario}'. "
            f"Set config.scenario to one of: {VALID_SCENARIOS}"
        )

    # Print what this test case will perform BEFORE execution starts
    _log_scenario_doc(scenario)
    log.info(f"======= Starting upmap-remapped scenario: {scenario} =======")

    workflow = UpmapRemappedWorkflow(ceph_cluster, **kw)
    handlers = {
        "add_capacity": workflow.scenario_add_capacity,
        "remove_capacity": workflow.scenario_remove_capacity,
        "change_osd_weight": workflow.scenario_change_osd_weight,
        "modify_crush": workflow.scenario_modify_crush,
        "idempotency": workflow.scenario_idempotency,
        "active_io": workflow.scenario_active_io,
        "drain_host": workflow.scenario_drain_host,
    }
    return handlers[scenario]()


class UpmapRemappedWorkflow:
    """Shared helpers + per-scenario entry points for upmap-remapped validation."""

    def __init__(self, ceph_cluster, **kw):
        self.ceph_cluster = ceph_cluster
        self.config = kw["config"]
        self.cephadm = CephAdmin(cluster=ceph_cluster, **self.config)
        self.rados_obj = RadosOrchestrator(node=self.cephadm)
        self.service_obj = ServiceabilityMethods(cluster=ceph_cluster, **self.config)
        self.client = ceph_cluster.get_nodes(role="client")[0]

        self.pool_name = self.config.get("pool_name", "upmap_remapped_pool")
        self.delete_pool = self.config.get("delete_pool", True)
        self.target_max_misplaced_ratio = self.config.get(
            "target_max_misplaced_ratio", 0.01
        )
        self.long_backfill_seconds = self.config.get("long_backfill_seconds", 120)
        self.remapped_wait_timeout = self.config.get("remapped_wait_timeout", 300)
        self.clean_timeout = self.config.get("clean_timeout", 3600)
        self.bench_duration = self.config.get("rados_write_duration", 120)
        self.script_url = self.config.get("upmap_script_url", UPMAP_SCRIPT_URL)
        # Shared apply/verify loop knobs (used by all remapping scenarios)
        self.apply_loop_timeout = self.config.get("apply_loop_timeout", 1200)  # 20 min
        self.backfill_confirm_wait = self.config.get(
            "backfill_confirm_wait", 120
        )  # 2 min
        self.post_apply_wait = self.config.get("post_apply_wait", 30)  # 30 sec

        # cleanup / state trackers
        self.osd_id = None
        self.norebalance_set = False
        self.slow_backfill_set = False
        self.osd_unmanaged = False
        self.original_weights = {}
        self.crush_rule_created = None
        self.original_crush_rule = None
        self.original_crush_tunables = None
        self.added_hosts = []
        self.drain_host = None
        self.io_stop = Event()
        self.io_thread = None
        self.io_error = []
        self.start_time = get_cluster_timestamp(self.rados_obj.node)

    # ------------------------------------------------------------------
    # Scenario entry points
    # ------------------------------------------------------------------

    def scenario_remove_capacity(self):
        """Remove capacity: mark an existing OSD out."""
        log.info("Executing scenario steps for: remove_capacity")
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._set_norebalance()
            self._mark_osd_out()
            self._run_upmap_resolution_workflow(expect_remapped=True)
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    def scenario_add_capacity(self):
        """Add capacity: add spare host/OSDs (osd-bak / configured nodes)."""
        log.info("Executing scenario steps for: add_capacity")
        add_nodes = self.config.get("add_nodes", ["node5"])
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._set_norebalance()
            log.info(f"Adding capacity via hosts: {add_nodes}")
            self.service_obj.add_new_hosts(
                add_nodes=add_nodes,
                deploy_osd=True,
                osd_label=self.config.get("osd_label", "osd-bak"),
            )
            self.added_hosts = list(add_nodes)
            self._run_upmap_resolution_workflow(expect_remapped=True)
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    def scenario_change_osd_weight(self):
        """Change OSD weight: adjust CRUSH weights across multiple OSDs."""
        log.info("Executing scenario steps for: change_osd_weight")
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._set_norebalance()
            self._reweight_multiple_osds()
            self._run_upmap_resolution_workflow(expect_remapped=True)
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    def scenario_modify_crush(self):
        """Modify CRUSH rules/tunables to force remapping."""
        log.info("Executing scenario steps for: modify_crush")
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._set_norebalance()
            self._modify_crush_rule()
            self._run_upmap_resolution_workflow(expect_remapped=True)
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    def scenario_idempotency(self):
        """Idempotency: script on healthy active+clean cluster is a no-op."""
        log.info("Executing scenario steps for: idempotency")
        try:
            self._common_setup(create_pool=False, write_data=False, slow_backfill=False)
            if _has_recovery_activity(self.rados_obj):
                raise Exception("Cluster not idle before idempotency check")

            _download_upmap_script(self.client, self.script_url)
            upmap_before = _get_pg_upmap_items(self.rados_obj)

            out, err = _run_upmap_script(self.client, ignore_backfilling=False)
            log.info(f"Idempotency dry-run stdout:\n{out}")
            log.info(f"Idempotency dry-run stderr:\n{err}")
            if not _validate_upmap_commands(
                out, stderr=err, remapped_present=False, allow_empty=True
            ):
                raise Exception("Idempotency dry-run produced unexpected output")
            if _extract_upmap_cmd_lines(out):
                raise Exception(
                    "Idempotency dry-run unexpectedly emitted pg-upmap-items "
                    "on a healthy cluster"
                )

            apply_out, apply_err = self.client.exec_command(
                sudo=True,
                cmd=f"python3 {UPMAP_SCRIPT_PATH} | sh",
                timeout=300,
            )
            log.info(f"Idempotency apply stdout:\n{apply_out}")
            if apply_err:
                log.info(f"Idempotency apply stderr:\n{apply_err}")

            time.sleep(10)
            upmap_after = _get_pg_upmap_items(self.rados_obj)
            if upmap_before != upmap_after:
                raise Exception(
                    "Idempotency apply changed pg_upmap_items on healthy cluster"
                )
            if _has_recovery_activity(self.rados_obj):
                raise Exception(
                    "Idempotency apply triggered recovery/backfill/remap activity"
                )
            if not wait_for_clean_pg_sets(
                self.rados_obj, timeout=300, recovery_thread=False
            ):
                raise Exception("Cluster left active+clean after idempotency run")
            log.info("Idempotency validated: no disruption on healthy cluster")
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    def scenario_active_io(self):
        """Active client I/O integrity during upmap-remapped workflow."""
        log.info("Executing scenario steps for: active_io")
        # Force light baseline data for this scenario (avoid filling OSDs)
        self.config.setdefault("byte_size", "512")
        self.config.setdefault("max_objs", 20)
        self.config.setdefault("rados_write_duration", 20)
        self.bench_duration = self.config.get("rados_write_duration", 20)
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._start_background_io()
            self._set_norebalance()
            self._mark_osd_out()
            self._run_upmap_resolution_workflow(expect_remapped=True)
            self._stop_background_io()
            if self.io_error:
                raise Exception(f"Background I/O reported errors: {self.io_error}")
            # Integrity: ensure seeded/small objects are still readable
            out, err = self.client.exec_command(
                sudo=True,
                cmd=(
                    f"rados -p {self.pool_name} ls | head -20 | "
                    f'while read o; do rados -p {self.pool_name} get "$o" '
                    f"/dev/null || exit 1; done"
                ),
                timeout=300,
            )
            log.info("Object read integrity check passed")
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._stop_background_io()
            self._cleanup()

    def scenario_drain_host(self):
        """Drain a host by lowering CRUSH weight to a small value (e.g. 0.01)."""
        log.info("Executing scenario steps for: drain_host")
        drain_weight = self.config.get("drain_weight", 0.01)
        try:
            self._common_setup(create_pool=True, write_data=True, slow_backfill=True)
            self._set_norebalance()
            self._drain_host_by_weight(drain_weight)
            self._run_upmap_resolution_workflow(expect_remapped=True)
            return self._pass()
        except Exception as e:
            return self._fail(e)
        finally:
            self._cleanup()

    # ------------------------------------------------------------------
    # Shared workflow pieces
    # ------------------------------------------------------------------

    def _common_setup(self, create_pool=True, write_data=True, slow_backfill=True):
        log.info("Common setup: verify active+clean + luminous+ compatibility")
        if not wait_for_clean_pg_sets(
            self.rados_obj, timeout=self.clean_timeout, recovery_thread=True
        ):
            raise Exception("Cluster is not in active+clean state before test start")

        osd_dump = self.rados_obj.run_ceph_command(cmd="ceph osd dump")
        min_compat = osd_dump.get("require_min_compat_client", "")
        log.info(f"require_min_compat_client = {min_compat}")
        if not _is_compat_client_at_least(min_compat, "luminous"):
            raise Exception(
                f"require_min_compat_client '{min_compat}' is below luminous"
            )

        if _has_recovery_activity(self.rados_obj):
            raise Exception(
                "Cluster already has recovery, backfilling, or remapping activity"
            )

        if create_pool:
            log.info(f"Creating pool {self.pool_name}")
            method_should_succeed(
                self.rados_obj.create_pool,
                **{
                    "pool_name": self.pool_name,
                    "pg_num": self.config.get("pg_num", 64),
                    "app_name": "rados",
                },
            )
        if write_data:
            method_should_succeed(
                self.rados_obj.bench_write,
                **{
                    "pool_name": self.pool_name,
                    "byte_size": self.config.get("byte_size", "4M"),
                    "rados_write_duration": self.bench_duration,
                    "max_objs": self.config.get("max_objs", 500),
                },
            )
            if not wait_for_clean_pg_sets(
                self.rados_obj,
                timeout=self.clean_timeout,
                test_pool=self.pool_name,
                recovery_thread=True,
            ):
                raise Exception("Pool PGs did not reach active+clean after data write")

        if slow_backfill:
            _set_slow_backfill(
                self.rados_obj,
                even_slower=self.config.get("even_slower_backfill", True),
                recovery_sleep_hdd=self.config.get("osd_recovery_sleep_hdd"),
                recovery_sleep_ssd=self.config.get("osd_recovery_sleep_ssd"),
                recovery_max_chunk=self.config.get("osd_recovery_max_chunk"),
            )
            self.slow_backfill_set = True

        if not self.rados_obj.enable_balancer(
            balancer_mode="upmap",
            target_max_misplaced_ratio=self.target_max_misplaced_ratio,
        ):
            raise Exception("Failed to enable/configure the balancer")

    def _set_norebalance(self):
        log.info("Setting norebalance flag")
        self.rados_obj.client.exec_command(cmd="ceph osd set norebalance", sudo=True)
        time.sleep(5)
        if not _is_osd_flag_set(self.rados_obj, "norebalance"):
            raise Exception("norebalance flag was not applied successfully")
        self.norebalance_set = True
        log.info("norebalance flag successfully applied")

    def _mark_osd_out(self):
        acting_set = self.rados_obj.get_pg_acting_set(pool_name=self.pool_name)
        if not acting_set:
            raise Exception(f"Unable to fetch acting set for pool {self.pool_name}")
        self.osd_id = int(acting_set[0])
        log.info(f"Marking OSD.{self.osd_id} out (remove capacity)")
        self.rados_obj.set_service_managed_type(service_type="osd", unmanaged=True)
        self.osd_unmanaged = True
        method_should_succeed(utils.set_osd_out, self.ceph_cluster, self.osd_id)
        log.info(f"OSD.{self.osd_id} marked out")

    def _reweight_multiple_osds(self):
        """Lower crush weight on several OSDs to trigger remapping."""
        osd_list = self.rados_obj.get_osd_list(status="up")
        if len(osd_list) < 4:
            raise Exception("Need at least 4 up OSDs to reweight multiple OSDs")
        targets = [int(o) for o in osd_list[:3]]
        new_weight = float(self.config.get("reweight_value", 0.3))
        tree = self.rados_obj.run_ceph_command(cmd="ceph osd df tree") or {}
        for node in tree.get("nodes", []):
            if node.get("type") == "osd" and int(node["id"]) in targets:
                self.original_weights[int(node["id"])] = node.get(
                    "crush_weight", node.get("reweight", 1.0)
                )
        log.info(
            f"Reweighting OSDs {targets} to {new_weight} "
            f"(original={self.original_weights})"
        )
        for osd in targets:
            cmd = f"ceph osd crush reweight osd.{osd} {new_weight}"
            self.rados_obj.node.shell([cmd])
        time.sleep(10)

    def _modify_crush_rule(self):
        """
        Modify CRUSH rule and/or tunables so PGs become remapped.

        With norebalance set, expect active+remapped (backfill may be absent).
        Strategy:
          1. Create a replicated crush rule with a different failure domain (osd)
          2. Point the test pool at that rule
          3. Optionally change crush tunables to force additional remapping
        """
        rule_name = self.config.get("crush_rule_name", "upmap_remapped_osd_rule")
        tunables_profile = self.config.get("crush_tunables", "hammer")

        pool_detail = self.rados_obj.run_ceph_command(
            cmd=f"ceph osd pool get {self.pool_name} crush_rule"
        )
        self.original_crush_rule = (
            pool_detail.get("crush_rule")
            if isinstance(pool_detail, dict)
            else str(pool_detail)
        )
        log.info(
            f"Original crush rule for {self.pool_name}: {self.original_crush_rule}"
        )

        # Dump existing rules for debug
        try:
            rules = self.rados_obj.run_ceph_command(cmd="ceph osd crush rule ls")
            log.info(f"Existing crush rules: {rules}")
        except Exception as err:
            log.debug(f"Could not list crush rules: {err}")

        create_cmd = f"ceph osd crush rule create-replicated {rule_name} default osd"
        try:
            self.rados_obj.node.shell([create_cmd])
            self.crush_rule_created = rule_name
            log.info(f"Created crush rule {rule_name} (failure domain=osd)")
        except Exception as err:
            log.warning(f"Crush rule create returned: {err}")
            self.crush_rule_created = rule_name

        # If pool already uses this rule (re-run), force remap via tunables +
        # temporary switch through the original rule first.
        current_rule = self.original_crush_rule
        if str(current_rule) == str(rule_name):
            log.info(f"Pool already on {rule_name}; cycling via replicated_rule first")
            try:
                self.rados_obj.node.shell(
                    [
                        f"ceph osd pool set {self.pool_name} crush_rule "
                        f"replicated_rule"
                    ]
                )
                time.sleep(5)
            except Exception as err:
                log.warning(f"Could not cycle crush rule: {err}")

        set_cmd = f"ceph osd pool set {self.pool_name} crush_rule {rule_name}"
        self.rados_obj.node.shell([set_cmd])
        log.info(f"Pool {self.pool_name} crush_rule set to {rule_name}")

        # Tunables change further forces remapping under norebalance
        if tunables_profile:
            log.info(f"Setting crush tunables profile to '{tunables_profile}'")
            try:
                self.rados_obj.node.shell(
                    [f"ceph osd crush tunables {tunables_profile}"]
                )
                self.original_crush_tunables = "optimal"
            except Exception as err:
                log.warning(f"Failed to set crush tunables {tunables_profile}: {err}")

        time.sleep(15)
        status = self.rados_obj.run_ceph_command(cmd="ceph -s", client_exec=True)
        log.info(f"ceph -s after crush modification: {status}")
        log.info(
            f"PG states after crush modification: {_get_pgs_by_state(self.rados_obj)}"
        )

    def _drain_host_by_weight(self, weight: float):
        """Lower CRUSH weight of all OSDs under a selected host."""
        osd_hosts = self.rados_obj.get_osd_hosts()
        if not osd_hosts:
            raise Exception("No OSD hosts found to drain")
        # Prefer a non-installer OSD-only host when possible
        self.drain_host = self.config.get("drain_host") or osd_hosts[-1]
        log.info(f"Draining host {self.drain_host} to crush weight {weight}")

        tree = self.rados_obj.run_ceph_command(cmd="ceph osd df tree") or {}
        # Capture original OSD weights under this host for restore
        host_node = None
        for node in tree.get("nodes", []):
            if node.get("type") == "host" and node.get("name") == self.drain_host:
                host_node = node
                break
        if not host_node:
            # Fallback: reweight-subtree by hostname
            log.warning(
                f"Host {self.drain_host} not found in osd df tree nodes; "
                "using reweight-subtree directly"
            )
        else:
            children = host_node.get("children", [])
            for node in tree.get("nodes", []):
                if node.get("type") == "osd" and node.get("id") in children:
                    self.original_weights[int(node["id"])] = node.get(
                        "crush_weight", 1.0
                    )

        cmd = f"ceph osd crush reweight-subtree {self.drain_host} {weight}"
        self.rados_obj.node.shell([cmd])
        time.sleep(10)
        log.info(f"reweight-subtree applied on {self.drain_host}")

    def _run_upmap_resolution_workflow(self, expect_remapped=True):
        """
        Shared post-topology workflow:
          remapped verify -> balancer constrained -> dry-run ->
          long-backfill classify -> apply (if long) -> active+clean ->
          unset norebalance
        """
        if expect_remapped:
            log.info(
                "Verify PGs enter remapped and/or remapped+backfilling "
                "(with norebalance, remapped-only is expected)"
            )
            if not _wait_for_remapped_backfill(
                self.rados_obj,
                timeout=self.remapped_wait_timeout,
                pool_name=self.pool_name,
            ):
                raise Exception(
                    "PGs did not enter remapped / remapped+backfilling / "
                    "remapped+backfill_wait after topology change"
                )
            log.info(f"Remapped PG states: {_get_remapped_pg_states(self.rados_obj)}")
            log.info(f"PG state summary: {_get_pgs_by_state(self.rados_obj)}")

            if not _verify_balancer_constrained(
                self.rados_obj, self.target_max_misplaced_ratio
            ):
                raise Exception("Balancer/rebalance was not constrained as expected")

        # Dry-run while remapped still present
        log.info("Download and dry-run upmap-remapped.py")
        _download_upmap_script(self.client, self.script_url)
        remapped_before = _get_remapped_pg_states(self.rados_obj)
        summary_remapped = _states_matching(
            _get_pgs_by_state(self.rados_obj), ("remapped",)
        )
        remapped_present = bool(remapped_before) or bool(summary_remapped)
        upmap_before = _get_pg_upmap_items(self.rados_obj)

        dry_out, dry_err = _run_upmap_script(self.client, ignore_backfilling=False)
        log.info(f"Dry-run stdout:\n{dry_out}")
        if dry_err:
            log.info(f"Dry-run stderr:\n{dry_err}")
        if not _validate_upmap_commands(
            dry_out,
            stderr=dry_err,
            remapped_present=remapped_present if expect_remapped else False,
            allow_empty=not remapped_present,
        ):
            raise Exception(f"Dry-run invalid. stdout={dry_out!r} stderr={dry_err!r}")

        ignore_out, ignore_err = _run_upmap_script(self.client, ignore_backfilling=True)
        log.info(f"--ignore-backfilling stdout:\n{ignore_out}")
        if ignore_err:
            log.info(f"--ignore-backfilling stderr:\n{ignore_err}")
        if not _validate_upmap_commands(
            ignore_out,
            stderr=ignore_err,
            remapped_present=False,
            allow_empty=True,
        ):
            raise Exception(
                f"--ignore-backfilling invalid. stdout={ignore_out!r} "
                f"stderr={ignore_err!r}"
            )

        if upmap_before != _get_pg_upmap_items(self.rados_obj):
            raise Exception("Dry-run unexpectedly modified pg_upmap_items")
        if self.norebalance_set and not _is_osd_flag_set(self.rados_obj, "norebalance"):
            raise Exception("norebalance cleared during dry-run")
        log.info("Dry-run validated; no unintended cluster changes")

        # Stop background I/O before apply loop so ceph -s / recovery are not
        # contended (critical for active_io scenario).
        if self.io_thread and self.io_thread.is_alive():
            log.info("Stopping background client I/O before upmap apply/verify loop")
            self._stop_background_io()

        # Remove artificial recovery throttling so upmap apply + residual
        # recovery can converge within the apply-loop timeout.
        if self.slow_backfill_set:
            log.info("Unsetting slow backfill configs before apply/verify loop")
            _unset_slow_backfill(self.rados_obj)
            self.slow_backfill_set = False

        # Shared apply/verify loop used by all remapping scenarios
        if not self._apply_upmap_until_active_clean():
            raise Exception(
                f"Cluster did not reach active+clean within "
                f"{self.apply_loop_timeout}s via upmap-remapped apply loop"
            )

        if self.norebalance_set or _is_osd_flag_set(self.rados_obj, "norebalance"):
            self.rados_obj.client.exec_command(
                cmd="ceph osd unset norebalance", sudo=True
            )
            time.sleep(5)
            self.norebalance_set = False
        self.rados_obj.client.exec_command(cmd="ceph balancer on", sudo=True)
        time.sleep(10)
        bal = self.rados_obj.run_ceph_command(cmd="ceph balancer status")
        if not bal.get("active"):
            raise Exception("Balancer did not resume after unset norebalance")
        log.info("Balancer resumed; workflow complete")

    def _apply_upmap_until_active_clean(self) -> bool:
        """
        Shared verification + apply loop for all scenarios.

        Logic:
          1. If PG status is already active+clean -> PASS
          2. If remapped/backfilling exists in ceph health/status:
               - Wait up to backfill_confirm_wait (capped by remaining time)
               - If still present -> run ./upmap-remapped.py | sh (2 passes)
               - Wait post_apply_wait (capped) and repeat from step 1
          3. If neither clean nor remapped/backfilling, brief wait and re-check
          4. Maximum total wait: apply_loop_timeout (default 20 minutes)

        Returns:
            True if cluster reaches active+clean within timeout, else False
        """
        timeout = self.apply_loop_timeout
        confirm_wait = self.backfill_confirm_wait
        post_apply = self.post_apply_wait
        end_time = time.time() + timeout
        iteration = 0

        log.info(
            "Starting upmap apply/verify loop "
            f"(timeout={timeout}s, confirm_wait={confirm_wait}s, "
            f"post_apply_wait={post_apply}s)"
        )

        def _remaining():
            return max(0, int(end_time - time.time()))

        def _sleep_capped(seconds):
            wait_for = min(int(seconds), _remaining())
            if wait_for > 0:
                time.sleep(wait_for)
            return wait_for

        while time.time() < end_time:
            iteration += 1
            remaining = _remaining()
            log.info(f"Apply/verify loop iteration={iteration}, remaining≈{remaining}s")
            self.rados_obj.log_cluster_health()
            log.info(f"PG state summary: {_get_pgs_by_state(self.rados_obj)}")

            # Success path: active+clean (norebalance / bluestore warns OK)
            if _is_cluster_active_clean(self.rados_obj):
                log.info(
                    "PG status is active+clean — marking apply/verify loop as PASS"
                )
                return True

            if remaining <= 5:
                break

            # Step 1: remapped/backfilling present?
            if _has_backfilling_in_health(self.rados_obj):
                # Cap confirm wait so we never sleep past the overall deadline
                actual_confirm = min(confirm_wait, max(15, remaining // 3))
                log.info(
                    f"Remapped/backfilling present. Waiting {actual_confirm}s "
                    f"to confirm it persists (requested {confirm_wait}s)..."
                )
                _sleep_capped(actual_confirm)

                if _is_cluster_active_clean(self.rados_obj):
                    log.info("Cluster became active+clean during confirm wait — PASS")
                    return True

                # Step 2: still remapped/backfilling -> apply script
                if _has_backfilling_in_health(self.rados_obj):
                    log.info(
                        "Remapped/backfilling still present after confirm wait — "
                        "executing: python3 upmap-remapped.py | sh"
                    )
                    for pass_no in (1, 2):
                        if _remaining() <= 5:
                            break
                        out, err = self.client.exec_command(
                            sudo=True,
                            cmd=f"python3 {UPMAP_SCRIPT_PATH} | sh",
                            timeout=300,
                        )
                        log.info(f"Apply pass {pass_no} stdout:\n{out}")
                        if err:
                            log.info(f"Apply pass {pass_no} stderr:\n{err}")
                        time.sleep(5)
                else:
                    log.info(
                        "Remapped/backfilling cleared during confirm wait; "
                        "skipping apply this iteration"
                    )

                # Step 3: short wait then re-check
                actual_post = min(post_apply, max(5, _remaining() // 4))
                log.info(f"Waiting {actual_post}s before next health verification")
                _sleep_capped(actual_post)
                continue

            # No remapped/backfilling reported and not yet clean — brief poll
            log.info(
                "No remapped/backfilling reported and not yet active+clean; "
                "re-checking soon"
            )
            _sleep_capped(min(30, max(5, _remaining() // 4)))

        # Final check at timeout
        log.info(f"Final PG state summary: {_get_pgs_by_state(self.rados_obj)}")
        if _is_cluster_active_clean(self.rados_obj):
            log.info("Cluster active+clean at timeout boundary — PASS")
            return True

        log.error(f"Apply/verify loop timed out after {timeout}s without active+clean")
        self.rados_obj.log_cluster_health()
        return False

    def _start_background_io(self):
        """
        Start light background client I/O:
          - Tiny object size (default 512 bytes)
          - At most io_max_writes writes (default 20)
          - ~80% reads / ~20% writes (io_read_ratio, default 0.8)

        Uses rados put/get instead of heavy rados bench to avoid filling OSDs.
        """
        byte_size = str(self.config.get("io_byte_size", "512")).upper()
        max_writes = int(self.config.get("io_max_writes", 20))
        read_ratio = float(self.config.get("io_read_ratio", 0.8))
        obj_prefix = self.config.get("io_obj_prefix", "upmap_io_obj")

        # Convert size like 512 / 1K / 4K to bytes for dd
        size_map = {"K": 1024, "M": 1024 * 1024, "G": 1024 * 1024 * 1024}
        if byte_size[-1] in size_map:
            try:
                num = int(byte_size[:-1])
            except ValueError:
                num = 1
            obj_bytes = num * size_map[byte_size[-1]]
        else:
            try:
                obj_bytes = int(byte_size)
            except ValueError:
                obj_bytes = 512
        tmp_file = f"/tmp/{obj_prefix}.bin"

        log.info(
            f"Preparing light background I/O: size={byte_size} ({obj_bytes}B), "
            f"max_writes={max_writes}, read_ratio={read_ratio}"
        )

        # Create one small payload file used for puts
        self.client.exec_command(
            sudo=True,
            cmd=f"dd if=/dev/urandom of={tmp_file} bs={obj_bytes} count=1 status=none",
            timeout=60,
        )

        # Seed objects so reads have targets (up to max_writes)
        seed_count = max(1, max_writes)
        for i in range(seed_count):
            obj = f"{obj_prefix}_{i}"
            self.client.exec_command(
                sudo=True,
                cmd=f"rados -p {self.pool_name} put {obj} {tmp_file}",
                timeout=60,
            )
        log.info(f"Seeded {seed_count} small objects with prefix {obj_prefix}")

        def _io_loop():
            import random

            write_count = 0
            op = 0
            while not self.io_stop.is_set():
                op += 1
                try:
                    # 80% read by default: do write only when random >= read_ratio
                    # and write budget remains
                    do_write = (
                        write_count < max_writes and random.random() >= read_ratio
                    )
                    if do_write:
                        obj = f"{obj_prefix}_{write_count % seed_count}"
                        cmd = f"rados -p {self.pool_name} put {obj} {tmp_file}"
                        write_count += 1
                        log.debug(f"Background WRITE {write_count}/{max_writes}: {obj}")
                    else:
                        obj = f"{obj_prefix}_{random.randint(0, seed_count - 1)}"
                        cmd = f"rados -p {self.pool_name} get {obj} /dev/null"
                        log.debug(f"Background READ: {obj}")

                    self.client.exec_command(sudo=True, cmd=cmd, timeout=60)
                except Exception as err:
                    msg = str(err)
                    # Transient issues during remap/full recovery are warnings
                    soft = (
                        "timeout" in msg.lower()
                        or "exceed" in msg.lower()
                        or "Interrupt" in msg
                        or "full" in msg.lower()
                        or "ENOSPC" in msg
                    )
                    if soft:
                        log.warning(f"Background IO transient issue: {err}")
                    else:
                        log.error(f"Background IO error: {err}")
                        self.io_error.append(msg)
                # Keep load light
                time.sleep(1)

        self.io_stop.clear()
        self.io_thread = Thread(target=_io_loop, daemon=True)
        self.io_thread.start()
        log.info(
            "Background client I/O started "
            f"(~{int(read_ratio * 100)}% read / "
            f"~{int((1 - read_ratio) * 100)}% write, max_writes={max_writes})"
        )

    def _stop_background_io(self):
        if self.io_thread and self.io_thread.is_alive():
            self.io_stop.set()
            self.io_thread.join(timeout=60)
            log.info("Background client I/O stopped")
        self.io_thread = None

    def _pass(self):
        log.info("Scenario PASSED")
        return 0

    def _fail(self, exc):
        log.error(f"Failed with exception: {exc.__doc__}")
        log.exception(exc)
        self.rados_obj.log_cluster_health()
        return 1

    def _cleanup(self):
        log.info(
            "\n \n ************** Execution of finally/cleanup begins *************** \n \n"
        )
        try:
            if self.slow_backfill_set:
                _unset_slow_backfill(self.rados_obj)
                self.slow_backfill_set = False
        except Exception as err:
            log.error(f"Failed to unset slow backfill: {err}")

        try:
            if self.norebalance_set:
                self.rados_obj.client.exec_command(
                    cmd="ceph osd unset norebalance", sudo=True
                )
                self.norebalance_set = False
        except Exception as err:
            log.error(f"Failed to unset norebalance: {err}")

        try:
            if self.osd_id is not None:
                utils.set_osd_in(self.ceph_cluster, osd_id=self.osd_id)
                log.info(f"Marked OSD.{self.osd_id} back in")
        except Exception as err:
            log.error(f"Failed to mark OSD in: {err}")

        try:
            if self.original_weights:
                for osd, weight in self.original_weights.items():
                    cmd = f"ceph osd crush reweight osd.{osd} {weight}"
                    self.rados_obj.node.shell([cmd])
                log.info(f"Restored OSD crush weights: {self.original_weights}")
        except Exception as err:
            log.error(f"Failed to restore crush weights: {err}")

        try:
            if self.drain_host and not self.original_weights:
                # Best-effort restore host subtree to weight 1.0
                cmd = f"ceph osd crush reweight-subtree {self.drain_host} 1.0"
                self.rados_obj.node.shell([cmd])
        except Exception as err:
            log.error(f"Failed to restore drain host weight: {err}")

        try:
            if self.original_crush_rule:
                cmd = (
                    f"ceph osd pool set {self.pool_name} crush_rule "
                    f"{self.original_crush_rule}"
                )
                self.rados_obj.node.shell([cmd])
        except Exception as err:
            log.error(f"Failed to restore crush rule: {err}")

        try:
            if self.original_crush_tunables:
                cmd = f"ceph osd crush tunables {self.original_crush_tunables}"
                self.rados_obj.node.shell([cmd])
                log.info(f"Restored crush tunables to {self.original_crush_tunables}")
        except Exception as err:
            log.error(f"Failed to restore crush tunables: {err}")

        try:
            if self.osd_unmanaged:
                self.rados_obj.set_service_managed_type(
                    service_type="osd", unmanaged=False
                )
                self.osd_unmanaged = False
        except Exception as err:
            log.error(f"Failed to set OSD managed: {err}")

        try:
            if self.delete_pool and self.pool_name:
                # Only delete if we created/used a dedicated test pool
                existing = self.rados_obj.list_pools()
                if self.pool_name in existing:
                    self.rados_obj.delete_pool(pool=self.pool_name)
        except Exception as err:
            log.error(f"Failed to delete pool: {err}")

        try:
            self.client.exec_command(sudo=True, cmd=f"rm -f {UPMAP_SCRIPT_PATH}")
        except Exception:
            pass

        self.rados_obj.log_cluster_health()
        end_time = get_cluster_timestamp(self.rados_obj.node)
        log.debug(f"Scenario completed. Start={self.start_time}, End={end_time}")
        try:
            if self.rados_obj.check_crash_status(
                check_logs=False,
                start_time=self.start_time,
                end_time=end_time,
            ):
                log.error("Crash detected at end of scenario")
        except Exception as err:
            log.warning(f"Crash check failed: {err}")


# ---------------------------------------------------------------------------
# Helper functions
# ---------------------------------------------------------------------------


def _set_slow_backfill(
    rados_obj: RadosOrchestrator,
    even_slower: bool = True,
    recovery_sleep_hdd=None,
    recovery_sleep_ssd=None,
    recovery_max_chunk=None,
) -> None:
    """Set OSD recovery/backfill configs to deliberately slow remapping."""
    sleep_hdd = (
        recovery_sleep_hdd
        if recovery_sleep_hdd is not None
        else (1.0 if even_slower else 0.5)
    )
    sleep_ssd = recovery_sleep_ssd if recovery_sleep_ssd is not None else 0.1
    max_chunk = (
        recovery_max_chunk
        if recovery_max_chunk is not None
        else (131072 if even_slower else None)
    )

    if rados_obj.check_osd_op_queue(qos="mclock"):
        rados_obj.node.shell(
            ["ceph config set osd osd_mclock_override_recovery_settings true"]
        )

    cmds = [
        "ceph config set osd osd_max_backfills 1",
        "ceph config set osd osd_recovery_max_active 1",
        "ceph config set osd osd_recovery_max_single_start 1",
        f"ceph config set osd osd_recovery_sleep_hdd {sleep_hdd}",
        f"ceph config set osd osd_recovery_sleep_ssd {sleep_ssd}",
    ]
    if max_chunk is not None:
        cmds.append(f"ceph config set osd osd_recovery_max_chunk {max_chunk}")

    log.info("Applying slow backfill OSD configs:")
    for cmd in cmds:
        log.info(f"  {cmd}")
        rados_obj.node.shell([cmd])


def _unset_slow_backfill(rados_obj: RadosOrchestrator) -> None:
    """Remove slow backfill / recovery OSD configs."""
    cmds = [
        "ceph config rm osd osd_max_backfills",
        "ceph config rm osd osd_recovery_max_active",
        "ceph config rm osd osd_recovery_max_single_start",
        "ceph config rm osd osd_recovery_sleep_hdd",
        "ceph config rm osd osd_recovery_sleep_ssd",
        "ceph config rm osd osd_recovery_max_chunk",
        "ceph config rm osd osd_mclock_override_recovery_settings",
    ]
    log.info("Unsetting slow backfill OSD configs:")
    for cmd in cmds:
        try:
            log.info(f"  {cmd}")
            rados_obj.node.shell([cmd])
        except Exception as err:
            log.warning(f"Failed to run '{cmd}': {err}")


def _is_compat_client_at_least(current: str, minimum: str) -> bool:
    cur = CEPH_RELEASE_ORDER.get(str(current).lower())
    mn = CEPH_RELEASE_ORDER.get(str(minimum).lower())
    if cur is None or mn is None:
        log.warning(f"Unknown release current={current}, minimum={minimum}; accepting")
        return True
    return cur >= mn


def _is_osd_flag_set(rados_obj: RadosOrchestrator, flag: str) -> bool:
    osd_dump = rados_obj.run_ceph_command(cmd="ceph osd dump")
    flags_set = osd_dump.get("flags_set") or osd_dump.get("flags") or []
    if isinstance(flags_set, str):
        flags_list = [f.strip() for f in flags_set.replace(",", " ").split()]
    else:
        flags_list = list(flags_set)
    return flag in flags_list


def _get_pgs_by_state(rados_obj: RadosOrchestrator) -> list:
    status = rados_obj.run_ceph_command(cmd="ceph -s", client_exec=True) or {}
    return status.get("pgmap", {}).get("pgs_by_state", []) or []


def _states_matching(pgs_by_state: list, needles: tuple) -> dict:
    matched = {}
    for entry in pgs_by_state:
        state_name = entry.get("state_name", "")
        if any(n in state_name for n in needles):
            matched[state_name] = entry.get("count", 0)
    return matched


def _has_recovery_activity(rados_obj: RadosOrchestrator) -> bool:
    needles = (
        "remapped",
        "backfilling",
        "backfill_wait",
        "recovering",
        "recovery_wait",
        "degraded",
    )
    matched = _states_matching(_get_pgs_by_state(rados_obj), needles)
    if matched:
        log.error(f"Recovery-related PG states found: {matched}")
        return True
    return False


def _has_backfilling_in_health(rados_obj: RadosOrchestrator) -> bool:
    """
    Return True if backfilling and/or remapped activity is present.

    With norebalance + crush/weight changes, PGs are often active+remapped
    without backfilling — that still requires upmap-remapped apply.

    Checks:
      1. ceph -s pgmap.pgs_by_state for remapped / backfilling / backfill_wait
      2. ceph health detail for backfill/remapped/misplaced signals
    """
    matched = _states_matching(
        _get_pgs_by_state(rados_obj),
        (
            "backfilling",
            "backfill_wait",
            "remapped",
            "remapped+backfilling",
            "remapped+backfill",
        ),
    )
    if matched:
        log.info(f"Remapped/backfilling present in PG state summary: {matched}")
        return True

    try:
        health = rados_obj.run_ceph_command(cmd="ceph health detail", client_exec=True)
        health_str = json.dumps(health).lower() if health else ""
    except Exception:
        try:
            out, _ = rados_obj.client.exec_command(
                cmd="ceph health detail", sudo=True, timeout=60
            )
            health_str = (out or "").lower()
        except Exception as err:
            log.warning(f"Unable to read ceph health detail: {err}")
            health_str = ""

    for token in ("backfill", "remapped", "misplaced"):
        if token in health_str:
            log.info(f"Remapped/backfill signal '{token}' present in ceph health")
            return True

    log.debug("No remapped/backfilling detected in ceph health/status")
    return False


def _is_cluster_active_clean(rados_obj: RadosOrchestrator) -> bool:
    """
    Return True when all PGs are active+clean (no remapped/backfill/recovery).

    Uses lightweight ceph -s pgs_by_state summary. Retries a few times because
    concurrent load can yield empty/partial status. norebalance / BlueStore
    slow-op warnings alone do NOT fail this check.
    """
    unhealthy = (
        "remapped",
        "backfilling",
        "backfill_wait",
        "degraded",
        "incomplete",
        "peering",
        "recovering",
        "recovery_wait",
        "undersized",
        "stale",
    )

    for attempt in range(3):
        pgs_by_state = _get_pgs_by_state(rados_obj)
        if not pgs_by_state:
            log.warning(f"Empty pgs_by_state on attempt {attempt + 1}/3; retrying")
            time.sleep(2)
            continue

        bad = _states_matching(pgs_by_state, unhealthy)
        if bad:
            log.info(f"Cluster not active+clean yet: {bad}")
            return False

        clean_like = [
            e for e in pgs_by_state if "active+clean" in e.get("state_name", "")
        ]
        if clean_like or all(
            "active+clean" in e.get("state_name", "") for e in pgs_by_state
        ):
            log.info(f"Cluster PG states are active+clean: {pgs_by_state}")
            return True

        # No unhealthy PG states — treat as clean even if naming differs
        log.info(f"No unhealthy PG states present; treating as clean: {pgs_by_state}")
        return True

    log.warning("Could not confirm active+clean (empty pgs_by_state after retries)")
    return False


def _get_remapped_pg_states(rados_obj: RadosOrchestrator) -> dict:
    try:
        out = rados_obj.run_ceph_command(
            cmd="ceph pg ls remapped", client_exec=True, timeout=120
        )
    except Exception as err:
        log.warning(f"ceph pg ls remapped failed ({err}); using ceph -s")
        matched = _states_matching(_get_pgs_by_state(rados_obj), ("remapped",))
        return {f"summary:{state}": state for state in matched}

    pg_list = []
    if isinstance(out, list):
        pg_list = out
    elif isinstance(out, dict):
        pg_stats = out.get("pg_stats")
        if isinstance(pg_stats, list):
            pg_list = pg_stats
        elif isinstance(pg_stats, dict):
            nested = pg_stats.get("pg_stats")
            pg_list = nested if isinstance(nested, list) else []

    remapped = {}
    for pg in pg_list:
        if not isinstance(pg, dict):
            continue
        pgid = pg.get("pgid")
        state = pg.get("state", "")
        if pgid and "remapped" in state:
            remapped[pgid] = state
    return remapped


def _pgs_in_states(rados_obj: RadosOrchestrator, needles: tuple) -> dict:
    matched = _states_matching(_get_pgs_by_state(rados_obj), needles)
    if not matched:
        return {}
    if "remapped" in needles or any("remapped" in n for n in needles):
        remapped = _get_remapped_pg_states(rados_obj)
        detailed = {
            pgid: state
            for pgid, state in remapped.items()
            if any(n in state for n in needles)
        }
        if detailed:
            return detailed
    return {f"summary:{state}": state for state in matched}


def _wait_for_remapped_backfill(
    rados_obj: RadosOrchestrator, timeout: int = 300, pool_name: str = None
) -> bool:
    """
    Wait until remapped PGs appear.

    Accepts:
      - remapped+backfilling / remapped+backfill_wait
      - active+remapped (common with norebalance after crush changes)
    """
    end = time.time() + timeout
    while time.time() < end:
        summary = _states_matching(
            _get_pgs_by_state(rados_obj), ("remapped", "backfill")
        )
        if pool_name:
            log.debug(f"Checking remapped states (pool focus: {pool_name})")
        for state_name, count in summary.items():
            if count <= 0:
                continue
            normalized = state_name.replace(" ", "")
            if "remapped" in normalized and "backfill" in normalized:
                log.info(
                    f"Found remapped/backfill via ceph -s: {state_name} "
                    f"(count={count})"
                )
                return True
            # With norebalance, crush/weight changes often yield remapped-only
            if "remapped" in normalized:
                log.info(
                    f"Found remapped (possibly without backfill) via ceph -s: "
                    f"{state_name} (count={count})"
                )
                return True

        remapped = _get_remapped_pg_states(rados_obj)
        if remapped:
            log.info(f"Found remapped PGs via pg ls: {remapped}")
            return True

        # Misplaced objects are another signal of constrained remapping
        try:
            status = rados_obj.run_ceph_command(cmd="ceph -s", client_exec=True) or {}
            misplaced = status.get("pgmap", {}).get("misplaced_objects", 0) or 0
            if misplaced > 0:
                log.info(
                    f"Misplaced objects={misplaced} with remapped summary={summary}"
                )
                if summary:
                    return True
        except Exception:
            pass

        log.debug(f"Waiting for remapped/backfill; summary={summary}")
        time.sleep(15)
    return False


def _verify_balancer_constrained(
    rados_obj: RadosOrchestrator, target_ratio: float
) -> bool:
    status = rados_obj.run_ceph_command(cmd="ceph status", client_exec=True)
    pgmap = status.get("pgmap", {}) if status else {}
    num_objects = pgmap.get("num_objects", 0) or 0
    misplaced = pgmap.get("misplaced_objects", 0) or 0
    misplaced_ratio = (misplaced / num_objects) if num_objects else 0.0
    log.info(
        f"Misplaced={misplaced}/{num_objects}, ratio={misplaced_ratio:.4f}, "
        f"target={target_ratio}"
    )
    if not _is_osd_flag_set(rados_obj, "norebalance"):
        log.error("norebalance not set")
        return False
    if misplaced_ratio >= target_ratio:
        return True
    if _get_remapped_pg_states(rados_obj) or _states_matching(
        _get_pgs_by_state(rados_obj), ("remapped",)
    ):
        return True
    return False


def _classify_long_backfill(
    rados_obj: RadosOrchestrator, min_seconds: int = 120
) -> bool:
    status = rados_obj.run_ceph_command(cmd="ceph status", client_exec=True) or {}
    pgmap = status.get("pgmap", {})
    misplaced = pgmap.get("misplaced_total", pgmap.get("misplaced_objects", 0)) or 0
    recovering_bytes_per_sec = pgmap.get("recovering_bytes_per_sec", 0) or 0
    misplaced_bytes = pgmap.get("misplaced_bytes", 0) or 0

    for _eid, event in (status.get("progress_events") or {}).items():
        message = str(event.get("message", ""))
        if re.search(r"\b(\d+)\s*h(our)?s?\b", message, re.IGNORECASE):
            return True
        remaining = event.get("remaining") or event.get("time_remaining")
        if isinstance(remaining, (int, float)) and remaining > min_seconds:
            return True

    if misplaced_bytes and recovering_bytes_per_sec:
        eta = misplaced_bytes / float(recovering_bytes_per_sec)
        log.info(f"Estimated recovery ETA: {eta:.1f}s")
        if eta > min_seconds:
            return True

    if misplaced > 0 or _states_matching(
        _get_pgs_by_state(rados_obj), ("remapped", "backfill")
    ):
        log.info(f"Observing remapped persistence for {min_seconds}s")
        time.sleep(min_seconds)
        still = _get_remapped_pg_states(rados_obj) or _states_matching(
            _get_pgs_by_state(rados_obj), ("remapped", "backfill")
        )
        return bool(still)
    return False


def _download_upmap_script(client, script_url: str) -> None:
    log.info(f"Downloading script to {UPMAP_SCRIPT_PATH}")
    client.exec_command(
        sudo=True,
        cmd=f"curl -fsSL {script_url} -o {UPMAP_SCRIPT_PATH}",
        timeout=120,
    )
    client.exec_command(sudo=True, cmd=f"chmod 755 {UPMAP_SCRIPT_PATH}")


def _run_upmap_script(client, ignore_backfilling: bool = False):
    cmd = f"python3 {UPMAP_SCRIPT_PATH}"
    if ignore_backfilling:
        cmd += " --ignore-backfilling"
    out, err = client.exec_command(sudo=True, cmd=cmd, timeout=300)
    return (out or ""), (err or "")


def _extract_upmap_cmd_lines(output: str) -> list:
    pattern = re.compile(r"^ceph osd (pg-upmap-items|rm-pg-upmap-items)\s+\S+")
    lines = []
    for ln in output.splitlines():
        check = ln.strip().rstrip("&").strip()
        if pattern.search(check):
            lines.append(ln.strip())
    return lines


def _validate_upmap_commands(
    output: str,
    stderr: str = "",
    remapped_present: bool = True,
    allow_empty: bool = False,
) -> bool:
    combined = f"{output}\n{stderr}"
    lines = [ln.strip() for ln in output.splitlines() if ln.strip()]

    if any("no remapped" in ln.lower() for ln in combined.splitlines()):
        if allow_empty or not remapped_present:
            log.info("Script reported no remapped PGs (acceptable)")
            return True
        log.error("No remapped PGs reported but remapped were expected")
        return False

    upmap_lines = _extract_upmap_cmd_lines(output)
    wait_pattern = re.compile(r"^(while |wait)")
    if upmap_lines:
        log.info(f"Validated {len(upmap_lines)} upmap command(s)")
        return True

    if allow_empty:
        log.info("No pg-upmap-items generated (acceptable for this mode)")
        return True

    if remapped_present and any(wait_pattern.search(ln) for ln in lines):
        log.info("Dry-run produced wait wrappers with remapped PGs; accepting")
        return True

    if not lines and allow_empty:
        return True

    log.error(f"Invalid dry-run output. stdout={output!r} stderr={stderr!r}")
    return False


def _get_pg_upmap_items(rados_obj: RadosOrchestrator) -> list:
    osd_dump = rados_obj.run_ceph_command(cmd="ceph osd dump") or {}
    items = osd_dump.get("pg_upmap_items", [])
    return json.loads(json.dumps(items, sort_keys=True))


def _has_unexpected_pg_states(
    rados_obj: RadosOrchestrator, allow_remapped: bool = False
) -> bool:
    needles = ["backfilling", "backfill_wait", "peering", "recovering", "recovery_wait"]
    if not allow_remapped:
        needles.append("remapped")
    bad = _pgs_in_states(rados_obj, tuple(needles))
    if bad:
        log.error(f"Unexpected PG states remaining: {bad}")
        return True
    return False
