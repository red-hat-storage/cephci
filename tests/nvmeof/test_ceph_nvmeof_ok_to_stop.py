"""
NVMe-oF ok-to-stop and cephadm serialized redeploy/upgrade tests.

Covers mon ``nvme-gw ok-to-stop`` CLI behaviour, admin-disable side effects,
cephadm one-GW-at-a-time redeploy under continuous IO, and related IBMCEPH
regressions (22770 / 22816 / 22820).

Suite: suites/umbrella/nvmeof/tier-2_nvmeof_ok_to_stop.yaml
CLI form: ``cephadm shell -- ceph nvme-gw ok-to-stop <pool> <group> [<id>] [true|false]``
  (positional true/false = disable-if-ok; ``--disable-if-ok`` is rejected by the live parser)

================================================================================
TC-01 — Probe nvme-gw ok-to-stop with all GWs Available (no admin change)
Polarion: CEPH-83633033

Intent:
  Verify that a group-level ok-to-stop probe (no gateway id, no disable) succeeds
  when every GW in the group is AVAILABLE, and that the probe is read-only — it
  must not change any gateway admin_state.

Steps:
  1. Deploy / bind the NVMe-oF service; wait until the group is stable.
  2. Ensure default max_down (typically mon_nvmeofgw_max_down_gws=1).
  3. Snapshot ``nvme-gw show``; assert num_avail == num_gws.
  4. Connect initiator(s) and start background FIO; assert no IO disruption.
  5. Run ``ceph nvme-gw ok-to-stop <pool> <group> --format json-pretty`` (no id).
     Expect rc=0 / success.
  6. Re-read ``nvme-gw show``; assert every GW remains ENABLED and admin_state
     unchanged vs the pre-probe snapshot.
  7. Assert IO still healthy; cleanup (enable all / restore max_down).

================================================================================
TC-02 — ok-to-stop with id + disable-if-ok; second stop rejected until restore
Polarion: CEPH-83633034

Intent:
  Verify disable-if-ok admin-disables the named GW when the stop is allowed, that
  a second overlapping stop is rejected while max_down=1 and the first GW is still
  down, and that after re-enabling the first GW the second stop is allowed.

Steps:
  1. Setup service; require >=2 gateways; ensure default max_down=1.
  2. Connect initiator(s); start background FIO; assert IO healthy.
  3. ``ok-to-stop <pool> <group> <gw0> true`` — expect success; wait gw0
     Availability=!AVAILABLE and admin_state=DISABLED.
  4. ``ok-to-stop <pool> <group> <gw1> true`` — expect failure; assert gw1 is
     still not DISABLED.
  5. Assert IO still healthy.
  6. ``nvme-gw enable <gw0>``; wait gw0 AVAILABLE + ENABLED.
  7. Retry ``ok-to-stop <pool> <group> <gw1> true`` — expect success; wait gw1
     disabled / not AVAILABLE.
  8. Assert IO healthy; cleanup.

================================================================================
TC-03 — mon_nvmeofgw_max_down_gws quota enforcement
Polarion: CEPH-83633035

Intent:
  Prove that ok-to-stop respects ``mon_nvmeofgw_max_down_gws``: with max_down=1 a
  second stop is blocked while one GW is down; raising max_down to 2 allows the
  overlapping stop.

Steps:
  1. Setup service; require >=2 gateways; connect initiator(s); start FIO.
  2. Set ``mon_nvmeofgw_max_down_gws=1``.
  3. Disable gw0 via ``ok-to-stop ... <gw0> true``; wait !AVAILABLE.
  4. Attempt ``ok-to-stop ... <gw1> true`` — expect failure (quota).
  5. Set ``mon_nvmeofgw_max_down_gws=2``.
  6. Retry ``ok-to-stop ... <gw1> true`` — expect success; wait !AVAILABLE.
  7. Assert IO healthy; cleanup (restore max_down + enable all).

================================================================================
TC-04 — max_down=0 backdoor allows multiple stops while >=1 Available remains
Polarion: CEPH-83633036

Intent:
  With ``max_down=0`` (unlimited concurrent downs from the MON quota perspective),
  verify multiple GWs can be admin-disabled while at least one remains AVAILABLE,
  and continuous IO is not disrupted (IO-safe multi-stop).

Steps:
  1. Setup service; require >=3 gateways.
  2. Connect initiator(s); start background FIO.
  3. Set ``mon_nvmeofgw_max_down_gws=0``.
  4. For the first two GW ids: ``ok-to-stop ... <gid> true`` and wait !AVAILABLE.
  5. Count availability; hard-fail if num_avail < 1.
  6. Assert no IO disruption; cleanup.

================================================================================
TC-05 — IBMCEPH-22816: non-AVAILABLE GW is always ok-to-stop + redeploy
Polarion: CEPH-83633589
Related: ceph#73824

Intent:
  A named GW that is already non-AVAILABLE (e.g. after daemon stop) must still
  pass ok-to-stop with disable-if-ok. Redeploy/start must not auto-enable it;
  an explicit ``nvme-gw enable`` is required to return to serving state.

Steps:
  1. Setup service; ensure default max_down; connect initiator(s); start FIO.
  2. Snapshot init-time for gw0; stop the nvmeof daemon (ceph orch daemon stop).
  3. Wait until gw0 Availability is not AVAILABLE.
  4. ``ok-to-stop ... <gw0> true`` — expect success; wait admin_state=DISABLED.
  5. ``ceph orch daemon redeploy <daemon>``; wait redeploy completion with
     expect_admin_enabled=False (init advanced / daemon up, but stay DISABLED).
  6. Assert admin_state is still DISABLED after redeploy.
  7. ``nvme-gw enable <gw0>``; wait AVAILABLE + ENABLED.
  8. Assert IO healthy; cleanup (start daemon if needed, enable all).

================================================================================
TC-06 — ADMIN_DISABLED returns EALREADY; redeploy must not re-enable
Polarion: CEPH-83633590

Intent:
  ok-to-stop with disable-if-ok on an already ADMIN_DISABLED GW must fail with an
  "already disabled" / EALREADY style response. A subsequent daemon redeploy must
  bring the process back but must not flip admin_state back to ENABLED.

Steps:
  1. Setup service; connect initiator(s); start FIO.
  2. Explicitly ``nvme-gw disable <gw0>``; wait admin_state=DISABLED.
  3. ``ok-to-stop ... <gw0> true`` — expect non-zero rc and message matching
     already disabled / EALREADY / already.
  4. Schedule ``ceph orch daemon redeploy <daemon>``.
  5. Wait until daemon is running and gateway_initialization_over is true.
  6. Re-read show; hard-fail if admin_state is no longer DISABLED.
  7. Assert IO healthy; cleanup (enable all).

================================================================================
TC-07 — Negative CLI: bad pool / missing id must not mutate GW map
Polarion: CEPH-83633591

Intent:
  Invalid ok-to-stop invocations (non-existent pool; fake gateway id with
  disable-if-ok) must fail and must not change any real GW's admin_state.

Steps:
  1. Setup service; snapshot ``nvme-gw show`` (admin_state per GW).
  2. ``ok-to-stop badpool_does_not_exist <group>`` — expect failure.
  3. ``ok-to-stop <pool> <group> client.nvmeof.missing.gateway.zzzzzz true``
     — expect failure.
  4. Re-read show; hard-fail if any GW admin_state differs from the snapshot.
  5. Cleanup.

================================================================================
TC-08 — Sequential daemon redeploy under continuous IO (main E2E)
Polarion: CEPH-83633592

Intent:
  End-to-end proof that cephadm / ok-to-stop serializes per-daemon redeploys
  (one GW down at a time under default max_down) while continuous initiator FIO
  stays healthy (FioIoWatchdog primary; rbd-du secondary).

Steps:
  1. Setup service; ensure default max_down.
  2. Connect initiator(s); start time-based FIO; start FioIoWatchdog
     (fio alive, write-sector progress, live paths).
  3. Snapshot init-time / orch markers for all GWs.
  4. For each GW: ``ceph orch daemon redeploy <daemon>``.
  5. Monitor until every GW advances init-time and is AVAILABLE again:
     - enforce serialization (num_down <= max_down)
     - poll FioIoWatchdog / optional rbd-du
     - soft-check mgr logs for "Delaying redeploy"
  6. Wait group stable (all AVAILABLE).
  7. Stop watchdog / FIO; assert fio JSON health / max_clat if configured.
  8. Cleanup.

================================================================================
TC-09 — Service-level orch redeploy under continuous IO
Polarion: CEPH-83633593

Intent:
  Same IO + serialization contract as TC-08, but triggered by a single service
  redeploy so cephadm itself walks the gateways while respecting ok-to-stop.

Steps:
  1. Same setup / FIO / watchdog as TC-08.
  2. Snapshot init-time for all GWs.
  3. Issue ``ceph orch redeploy <nvmeof.service>`` once (not per-daemon).
  4. Monitor serialized completions, IO, and delay logs as in TC-08.
  5. Wait group stable; stop IO / watchdog; assert fio health; cleanup.

================================================================================
TC-10 — Contrast: default reject vs max_down=0 overlapping disables
Polarion: CEPH-83633594

Intent:
  API-only contrast (no IO assert): with max_down=1 a second overlapping disable
  is rejected; after restore, with max_down=0 both overlapping disables succeed.

Steps:
  1. Setup service; require >=2 gateways.
  2. Set max_down=1; ``ok-to-stop ... <gw0> true`` — success; wait !AVAILABLE.
  3. ``ok-to-stop ... <gw1> true`` — expect failure.
  4. Enable all GWs; wait group stable (all AVAILABLE).
  5. Set max_down=0; ``ok-to-stop ... <gw0> true`` then ``... <gw1> true`` —
     both expect success.
  6. Cleanup.

================================================================================
TC-11 — Upgrade with continuous IO; GWs serialize via ok-to-stop
Polarion: CEPH-83633595

Intent:
  During ``ceph orch upgrade``, NVMe-oF daemons must not exceed max_down concurrent
  downs, IO must remain healthy, and versions / init markers should advance.
  Suite entry is commented until upgrade.release / container_image are supplied.

Steps:
  1. Require config.upgrade; setup service; ensure default max_down.
  2. Connect initiator(s); start FIO; assert IO healthy.
  3. Snapshot init-times and NVMe versions.
  4. Run upgrade prerequisites; ``orch.upgrade_check``; ``orch.start_upgrade``.
  5. While upgrade in_progress: poll show counts; hard-fail if num_down >
     max_down; assert no IO disruption.
  6. Wait upgrade complete; re-init gateways; wait ready.
  7. Compare pre/post NVMe versions; soft-check init-time advanced.
  8. Assert IO healthy; cleanup.

================================================================================
TC-12 — Redeploy completion via init time / orch ps
Polarion: CEPH-83633596
Related: IBMCEPH-22820

Intent:
  After a single daemon redeploy, completion must be detectable via gateway
  initialization markers (initialization_over_time / epoch) and/or orch ps
  started/refresh fields — not only by waiting a fixed sleep.

Steps:
  1. Setup service; pick gw0; snapshot pre init-time / orch fields.
  2. ``ceph orch daemon redeploy <daemon>``.
  3. ``wait_gw_redeployed`` until markers advance and GW is ready.
  4. Hard-fail if gateway_initialization_over is not true.
  5. Hard-fail if initialization_over_time did not advance (when present);
     soft-fail if falling back to orch_started with no change.
  6. Cleanup.

================================================================================
TC-13 — Inter-redeploy latency (gated by expect_fast_retry)
Polarion: CEPH-83633597
Related: IBMCEPH-22770 / ceph#74286

Intent:
  Same sequential daemon redeploy + IO path as TC-08, plus measurement of the
  wall-clock gap between successive GWs becoming AVAILABLE again. Large gaps
  indicate slow orch retry after ok-to-stop clears. Hard-fail only when
  expect_fast_retry / require_fast_nvme_retry is true (fix present in build);
  otherwise record soft failures for diagnosis.

Steps:
  1. Default expect_fast_retry=false; force true if require_fast_nvme_retry.
  2. Run the shared TC-08 body (per-daemon redeploy under FIO + watchdog).
  3. As each GW completes (init advanced + AVAILABLE), record
     gap = now - previous_AVAILABLE_ts.
  4. If gap > fast_retry_sec (default 120):
       - expect_fast_retry=true  -> hard-fail (IBMCEPH-22770)
       - expect_fast_retry=false -> soft-fail / note only
  5. Finalize with gap list and redeploy order; cleanup.
"""

from __future__ import annotations

import json
import time

from ceph.ceph import Ceph
from ceph.ceph_admin.orch import Orch
from tests.nvmeof.test_ceph_nvmeof_upgrade import (
    compare_nvme_versions,
    fetch_nvme_versions,
    upgrade_prerequisites,
)
from tests.nvmeof.workflows.gateway_entities import (
    configure_gw_entities,
    fetch_namespaces,
    teardown,
)
from tests.nvmeof.workflows.ha import HighAvailability
from tests.nvmeof.workflows.initiator import prepare_io_execution
from tests.nvmeof.workflows.nvme_service import NVMeService
from tests.nvmeof.workflows.nvme_utils import check_and_set_nvme_cli_image
from tests.nvmeof.workflows.ok_to_stop import (
    DEFAULT_FAST_RETRY_SEC,
    DEFAULT_FIO_OUTPUT_DIR,
    DEFAULT_GW_READY_TIMEOUT,
    GracefulReport,
    OkToStopError,
    assert_fio_json_healthy,
    assert_no_io_disruption,
    assert_ok_to_stop,
    count_availability,
    daemon_running,
    default_ok_to_stop_fio_kwargs,
    enable_all_gateways,
    get_max_down_gws,
    get_nvme_gw,
    max_down_quota_ok,
    monitor_serialized_redeploys,
    parse_nvme_gw_show,
    resolve_gw_ids,
    schedule_redeploy_daemon,
    schedule_redeploy_service,
    set_max_down_gws,
    snapshot_gw_init_times,
    start_background_io,
    start_fio_watchdog,
    stop_background_io,
    wait_group_stable,
    wait_gw_availability,
    wait_gw_redeployed,
)
from tests.rbd.rbd_utils import initial_rbd_config
from utility.log import Log

LOG = Log(__name__)


def _pool_group(nvme_service):
    return nvme_service.nvme_metadata_pool, nvme_service.group


def _setup_service(ceph_cluster, config, rbd_obj):
    """Deploy NVMe service, configure entities, optionally connect initiators."""
    nvme_service = NVMeService(config, ceph_cluster)
    if config.get("install", True):
        LOG.info("Deploy NVMe service")
        nvme_service.deploy()
        LOG.info("Initialize gateways")
        nvme_service.init_gateways()
        ready_timeout = int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT))
        try:
            nvme_service.wait_for_gateways_ready(timeout=ready_timeout)
        except Exception as exc:
            LOG.warning("wait_for_gateways_ready: %s (continuing)", exc)
    else:
        # Reuse an already-deployed service (avoids orch deploy wait on stale
        # host/daemon events while still binding gateway objects).
        LOG.info("Skipping NVMe deploy (install=false); initializing gateways")
        nvme_service.init_gateways()

    config["nvme_service"] = nvme_service
    if config.get("subsystems"):
        configure_gw_entities(nvme_service, rbd_obj=rbd_obj, cluster=ceph_cluster)

    orch = Orch(cluster=ceph_cluster, **{})
    nvme_gw = get_nvme_gw(orch)
    pool, group = _pool_group(nvme_service)
    wait_group_stable(
        nvme_gw,
        pool,
        group,
        expect_avail=len(nvme_service.gateways),
        timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)),
    )
    return nvme_service, orch, nvme_gw, pool, group


def _namespaces_for_validate_io(gateway):
    """Build ``subsys|nsid-N|pool|image`` strings for ``validate_io``.

    ``fetch_namespaces`` without ANA filter returns raw dicts; validate_io needs
    pipe-delimited strings.
    """
    raw = fetch_namespaces(gateway)
    namespaces = []
    # When called with ANA ids, fetch_namespaces already returns strings.
    if raw and isinstance(raw[0], str):
        return raw

    # Rebuild from subsystem listing so we have NQN + pool/image.
    args = {"base_cmd_args": {"format": "json"}}
    subsystems, _ = gateway.subsystem.list(**args)
    subsystems = json.loads(subsystems)["subsystems"]
    for subsystem in subsystems:
        sub_name = subsystem["nqn"]
        cmd_args = {"args": {"subsystem": sub_name}}
        nspaces, _ = gateway.namespace.list(**{**args, **cmd_args})
        for ns in json.loads(nspaces)["namespaces"]:
            image_path = ns["rbd_image_name"]
            if ns.get("rados_namespace_name"):
                image_path = f"{ns['rados_namespace_name']}/{image_path}"
            namespaces.append(
                f"{sub_name}|nsid-{ns['nsid']}|{ns['rbd_pool_name']}|{image_path}"
            )
    return namespaces


def _connect_initiators(ceph_cluster, config, nvme_service):
    clients = prepare_io_execution(
        config.get("initiators", []),
        gateways=nvme_service.gateways,
        cluster=ceph_cluster,
        return_clients=True,
    )
    # prepare_io_execution may return list of NVMeInitiator
    if clients and not isinstance(clients, list):
        clients = [clients]
    namespaces = _namespaces_for_validate_io(nvme_service.gateways[0])
    return clients, namespaces


def _ensure_default_max_down(orch, report: GracefulReport):
    current = get_max_down_gws(orch)
    report.note(f"Current {get_max_down_gws.__name__} via config = {current}")
    if current != 1:
        report.soft_fail(
            f"Expected default mon_nvmeofgw_max_down_gws=1, found {current}; resetting"
        )
        set_max_down_gws(orch, 1)


def _cleanup_max_down_and_enable(orch, nvme_gw, pool, group):
    try:
        set_max_down_gws(orch, 1)
    except Exception as exc:
        LOG.warning("reset max_down_gws failed: %s", exc)
    try:
        enable_all_gateways(nvme_gw, pool, group)
        wait_group_stable(nvme_gw, pool, group, timeout=DEFAULT_GW_READY_TIMEOUT)
    except Exception as exc:
        LOG.warning("enable_all / wait_group_stable cleanup: %s", exc)


# ---------------------------------------------------------------------------
# Test cases
# ---------------------------------------------------------------------------


def tc_01_probe_ok_to_stop(ceph_cluster, config, rbd_obj):
    """TC-01: Probe ok-to-stop (no id) when all GWs Available — no admin change."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        _ensure_default_max_down(orch, report)
        show_before = parse_nvme_gw_show(nvme_gw, pool, group)
        counts = count_availability(show_before)
        if counts["num_avail"] != counts["num_gws"]:
            raise OkToStopError(f"Precondition failed: not all AVAILABLE: {counts}")

        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)
        assert_no_io_disruption(orch, namespaces)

        assert_ok_to_stop(nvme_gw, pool, group, expect_success=True, fmt="json-pretty")

        show_after = parse_nvme_gw_show(nvme_gw, pool, group)
        for gw_id, st in show_after["gateways"].items():
            before = show_before["gateways"].get(gw_id, {})
            if (st.get("admin_state") or "").upper() != "ENABLED":
                report.hard_fail(f"Probe disabled GW {gw_id}: {st}")
            if st.get("admin_state") != before.get("admin_state"):
                report.hard_fail(
                    f"Probe changed admin state for {gw_id}: "
                    f"{before.get('admin_state')} -> {st.get('admin_state')}"
                )

        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_02_disable_if_ok_happy_path(ceph_cluster, config, rbd_obj):
    """TC-02: ok-to-stop id + disable-if-ok; second stop rejected until restore."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        _ensure_default_max_down(orch, report)
        gw_ids = resolve_gw_ids(nvme_service)
        if len(gw_ids) < 2:
            raise OkToStopError("TC-02 needs at least 2 gateways")
        gw0, gw1 = gw_ids[0], gw_ids[1]

        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)
        assert_no_io_disruption(orch, namespaces)

        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw0,
            disable_if_ok=True,
            expect_success=True,
        )
        st0 = wait_gw_availability(
            nvme_gw,
            pool,
            group,
            gw0,
            availability="!AVAILABLE",
            admin_state="DISABLED",
            timeout=120,
        )
        report.note(f"After disable-if-ok gw0 state={st0}")

        # Second AVAILABLE GW must be rejected while gw0 still down (max_down=1)
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw1,
            disable_if_ok=True,
            expect_success=False,
        )
        show = parse_nvme_gw_show(nvme_gw, pool, group)
        if (
            show["gateways"].get(gw1, {}).get("admin_state") or ""
        ).upper() == "DISABLED":
            report.hard_fail(f"Rejected ok-to-stop still disabled {gw1}")

        assert_no_io_disruption(orch, namespaces)

        nvme_gw.enable(gw0, pool, group)
        wait_gw_availability(
            nvme_gw, pool, group, gw0, availability="AVAILABLE", admin_state="ENABLED"
        )

        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw1,
            disable_if_ok=True,
            expect_success=True,
        )
        wait_gw_availability(
            nvme_gw,
            pool,
            group,
            gw1,
            availability="!AVAILABLE",
            admin_state="DISABLED",
            timeout=120,
        )
        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_03_max_down_quota(ceph_cluster, config, rbd_obj):
    """TC-03: mon_nvmeofgw_max_down_gws quota enforcement."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        gw_ids = resolve_gw_ids(nvme_service)
        if len(gw_ids) < 2:
            raise OkToStopError("TC-03 needs at least 2 gateways")
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)

        set_max_down_gws(orch, 1)
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[0],
            disable_if_ok=True,
            expect_success=True,
        )
        wait_gw_availability(
            nvme_gw, pool, group, gw_ids[0], availability="!AVAILABLE", timeout=120
        )
        counts = count_availability(parse_nvme_gw_show(nvme_gw, pool, group))
        if max_down_quota_ok(counts["num_down"], 1, counts["num_avail"]):
            # With 1 already down, max_down=1 should NOT approve another
            report.soft_fail(
                f"Unexpected quota_ok with counts={counts} max_down=1 before second stop"
            )

        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[1],
            disable_if_ok=True,
            expect_success=False,
        )

        set_max_down_gws(orch, 2)
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[1],
            disable_if_ok=True,
            expect_success=True,
        )
        wait_gw_availability(
            nvme_gw, pool, group, gw_ids[1], availability="!AVAILABLE", timeout=120
        )
        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_04_max_down_zero_backdoor(ceph_cluster, config, rbd_obj):
    """TC-04: max_down=0 allows stops while leaving >=1 Available (IO-safe variant)."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        gw_ids = resolve_gw_ids(nvme_service)
        if len(gw_ids) < 3:
            raise OkToStopError("TC-04 needs at least 3 gateways for IO-safe variant")
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)

        set_max_down_gws(orch, 0)
        # Disable two GWs while leaving at least one Available
        for gid in gw_ids[:2]:
            assert_ok_to_stop(
                nvme_gw, pool, group, gw_id=gid, disable_if_ok=True, expect_success=True
            )
            wait_gw_availability(
                nvme_gw, pool, group, gid, availability="!AVAILABLE", timeout=120
            )
        counts = count_availability(parse_nvme_gw_show(nvme_gw, pool, group))
        if counts["num_avail"] < 1:
            report.hard_fail(f"IO-safe variant left no Available GWs: {counts}")
        assert_no_io_disruption(orch, namespaces)
        report.note(f"max_down=0 allowed stops with counts={counts}")
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_05_non_available_always_ok(ceph_cluster, config, rbd_obj):
    """TC-05 / IBMCEPH-22816: non-AVAILABLE GW is always ok-to-stop.

    Manual contract (ceph#73824):
      - UNAVAILABLE (or other non-AVAILABLE) named GW is ok-to-stop
      - disable-if-ok=true admin-disables it
      - redeploy/start does not auto-enable; Availability may stay CREATED
        until an explicit ``nvme-gw enable``
    """
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    ha = HighAvailability(ceph_cluster, config["gw_nodes"], **config)
    ha.gateways = nvme_service.gateways
    ha.nvme_service = nvme_service
    clients, namespaces = [], []
    executor = futures = None
    try:
        _ensure_default_max_down(orch, report)
        gw = nvme_service.gateways[0]
        gw_id = resolve_gw_ids(nvme_service)[0]
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)
        assert_no_io_disruption(orch, namespaces)

        pre_snap = snapshot_gw_init_times([gw], orch=orch).get(gw.hostname) or {}
        ha.ceph_daemon(gw, "stop", wait_for_active_state=False)
        wait_gw_availability(
            nvme_gw, pool, group, gw_id, availability="!AVAILABLE", timeout=180
        )

        assert_ok_to_stop(
            nvme_gw, pool, group, gw_id=gw_id, disable_if_ok=True, expect_success=True
        )
        wait_gw_availability(
            nvme_gw, pool, group, gw_id, admin_state="DISABLED", timeout=120
        )

        schedule_redeploy_daemon(orch, gw.daemon_name)
        wait_gw_redeployed(
            gw,
            pre_snap,
            nvme_gw=nvme_gw,
            pool=pool,
            group=group,
            orch=orch,
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)),
            expect_admin_enabled=False,
        )

        show = parse_nvme_gw_show(nvme_gw, pool, group)
        st = show["gateways"].get(gw_id) or {}
        if (st.get("admin_state") or "").upper() != "DISABLED":
            report.hard_fail(
                f"IBMCEPH-22816 path re-enabled GW after redeploy unexpectedly: {st}"
            )

        # Recover to serving state: enable is required after disable-if-ok.
        nvme_gw.enable(gw_id, pool, group)
        wait_gw_availability(
            nvme_gw,
            pool,
            group,
            gw_id,
            availability="AVAILABLE",
            admin_state="ENABLED",
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)),
        )
        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        try:
            ha.ceph_daemon(gw, "start", wait_for_active_state=True)
        except Exception:
            pass
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_06_ealready_no_reenable(ceph_cluster, config, rbd_obj):
    """TC-06: ADMIN_DISABLED -> EALREADY; redeploy must not re-enable."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        gw = nvme_service.gateways[0]
        gw_id = resolve_gw_ids(nvme_service)[0]
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)

        nvme_gw.disable(gw_id, pool, group)
        wait_gw_availability(
            nvme_gw, pool, group, gw_id, admin_state="DISABLED", timeout=120
        )

        rc, out, err = assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_id,
            disable_if_ok=True,
            expect_success=False,
            expect_msg_re=r"already disabled|EALREADY|already",
        )
        report.note(f"EALREADY response rc={rc} out={out} err={err}")

        schedule_redeploy_daemon(orch, gw.daemon_name)

        # Wait until daemon is running again and init advanced, but admin stays DISABLED
        deadline = time.time() + int(
            config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)
        )
        while time.time() < deadline:
            if daemon_running(orch, gw.daemon_name):
                snaps = snapshot_gw_init_times([gw], orch=orch)
                cur = snaps.get(gw.hostname) or {}
                if cur.get("gateway_initialization_over"):
                    break
            time.sleep(10)
        else:
            report.hard_fail(
                "Daemon did not come back up after redeploy (EALREADY path)"
            )

        show = parse_nvme_gw_show(nvme_gw, pool, group)
        st = show["gateways"].get(gw_id) or {}
        if (st.get("admin_state") or "").upper() != "DISABLED":
            report.hard_fail(
                f"EALREADY path re-enabled GW after redeploy: {st} (IBMCEPH / cephadm contract)"
            )
        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_07_negative_cli(ceph_cluster, config, rbd_obj):
    """TC-07: ENOENT / bad args do not mutate map."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    try:
        show_before = parse_nvme_gw_show(nvme_gw, pool, group)

        assert_ok_to_stop(
            nvme_gw, "badpool_does_not_exist", group, expect_success=False
        )
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id="client.nvmeof.missing.gateway.zzzzzz",
            disable_if_ok=True,
            expect_success=False,
        )

        show_after = parse_nvme_gw_show(nvme_gw, pool, group)
        for gw_id, st in show_after["gateways"].items():
            before = show_before["gateways"].get(gw_id, {})
            if st.get("admin_state") != before.get("admin_state"):
                report.hard_fail(f"Negative CLI mutated admin state of {gw_id}")
        report.finalize()
    finally:
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def _run_serialized_redeploy_io(
    ceph_cluster,
    config,
    rbd_obj,
    service_level: bool = False,
    expect_fast_retry: bool = False,
):
    """Shared body for TC-08 / TC-09 / TC-13 with stringent fio stall watchdog."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    watchdog = None
    fio_kwargs = default_ok_to_stop_fio_kwargs(config)
    output_dir = fio_kwargs.get("output_dir", DEFAULT_FIO_OUTPUT_DIR)
    try:
        _ensure_default_max_down(orch, report)
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients, io_kwargs=fio_kwargs)
        watchdog = start_fio_watchdog(clients, io_futures=futures, config=config)
        # Secondary rbd-du check (watchdog is primary)
        try:
            assert_no_io_disruption(orch, namespaces)
        except Exception as exc:
            report.soft_fail(
                f"pre-redeploy rbd-du validate_io raised ({exc}); "
                "continuing with fio watchdog as primary"
            )

        pre_snaps = snapshot_gw_init_times(nvme_service.gateways, orch=orch)

        if service_level:
            schedule_redeploy_service(orch, nvme_service.service_name)
        else:
            for gw in nvme_service.gateways:
                schedule_redeploy_daemon(orch, gw.daemon_name)

        mon_report = monitor_serialized_redeploys(
            orch,
            nvme_gw,
            nvme_service,
            pre_snaps,
            namespaces,
            pool,
            group,
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT))
            * max(4, len(nvme_service.gateways)),
            interval=int(config.get("poll_interval", 15)),
            max_down=get_max_down_gws(orch),
            expect_fast_retry=expect_fast_retry,
            fast_retry_sec=int(config.get("fast_retry_sec", DEFAULT_FAST_RETRY_SEC)),
            io_check=True,
            fio_watchdog=watchdog,
            rbd_du_check=bool(config.get("rbd_du_check", True)),
        )
        report.soft.extend(mon_report.soft)
        report.hard.extend(mon_report.hard)
        report.notes.extend(mon_report.notes)

        wait_group_stable(
            nvme_gw,
            pool,
            group,
            expect_avail=len(nvme_service.gateways),
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)),
        )
        if watchdog:
            watchdog.raise_if_failed()
        try:
            assert_no_io_disruption(orch, namespaces)
        except Exception as exc:
            report.hard_fail(f"post-redeploy rbd-du IO check failed: {exc}")

        if watchdog:
            wd_fails = watchdog.stop()
            for msg in wd_fails:
                report.hard_fail(msg)
            watchdog = None

        fio_outputs = stop_background_io(executor, clients, futures)
        executor = futures = None

        max_clat = config.get("max_clat_sec")
        assert_fio_json_healthy(
            clients,
            output_dir=output_dir,
            max_clat_sec=float(max_clat) if max_clat is not None else None,
            report=report,
        )
        if max_clat is not None and fio_outputs:
            ha = HighAvailability(ceph_cluster, config["gw_nodes"], **config)
            ha.calculate_max_clat_time(fio_outputs)
            report.note(f"max_clat_sec suite threshold={max_clat}")

        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        if watchdog is not None:
            try:
                watchdog.stop()
            except Exception:
                pass
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_08_sequential_daemon_redeploy_io(ceph_cluster, config, rbd_obj):
    """TC-08: sequential daemon redeploy under IO (main E2E)."""
    _run_serialized_redeploy_io(
        ceph_cluster,
        config,
        rbd_obj,
        service_level=False,
        expect_fast_retry=bool(config.get("expect_fast_retry", False)),
    )


def tc_09_service_redeploy_io(ceph_cluster, config, rbd_obj):
    """TC-09: service-level orch redeploy under IO."""
    _run_serialized_redeploy_io(
        ceph_cluster,
        config,
        rbd_obj,
        service_level=True,
        expect_fast_retry=bool(config.get("expect_fast_retry", False)),
    )


def tc_10_max_down_zero_contrast(ceph_cluster, config, rbd_obj):
    """TC-10: contrast — default rejects overlap; max_down=0 allows API overlap."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    try:
        gw_ids = resolve_gw_ids(nvme_service)
        if len(gw_ids) < 2:
            raise OkToStopError("TC-10 needs >=2 gateways")

        set_max_down_gws(orch, 1)
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[0],
            disable_if_ok=True,
            expect_success=True,
        )
        wait_gw_availability(
            nvme_gw, pool, group, gw_ids[0], availability="!AVAILABLE", timeout=120
        )
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[1],
            disable_if_ok=True,
            expect_success=False,
        )
        report.note("Default max_down=1 correctly rejected overlapping stop")

        enable_all_gateways(nvme_gw, pool, group)
        wait_group_stable(
            nvme_gw,
            pool,
            group,
            expect_avail=len(gw_ids),
            timeout=DEFAULT_GW_READY_TIMEOUT,
        )

        set_max_down_gws(orch, 0)
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[0],
            disable_if_ok=True,
            expect_success=True,
        )
        assert_ok_to_stop(
            nvme_gw,
            pool,
            group,
            gw_id=gw_ids[1],
            disable_if_ok=True,
            expect_success=True,
        )
        report.note(
            "max_down=0 allowed overlapping disables (API contrast; IO not asserted)"
        )
        report.finalize()
    finally:
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_11_upgrade_with_io(ceph_cluster, config, rbd_obj):
    """TC-11: cluster upgrade with continuous IO; GWs serialize via ok-to-stop."""
    if not config.get("upgrade"):
        raise OkToStopError("TC-11 requires config.upgrade")

    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    clients, namespaces = [], []
    executor = futures = None
    try:
        _ensure_default_max_down(orch, report)
        clients, namespaces = _connect_initiators(ceph_cluster, config, nvme_service)
        executor, futures, clients = start_background_io(clients)
        assert_no_io_disruption(orch, namespaces)

        pre_snaps = snapshot_gw_init_times(nvme_service.gateways, orch=orch)
        pre_versions = fetch_nvme_versions(nvme_service.gateways)

        upgrade = config["upgrade"]
        ctm = config.get("manifest")
        ibm_build = (
            True
            if ctm and getattr(ctm, "product", "") == "ibm"
            else config.get("ibm_build", False)
        )
        upg_cfg = {
            "release": upgrade.get("release") or config.get("rhbuild"),
            "cdn": upgrade.get("cdn", False),
            "overrides": config.get("overrides"),
            "ibm_build": ibm_build,
            "container_image": config.get("container_image"),
        }
        upgrade_prerequisites(ceph_cluster, orch, **upg_cfg)
        orch.install()
        orch.upgrade_check(image=config.get("container_image"))
        orch.start_upgrade({"args": {"image": config.get("container_image", "latest")}})

        # Monitor serialization while upgrade runs
        deadline = time.time() + int(config.get("upgrade_timeout", 7200))
        while time.time() < deadline:
            try:
                status_out, _ = orch.shell(
                    args=["ceph", "orch", "upgrade", "status", "--format", "json"]
                )
                status = json.loads(status_out or "{}")
                if not status.get("in_progress"):
                    break
            except Exception:
                pass
            counts = count_availability(parse_nvme_gw_show(nvme_gw, pool, group))
            max_down = get_max_down_gws(orch)
            if max_down > 0 and counts["num_down"] > max(max_down, 1):
                report.hard_fail(
                    f"During upgrade num_down={counts['num_down']} exceeds max_down={max_down}"
                )
                break
            try:
                assert_no_io_disruption(orch, namespaces)
            except Exception as exc:
                report.hard_fail(f"IO disruption during upgrade: {exc}")
                break
            time.sleep(30)

        orch.monitor_upgrade_status()
        time.sleep(60)
        nvme_service.gateways = []
        nvme_service.init_gateways()
        nvme_service.wait_for_gateways_ready(
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT))
        )
        post_versions = fetch_nvme_versions(nvme_service.gateways)
        compare_nvme_versions(pre_versions, post_versions)

        post_snaps = snapshot_gw_init_times(nvme_service.gateways, orch=orch)
        for host, pre in pre_snaps.items():
            if "nvmeof" in str(host) and not str(host).startswith("nvme"):
                # skip duplicate daemon keys without hostname style if needed
                pass
            cur = post_snaps.get(host)
            if not cur or not pre.get("hostname"):
                continue
            if host != pre.get("hostname"):
                continue
            pre_epoch = pre.get("initialization_over_epoch")
            cur_epoch = cur.get("initialization_over_epoch")
            if (
                pre_epoch is not None
                and cur_epoch is not None
                and cur_epoch <= pre_epoch
            ):
                report.soft_fail(
                    f"Init time did not advance for {host} across upgrade "
                    f"({pre.get('initialization_over_time')} -> {cur.get('initialization_over_time')})"
                )

        assert_no_io_disruption(orch, namespaces)
        report.finalize(initiator_nodes=[c.node for c in clients])
    finally:
        stop_background_io(executor, clients, futures)
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_12_redeploy_completion_detection(ceph_cluster, config, rbd_obj):
    """TC-12 / IBMCEPH-22820: init-time / orch-ps detect post-redeploy."""
    nvme_service, orch, nvme_gw, pool, group = _setup_service(
        ceph_cluster, config, rbd_obj
    )
    report = GracefulReport(orch, nvme_service, pool, group)
    try:
        gw = nvme_service.gateways[0]
        pre = snapshot_gw_init_times([gw], orch=orch).get(gw.hostname) or {}
        schedule_ts = time.time()
        schedule_redeploy_daemon(orch, gw.daemon_name)
        post = wait_gw_redeployed(
            gw,
            pre,
            nvme_gw=nvme_gw,
            pool=pool,
            group=group,
            orch=orch,
            timeout=int(config.get("gw_ready_timeout", DEFAULT_GW_READY_TIMEOUT)),
        )
        if not post.get("gateway_initialization_over"):
            report.hard_fail("gateway_initialization_over not true after redeploy")
        if post.get("initialization_over_time") and pre.get("initialization_over_time"):
            if str(post["initialization_over_time"]) <= str(
                pre["initialization_over_time"]
            ):
                report.hard_fail(
                    f"initialization_over_time did not advance: "
                    f"{pre.get('initialization_over_time')} -> {post.get('initialization_over_time')}"
                )
        elif post.get("orch_started") and pre.get("orch_started"):
            if str(post["orch_started"]) == str(pre["orch_started"]):
                report.soft_fail(
                    "orch_started unchanged after redeploy; init-time field may be missing"
                )
        report.note(
            f"Redeploy completion detected for {gw.hostname} "
            f"(scheduled_at_epoch={schedule_ts})"
        )
        report.finalize()
    finally:
        _cleanup_max_down_and_enable(orch, nvme_gw, pool, group)


def tc_13_inter_redeploy_latency(ceph_cluster, config, rbd_obj):
    """TC-13 / IBMCEPH-22770: inter-redeploy latency; gated by expect_fast_retry."""
    cfg = dict(config)
    # Default false so builds without ceph#74286 soft-fail only
    cfg.setdefault("expect_fast_retry", False)
    if config.get("require_fast_nvme_retry"):
        cfg["expect_fast_retry"] = True
    _run_serialized_redeploy_io(
        ceph_cluster,
        cfg,
        rbd_obj,
        service_level=False,
        expect_fast_retry=bool(cfg.get("expect_fast_retry")),
    )


TESTCASES = {
    "TC-01": tc_01_probe_ok_to_stop,
    "TC-02": tc_02_disable_if_ok_happy_path,
    "TC-03": tc_03_max_down_quota,
    "TC-04": tc_04_max_down_zero_backdoor,
    "TC-05": tc_05_non_available_always_ok,
    "TC-06": tc_06_ealready_no_reenable,
    "TC-07": tc_07_negative_cli,
    "TC-08": tc_08_sequential_daemon_redeploy_io,
    "TC-09": tc_09_service_redeploy_io,
    "TC-10": tc_10_max_down_zero_contrast,
    "TC-11": tc_11_upgrade_with_io,
    "TC-12": tc_12_redeploy_completion_detection,
    "TC-13": tc_13_inter_redeploy_latency,
    # Aliases
    "probe": tc_01_probe_ok_to_stop,
    "disable_if_ok": tc_02_disable_if_ok_happy_path,
    "max_down_quota": tc_03_max_down_quota,
    "max_down_zero": tc_04_max_down_zero_backdoor,
    "non_available": tc_05_non_available_always_ok,
    "ealready": tc_06_ealready_no_reenable,
    "negative_cli": tc_07_negative_cli,
    "daemon_redeploy_io": tc_08_sequential_daemon_redeploy_io,
    "service_redeploy_io": tc_09_service_redeploy_io,
    "max_down_contrast": tc_10_max_down_zero_contrast,
    "upgrade_io": tc_11_upgrade_with_io,
    "redeploy_completion": tc_12_redeploy_completion_detection,
    "inter_redeploy_latency": tc_13_inter_redeploy_latency,
}


def run(ceph_cluster: Ceph, **kwargs) -> int:
    """Execute NVMe-oF ok-to-stop testcase selected via config.test_case."""
    LOG.info("Starting NVMe-oF ok-to-stop test")
    config = kwargs["config"]
    rbd_obj = initial_rbd_config(**kwargs)["rbd_reppool"]
    nvme_service = None

    custom_config = kwargs.get("test_data", {}).get("custom-config")
    check_and_set_nvme_cli_image(ceph_cluster, config=custom_config)

    # Propagate manifest for upgrade TC when present
    if kwargs.get("test_data", {}).get("manifest"):
        config["manifest"] = kwargs["test_data"]["manifest"]
    if kwargs.get("config", {}).get("rhbuild"):
        config.setdefault("rhbuild", kwargs["config"]["rhbuild"])

    test_case = config.get("test_case")
    if not test_case:
        LOG.error("config.test_case is required (one of %s)", sorted(TESTCASES))
        return 1
    if test_case not in TESTCASES:
        LOG.error("Unknown test_case=%s; known=%s", test_case, sorted(TESTCASES))
        return 1

    try:
        TESTCASES[test_case](ceph_cluster, config, rbd_obj)
        nvme_service = config.get("nvme_service")
        return 0
    except Exception as err:
        LOG.error("ok-to-stop test %s failed: %s", test_case, err)
        nvme_service = config.get("nvme_service")
        # Best-effort evidence
        try:
            if nvme_service:
                orch = Orch(cluster=ceph_cluster, **{})
                GracefulReport(
                    orch,
                    nvme_service,
                    nvme_service.nvme_metadata_pool,
                    nvme_service.group,
                ).dump_evidence()
        except Exception:
            pass
    finally:
        service_to_clean = nvme_service or config.get("nvme_service")
        if config.get("cleanup") and service_to_clean is not None:
            try:
                teardown(service_to_clean, rbd_obj)
            except Exception as teardown_err:
                LOG.error("Teardown failed: %s", teardown_err)

    return 1
