"""Production-mirrored ("custom") RGW configuration for scale scenarios.

Transcribes the studied production ``ceph config dump`` (110 RGW daemons
on ~107 hosts, ~1000 OSDs, 6 mons) into the central config store of a
cephci cluster, so the R1-R33 scenarios run against the same option
landscape as the deployment being mirrored.

Section layout mirrors the dump:
    global      - data path / concurrency / cache / bucket-index knobs
    client.rgw  - per-service RGW knobs (applied as ``client.rgw.<svc_id>``,
                  the cephadm daemon section, since lab daemons are named
                  ``rgw.<svc_id>.<host>``)
    mon / osd / mgr - cluster-side options that shape RGW behaviour

Options deliberately NOT applied and why (see scenarios doc §1.2 / §4):
    - container_image, public_network : deployment plumbing, read-only
    - rgw_sts_key                      : secret (hygiene note in the doc)
    - rgw_sts_backward_compatibility_7_1 : does not exist on release-10
    - mgr/dashboard/*                  : read-only dashboard state incl.
                                         cleartext RGW credentials (hygiene)
    - mon_memory_target / mon_data_size_warn / osd_memory_target :
                                         128G mon / 40G osd targets don't fit
                                         a lab; applied only when
                                         ``apply_memory_targets`` is set
    - debug_rgw 0/5                    : kept at default so scenarios keep
                                         diagnostic logs; set via
                                         ``apply_debug_quiet`` when parity
                                         matters more than diagnosability
"""

from ceph.ceph import CommandFailed
from tests.rgw.scale import utils
from utility.log import Log

log = Log(__name__)

CUSTOM_CONFIG = {
    # ---- global section ------------------------------------------------
    "global": {
        # data path
        "rgw_max_chunk_size": "16777216",
        "rgw_obj_stripe_size": "16777216",
        "rgw_get_obj_window_size": "67108864",
        "rgw_put_obj_min_window_size": "67108864",
        "rgw_put_obj_max_window_size": "67108864",  # at default; dead in code
        # concurrency
        "rgw_max_concurrent_requests": "1024",
        "rgw_thread_pool_size": "1024",
        "rgw_bucket_index_max_aio": "2048",
        "objecter_inflight_ops": "48000",
        "objecter_inflight_op_bytes": "1073741824",
        "objecter_completion_locks_per_session": "64",
        "ms_async_op_threads": "24",
        "ms_dispatch_throttle_bytes": "1048576000",
        # bucket index
        "rgw_dynamic_resharding": "false",
        "rgw_override_bucket_index_max_shards": "97",  # dev
        # caches
        "rgw_cache_lru_size": "10000000",
        "rgw_cache_expiry_interval": "0",
        # cluster
        "osd_pool_default_pg_autoscale_mode": "off",
        "exporter_stats_period": "5",
        "mon_config_key_max_entry_size": "4194304",
    },
    # ---- client.rgw section (applied per rgw service) ------------------
    "client.rgw": {
        "rgw_enable_ops_log": "true",
        "rgw_exit_timeout_secs": "120",
        "rgw_graceful_stop": "true",
        "rgw_mp_lock_max_time": "21600",
        "rgw_s3_auth_use_sts": "true",
        "rgw_bucket_counters_cache": "true",  # dev
        "rgw_user_counters_cache": "true",  # dev
        # header names neutralized from the source dump
        "rgw_log_http_headers": "HTTP_X_REQUEST_ID",
    },
    # ---- mon section ----------------------------------------------------
    "mon": {
        "mon_max_pg_per_osd": "500",
        "mon_warn_pg_not_deep_scrubbed_ratio": "0",
    },
    # ---- osd section ----------------------------------------------------
    "osd": {
        "osd_memory_target_autotune": "false",
        "osd_deep_scrub_interval": "2419200",
        "osd_scrub_auto_repair": "true",
    },
    # ---- mgr section ----------------------------------------------------
    "mgr": {
        "target_max_misplaced_ratio": "0.02",
    },
}

# options whose acceptance is asserted (dev tier — may vanish between builds)
DEV_OPTIONS = [
    ("global", "rgw_override_bucket_index_max_shards"),
    ("client.rgw", "rgw_bucket_counters_cache"),
    ("client.rgw", "rgw_user_counters_cache"),
]

# optional parity groups (off by default in the lab)
MEMORY_TARGETS = {
    "mon": {
        "mon_memory_target": "137438953472",
        "mon_data_size_warn": "53687091200",
    },
    "osd": {
        "osd_memory_target": "42949672960",
    },
}
DEBUG_QUIET = {"client.rgw": {"debug_rgw": "0/5"}}


def apply_custom_config(cluster, config=None):
    """Push the custom config into the cluster's config store.

    Args:
        cluster: cephci cluster object
        config (dict):
            rgw_service_id (str|list): apply client.rgw options to this
                service section, as a bare id ("zone-1") or a full orch
                service name ("rgw.zone-1", as ``orch ls`` reports and the
                suites configure); default: every rgw service found via
                orch
            apply_memory_targets (bool): also apply the 128G/40G memory
                targets (default False — lab nodes are smaller)
            apply_debug_quiet (bool): also set debug_rgw=0/5 (default False)
            skip (list[str]): option names to skip entirely
            overrides (dict): {section: {option: value}} merged on top

    Returns a report dict: {applied, skipped, failed, dev_missing, verified}
    """
    config = config or {}
    admin = utils.get_admin_node(cluster)
    skip = set(config.get("skip", []))
    overrides = config.get("overrides", {})

    # deep-copy + merge overrides
    sections = {s: dict(opts) for s, opts in CUSTOM_CONFIG.items()}
    for section, opts in overrides.items():
        sections.setdefault(section, {}).update(opts)
    if config.get("apply_memory_targets"):
        for section, opts in MEMORY_TARGETS.items():
            sections.setdefault(section, {}).update(opts)
    if config.get("apply_debug_quiet"):
        for section, opts in DEBUG_QUIET.items():
            sections.setdefault(section, {}).update(opts)

    # resolve rgw service sections; both bare ids ("zone-1") and full
    # service names ("rgw.zone-1", as orch ls reports and the suites
    # configure) are accepted and normalized to the bare id
    rgw_sections = []
    service_id = config.get("rgw_service_id")
    if isinstance(service_id, list):
        rgw_sections = [
            f"client.rgw.{utils.normalize_service_id(s)}" for s in service_id
        ]
    elif service_id:
        rgw_sections = [f"client.rgw.{utils.normalize_service_id(service_id)}"]
    else:
        # service names from orch ls look like "rgw.<svc_id>"; the config
        # section for every daemon of that service is "client.rgw.<svc_id>"
        # (a prefix of each daemon name "rgw.<svc_id>.<host>")
        rgw_sections = [f"client.{svc}" for svc in utils.rgw_service_names(admin)]
    if not rgw_sections:
        rgw_sections = ["client.rgw"]

    report = {
        "applied": [],
        "skipped": [],
        "failed": [],
        "dev_missing": [],
        "verified": [],
    }

    def _set(section, option, value):
        if option in skip:
            report["skipped"].append(f"{section}/{option}")
            return
        try:
            utils.ceph_config_set(admin, section, option, value)
            report["applied"].append(f"{section}/{option}={value}")
        except CommandFailed as exc:
            log.error(f"failed to set {section}/{option}={value}: {exc}")
            report["failed"].append(f"{section}/{option}: {exc}")

    for section, opts in sections.items():
        if section != "client.rgw":
            for option, value in opts.items():
                _set(section, option, value)
        else:
            for rgw_section in rgw_sections:
                for option, value in opts.items():
                    _set(rgw_section, option, value)

    # dev-tier gate: the scenarios doc requires asserting these are accepted
    for section, option in DEV_OPTIONS:
        target = rgw_sections[0] if section == "client.rgw" else section
        try:
            effective = utils.ceph_config_get(admin, target, option)
        except CommandFailed:
            effective = None
        if effective is None:
            report["dev_missing"].append(f"{section}/{option}")
            log.warning(
                f"dev-tier option {section}/{option} not accepted by this "
                "build — scenarios depending on it must be skipped"
            )

    return report


def verify_custom_config(cluster, config=None):
    """Verify effective option values on the live RGW daemons.

    Reads back every applied option via ``ceph config get <daemon>`` for one
    rgw daemon per service and compares against the intended value.

    Returns (all_ok, mismatches).
    """
    config = config or {}
    admin = utils.get_admin_node(cluster)
    mismatches = []
    daemons = utils.get_rgw_daemons(admin)
    if not daemons:
        return False, ["no rgw daemons found"]

    # one representative daemon per service
    seen, probe_daemons = set(), []
    for daemon in daemons:
        svc = ".".join(daemon["daemon_name"].split(".")[:2])
        if svc not in seen:
            seen.add(svc)
            probe_daemons.append(daemon["daemon_name"])

    sections = {s: dict(o) for s, o in CUSTOM_CONFIG.items()}
    if config.get("apply_memory_targets"):
        for section, opts in MEMORY_TARGETS.items():
            sections.setdefault(section, {}).update(opts)

    all_ok = True
    for section, opts in sections.items():
        if section == "client.rgw":
            # probe via the rgw daemon identities
            for daemon in probe_daemons:
                for option, value in opts.items():
                    effective = utils.ceph_config_get(admin, daemon, option)
                    if effective is None or effective != value:
                        all_ok = False
                        mismatches.append(
                            f"{daemon}/{option}: want {value}, got {effective}"
                        )
        else:
            who = {"global": "global"}.get(section, section)
            for option, value in opts.items():
                effective = utils.ceph_config_get(admin, who, option)
                if effective is None or effective != value:
                    all_ok = False
                    mismatches.append(
                        f"{section}/{option}: want {value}, got {effective}"
                    )
    return all_ok, mismatches


def restart_rgw_services(cluster, config=None):
    """Restart all rgw services so stored config takes effect.

    rgw_service_id accepts the same forms as apply_custom_config (a bare
    id, a full service name, or a list of either); the default restarts
    every rgw service the orchestrator knows.
    """
    config = config or {}
    admin = utils.get_admin_node(cluster)
    service_id = config.get("rgw_service_id")
    if isinstance(service_id, list):
        ids = [utils.normalize_service_id(s) for s in service_id]
    elif service_id:
        ids = [utils.normalize_service_id(service_id)]
    else:
        ids = [utils.normalize_service_id(s) for s in utils.rgw_service_names(admin)]
    return [utils.restart_rgw_service(admin, i) for i in ids]
