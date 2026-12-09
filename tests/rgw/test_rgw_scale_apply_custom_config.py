"""Apply and verify the production-mirrored ("custom") RGW configuration.

Suite gate step for the RGW scale campaign: pushes the custom config
(see tests/rgw/scale/custom_conf.py) into the config store, restarts the RGW
services so the options take effect, and verifies the effective values on
the live daemons.

Config keys (all optional):
    rgw_service_id:        limit client.rgw options to these services (str
                           or list; bare id "zone-1" or full service name
                           "rgw.zone-1")
    apply_memory_targets:  also apply 128G mon / 40G osd targets (lab: no)
    apply_debug_quiet:     also set debug_rgw=0/5 (default: keep logs)
    skip:                  list of option names to skip
    overrides:             {section: {option: value}} merged on top
    expect_dev_options:    fail if a dev-tier option is missing (default true)

Entry point: run(**kw) — returns 0 when the custom config is in force.
"""

from tests.rgw.scale import custom_conf, utils
from utility.log import Log

log = Log(__name__)


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]

    admin = utils.get_admin_node(cluster)
    utils.wait_for_healthy(admin)

    log.info("applying custom RGW configuration")
    report = custom_conf.apply_custom_config(cluster, config)
    log.info(f"apply report: {report}")

    if report["failed"]:
        log.error(f"options failed to apply: {report['failed']}")
        return 1

    if config.get("expect_dev_options", True) and report["dev_missing"]:
        log.error(
            f"dev-tier options missing on this build: {report['dev_missing']} "
            "— scenarios needing them (R2/R5/R19/R32 style) cannot run"
        )
        return 1

    log.info("restarting RGW services so stored config takes effect")
    custom_conf.restart_rgw_services(cluster, config)
    utils.wait_for_healthy(admin, timeout=900)

    log.info("verifying effective config on live daemons")
    all_ok, mismatches = custom_conf.verify_custom_config(cluster, config)
    if not all_ok:
        log.error(f"custom config verification mismatches: {mismatches}")
        return 1

    log.info("custom RGW configuration applied and verified")
    return 0
