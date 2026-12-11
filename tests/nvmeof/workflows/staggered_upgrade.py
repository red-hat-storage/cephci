"""Staggered NVMe-oF upgrade sequence for IBMCEPH-15679.

The driver does not deploy gateways, start I/O, or wait for gateway
initialization. Callers do that. ``run_staggered_nvmeof_upgrade`` runs the
whole sequence. The tier-3 feature test calls the three steps itself so it
can start FIO after ``--daemon-types nvmeof`` has been refused and before
the Ceph-image daemons are upgraded.
"""

import json
import sys
import time
from contextlib import contextmanager

from cli.ceph.ceph import Ceph
from cli.cephadm.cephadm import CephAdm
from cli.utilities.operations import wait_for_cluster_health
from utility.log import Log

LOG = Log(__name__)

CEPH_IMAGE_UPGRADE_ORDER = [
    "mgr",
    "mon",
    "crash",
    "osd",
    "mds",
    "rgw",
    "rbd-mirror",
    "cephfs-mirror",
    "ceph-exporter",
    "iscsi",
    "nfs",
    "node-proxy",
]

OSD_FLAGS = ("noout", "noscrub", "nodeep-scrub")
NVMEOF_UPGRADE_TIMEOUT = 3600
NVMEOF_STATUS_INTERVAL = 5


class StaggeredNvmeofUpgradeError(Exception):
    """Staggered NVMe-oF upgrade did not behave as required."""


def set_staggered_osd_flags(ceph_cluster):
    """Set the OSD flags used for the rest of a staggered upgrade."""
    node = ceph_cluster.get_nodes(role="mon")[0]
    for flag in OSD_FLAGS:
        LOG.info("Setting OSD flag %s", flag)
        if CephAdm(node).ceph.osd.set(flag):
            raise StaggeredNvmeofUpgradeError(f"Unable to set OSD flag {flag}")


def unset_staggered_osd_flags(ceph_cluster):
    """Clear the OSD flags set for a staggered upgrade."""
    node = ceph_cluster.get_nodes(role="mon")[0]
    for flag in OSD_FLAGS:
        LOG.info("Unsetting OSD flag %s", flag)
        if CephAdm(node).ceph.osd.unset(flag):
            raise StaggeredNvmeofUpgradeError(f"Unable to unset OSD flag {flag}")


def assert_cluster_not_health_err(ceph_cluster, timeout=300, interval=10):
    """Fail when the cluster stays in HEALTH_ERR.

    HEALTH_OK and HEALTH_WARN are both acceptable. A HEALTH_ERR that clears
    before ``timeout`` is also acceptable.
    """
    node = ceph_cluster.get_nodes(role="client")[0]
    status = str(Ceph(node).health())
    LOG.info("Cluster health is %s", status)
    if "HEALTH_OK" in status or "HEALTH_WARN" in status:
        return
    if "HEALTH_ERR" not in status:
        if wait_for_cluster_health(node, "HEALTH_OK", timeout, interval):
            return
        status = str(Ceph(node).health())
    else:
        LOG.info("Cluster is HEALTH_ERR; waiting up to %ss for recovery", timeout)
        deadline = time.time() + timeout
        while time.time() < deadline:
            time.sleep(interval)
            status = str(Ceph(node).health())
            LOG.info("Cluster health is %s", status)
            if "HEALTH_OK" in status or "HEALTH_WARN" in status:
                return
    if "HEALTH_ERR" in str(status):
        raise StaggeredNvmeofUpgradeError(f"Cluster in HEALTH_ERR state: {status}")
    raise StaggeredNvmeofUpgradeError(
        f"Cluster health is neither OK nor WARN: {status}"
    )


def assert_nvmeof_upgrade_rejected(orch, config):
    """Refuse ``--daemon-types nvmeof`` before earlier Ceph daemons are upgraded.

    A 9.1 mgr does not recognize ``nvmeof`` and returns ``unexpected daemon
    type``. A mgr that already contains IBMCEPH-15679 still refuses to start
    with nvmeof and returns ``Cannot start upgrade``. Either response is a
    valid pre-upgrade rejection. The command must not leave an upgrade running.
    """
    _require_upgrade_images(config)
    _require_nvmeof_daemons(orch)
    with _upgrade_args(config, "nvmeof"):
        out, err = _command_output(orch.start_upgrade(config, check_status=False))
    text = f"{out}\n{err}"
    LOG.info("Early nvmeof upgrade start output: %s", text)
    if "unexpected daemon type" in text:
        LOG.info(
            "Active mgr does not recognize nvmeof yet. Earlier daemon types "
            "will be upgraded first; nvmeof is attempted again after mgr is "
            "on the target image"
        )
    elif "Cannot start upgrade" not in text:
        raise StaggeredNvmeofUpgradeError(
            "Expected --daemon-types nvmeof to be rejected until earlier "
            f"daemon types are upgraded: {text}"
        )
    status = orch.upgrade_status()
    if status.get("in_progress"):
        raise StaggeredNvmeofUpgradeError(
            "NVMe-oF upgrade started before earlier daemon types were upgraded: "
            f"{status}"
        )


def upgrade_deployed_ceph_image_types(orch, config):
    """Upgrade each deployed Ceph-image daemon type, one type at a time.

    NVMe-oF container ids must be unchanged after every type. A change is
    the IBMCEPH-21410 regression (gateways redeployed before the nvmeof step).
    """
    _require_upgrade_images(config)
    before_types = _container_ids(orch)
    nvmeof_ids = {
        name: ids["container_id"]
        for name, ids in before_types.items()
        if ids["daemon_type"] == "nvmeof"
    }
    if not nvmeof_ids:
        raise StaggeredNvmeofUpgradeError("No nvmeof daemons are deployed")
    present = {ids["daemon_type"] for ids in before_types.values()}
    daemon_types = [dtype for dtype in CEPH_IMAGE_UPGRADE_ORDER if dtype in present]
    if not daemon_types:
        raise StaggeredNvmeofUpgradeError(
            "No Ceph-image daemons are deployed to upgrade before nvmeof"
        )
    LOG.info("Staggered Ceph-image daemon types: %s", daemon_types)
    for daemon_type in daemon_types:
        LOG.info("Staggered upgrade of daemon type %s", daemon_type)
        _upgrade_check(orch, config)
        with _upgrade_args(config, daemon_type):
            orch.start_upgrade(config)
        orch.monitor_upgrade_status()
        current = _container_ids(orch, daemon_type="nvmeof")
        current_ids = {name: item["container_id"] for name, item in current.items()}
        if current_ids != nvmeof_ids:
            raise StaggeredNvmeofUpgradeError(
                "NVMe-oF container ids changed during the "
                f"{daemon_type} staggered step (IBMCEPH-21410). "
                f"before={nvmeof_ids} after={current_ids}"
            )


def upgrade_nvmeof_daemons(orch, config):
    """Upgrade only NVMe-oF daemons and require that they are the ones redeployed."""
    _require_upgrade_images(config)
    before = _container_ids(orch)
    nvmeof_before = {
        name: item["container_id"]
        for name, item in before.items()
        if item["daemon_type"] == "nvmeof"
    }
    other_before = {
        name: item["container_id"]
        for name, item in before.items()
        if item["daemon_type"] != "nvmeof"
    }
    if not nvmeof_before:
        raise StaggeredNvmeofUpgradeError("No nvmeof daemons are deployed")
    _upgrade_check(orch, config)
    with _upgrade_args(config, "nvmeof"):
        out, err = _command_output(orch.start_upgrade(config, check_status=False))
    text = f"{out}\n{err}"
    LOG.info("NVMe-oF upgrade start output: %s", text)
    if "unexpected daemon type" in text or "Cannot start upgrade" in text:
        raise StaggeredNvmeofUpgradeError(
            "NVMe-oF upgrade was not accepted after earlier daemon types "
            f"were upgraded: {text}"
        )
    _poll_nvmeof_upgrade(orch)
    after = _container_ids(orch)
    nvmeof_after = {
        name: item["container_id"]
        for name, item in after.items()
        if item["daemon_type"] == "nvmeof"
    }
    other_after = {
        name: item["container_id"]
        for name, item in after.items()
        if item["daemon_type"] != "nvmeof"
    }
    unchanged = [
        name
        for name, container_id in nvmeof_before.items()
        if nvmeof_after.get(name) == container_id
    ]
    if unchanged or set(nvmeof_before) != set(nvmeof_after):
        raise StaggeredNvmeofUpgradeError(
            "NVMe-oF staggered step did not redeploy every gateway. "
            f"before={nvmeof_before} after={nvmeof_after}"
        )
    if other_before != other_after:
        raise StaggeredNvmeofUpgradeError(
            "Non-NVMe-oF container ids changed during the nvmeof staggered step. "
            f"before={other_before} after={other_after}"
        )


def run_staggered_nvmeof_upgrade(orch, ceph_cluster, config):
    """Run the basic staggered NVMe-oF upgrade from rejection through nvmeof.

    Sets OSD flags before the first upgrade start and clears them afterward,
    including when a later step fails.
    """
    set_staggered_osd_flags(ceph_cluster)
    try:
        assert_nvmeof_upgrade_rejected(orch, config)
        upgrade_deployed_ceph_image_types(orch, config)
        upgrade_nvmeof_daemons(orch, config)
    finally:
        try:
            unset_staggered_osd_flags(ceph_cluster)
        except StaggeredNvmeofUpgradeError:
            if sys.exc_info()[0] is None:
                raise
            LOG.exception("Failed to unset OSD flags after staggered upgrade")


def _require_upgrade_images(config):
    """Fail before an upgrade start when either target image is missing."""
    if not config.get("container_image"):
        raise StaggeredNvmeofUpgradeError(
            "container_image is required before a staggered upgrade"
        )
    overrides = config.get("overrides") or {}
    nvmeof_image = config.get("nvmeof_image") or overrides.get("nvmeof_image")
    if not nvmeof_image:
        raise StaggeredNvmeofUpgradeError(
            "nvmeof_image is required before a staggered upgrade"
        )


def _require_nvmeof_daemons(orch):
    ids = _container_ids(orch, daemon_type="nvmeof")
    if not ids:
        raise StaggeredNvmeofUpgradeError("No nvmeof daemons are deployed")
    return ids


def _upgrade_check(orch, config):
    LOG.info("Checking upgrade image %s", config["container_image"])
    orch.upgrade_check(image=config["container_image"])


def _poll_nvmeof_upgrade(orch, timeout=NVMEOF_UPGRADE_TIMEOUT):
    """Wait until the nvmeof upgrade finishes and require a nvmeof status sample."""
    deadline = time.time() + timeout
    saw_nvmeof = False
    last = None
    while time.time() < deadline:
        last = orch.upgrade_status()
        LOG.info("Upgrade status: %s", last)
        which = str(last.get("which") or "")
        if last.get("in_progress") and "nvmeof" in which.lower():
            saw_nvmeof = True
        if not last.get("in_progress"):
            if not saw_nvmeof:
                raise StaggeredNvmeofUpgradeError(
                    "NVMe-oF upgrade finished without a status sample whose "
                    f"which contains nvmeof: {last}"
                )
            return
        time.sleep(NVMEOF_STATUS_INTERVAL)
    raise StaggeredNvmeofUpgradeError(
        f"NVMe-oF staggered upgrade did not finish within {timeout}s: {last}"
    )


def _container_ids(orch, daemon_type=None, attempts=5, delay=5):
    """Return ``{daemon_name: {daemon_type, container_id}}`` from ``ceph orch ps``.

    Retries when a daemon is listed without a container id, which happens
    while cephadm is still recording a redeploy.
    """
    last_missing = None
    for attempt in range(1, attempts + 1):
        daemons = _orch_ps(orch)
        selected = []
        missing = []
        for daemon in daemons:
            dtype = daemon.get("daemon_type")
            if daemon_type and dtype != daemon_type:
                continue
            name = daemon.get("daemon_name") or (f"{dtype}.{daemon.get('daemon_id')}")
            container_id = daemon.get("container_id")
            if not container_id:
                missing.append(name)
                continue
            selected.append((name, dtype, container_id))
        if not missing:
            return {
                name: {"daemon_type": dtype, "container_id": container_id}
                for name, dtype, container_id in selected
            }
        last_missing = missing
        LOG.info(
            "ceph orch ps is missing container ids for %s (attempt %s/%s)",
            missing,
            attempt,
            attempts,
        )
        time.sleep(delay)
    raise StaggeredNvmeofUpgradeError(
        f"ceph orch ps has no container_id for {last_missing}"
    )


def _orch_ps(orch):
    out, _ = orch.ps({"base_cmd_args": {"format": "json"}})
    parsed = _parse_json(out)
    if isinstance(parsed, dict):
        parsed = parsed.get("daemons") or parsed.get("ps") or []
    if not isinstance(parsed, list):
        raise StaggeredNvmeofUpgradeError(
            f"Unexpected ceph orch ps payload: {parsed!r}"
        )
    return parsed


def _parse_json(out):
    if isinstance(out, bytes):
        out = out.decode()
    return json.loads(str(out))


def _command_output(result):
    if isinstance(result, tuple):
        out = result[0] if result else ""
        err = result[1] if len(result) > 1 else ""
        return out or "", err or ""
    return result or "", ""


@contextmanager
def _upgrade_args(config, daemon_type):
    """Point ``config['args']`` at one daemon type, then restore it."""
    previous = config.get("args")
    config["args"] = {"image": "latest", "daemon_types": daemon_type}
    try:
        yield
    finally:
        if previous is None:
            config.pop("args", None)
        else:
            config["args"] = previous
