"""Fail the suite unless prometheus and node-exporter are running.

MCM attach expects both daemons. cephadm bootstrap starts the monitoring
stack unless ``--skip-monitoring-stack`` is set. This step checks the live
cluster and returns 1 when either daemon is missing.
"""

import json
import time

from utility.log import Log

LOG = Log(__name__)

REQUIRED = ("prometheus", "node-exporter")


def _as_text(value):
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value or ""


def _shell_prefix(rhbuild):
    if str(rhbuild or "").startswith("4"):
        return "sudo"
    return "sudo cephadm shell --"


def _load_json(text):
    raw = _as_text(text)
    start = raw.find("[")
    obj = raw.find("{")
    if start < 0 or (obj >= 0 and obj < start):
        start = obj
    if start < 0:
        raise ValueError("Command output has no JSON")
    return json.loads(raw[start:])


def _rows(payload):
    if isinstance(payload, list):
        return payload
    if isinstance(payload, dict):
        for key in ("daemons", "items"):
            if isinstance(payload.get(key), list):
                return payload[key]
    return []


def _running(rows, name):
    for row in rows:
        if not isinstance(row, dict):
            continue
        identity = " ".join(
            str(row.get(field) or "")
            for field in ("daemon_type", "daemon_name", "service_name")
        )
        if name not in identity:
            continue
        status = str(row.get("status_desc") or row.get("status") or "").lower()
        if "run" in status:
            return True
    return False


def run(ceph_cluster, config, **kwargs):
    """Return 0 when prometheus and node-exporter are running."""
    config = config or {}
    timeout = int(config.get("timeout-seconds", 600))
    interval = int(config.get("interval-seconds", 15))
    installer = ceph_cluster.get_nodes(role="installer")[0]
    prefix = _shell_prefix(config.get("rhbuild"))
    deadline = time.time() + timeout
    missing = list(REQUIRED)
    while time.time() < deadline:
        try:
            out, _err = installer.exec_command(cmd="%s ceph orch ps -f json" % prefix)
            rows = _rows(_load_json(out))
        except Exception as exc:  # noqa: BLE001 - orch may not be ready yet
            LOG.info("ceph orch ps is not ready: %s", exc)
            time.sleep(interval)
            continue
        missing = [name for name in REQUIRED if not _running(rows, name)]
        if not missing:
            LOG.info("Monitoring daemons are running: %s", ", ".join(REQUIRED))
            return 0
        LOG.info("Still waiting for %s", ", ".join(missing))
        time.sleep(interval)
    LOG.error(
        "Monitoring daemons not running after %ss: %s", timeout, ", ".join(missing)
    )
    return 1
