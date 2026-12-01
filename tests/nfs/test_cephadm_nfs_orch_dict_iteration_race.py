"""
cephadm dict-iteration race under NFS orch churn.

Polarion: CEPH-83633537 (nfs_rm_hammers), CEPH-83633538 (active_specs_churn)
Refs: IBMCEPH-17450, IBMCEPH-16552, IBMCEPHQE-25477
      tracker #79135 / #78521, upstream PRs #70897 / #70411

Modes (config.mode):
  nfs_rm_hammers (CEPH-83633537 / 17450):
    Deploy multi-host NFS, hammer orch ls/ps/host ls, orch rm --force,
    scan mgr/cephadm logs for ``dictionary changed size during iteration``.
  active_specs_churn (CEPH-83633538 / 16552):
    Concurrent ephemeral NFS apply/rm + orch hammers to stress
    ``active_specs`` / orphan-remove path while scanning the same oracle.
"""

import random
import string
import threading
import time
import traceback
from datetime import datetime

from ceph.waiter import WaitUntil
from cli.exceptions import ConfigError, OperationFailedError
from tests.nfs.nfs_operations import create_nfs_via_file_and_verify
from utility.log import Log

log = Log(__name__)

DICT_ITERATION = "dictionary changed size during iteration"
ORCH_RM_WAIT = 300
HAMMER_CMDS = (
    "ceph orch ls",
    "ceph orch ps",
    "ceph orch host ls",
)


def _rand(n=4):
    return "".join(random.choice(string.ascii_lowercase + string.digits) for _ in range(n))


def _ceph(node, cmd, check_ec=True, timeout=120):
    return node.exec_command(sudo=True, cmd=cmd, check_ec=check_ec, timeout=timeout)


def _port_free(node, port):
    out, _ = _ceph(node, f"ss -H -tln sport = :{port}", check_ec=False, timeout=30)
    return not (out or "").strip()


def _pick_ports(nfs_nodes, count, start=51000):
    reserved = set()
    ports = []
    port = start
    while len(ports) < count and port < 65000:
        if port not in reserved and all(_port_free(n, port) for n in nfs_nodes):
            ports.append(port)
            reserved.add(port)
        port += 1
    if len(ports) < count:
        raise ConfigError(f"Could not find {count} free NFS ports (found {len(ports)})")
    return ports


def _nfs_spec(service_id, hosts, port, mon_port, qos_port=None):
    spec = {
        "service_type": "nfs",
        "service_id": service_id,
        "placement": {"hosts": hosts},
        "spec": {"port": port, "monitoring_port": mon_port},
    }
    if qos_port is not None:
        spec["spec"]["cluster_qos_port"] = qos_port
    return spec


def _orch_rm_nfs(installer, service_id, timeout=ORCH_RM_WAIT):
    name = f"nfs.{service_id}"
    log.info("ceph orch rm %s --force", name)
    _ceph(installer, f"ceph orch rm {name} --force", check_ec=False)
    for _ in WaitUntil(timeout=timeout, interval=5):
        out, _ = _ceph(
            installer,
            f"ceph orch ls --service-name {name} --format json",
            check_ec=False,
        )
        text = (out or "").strip()
        if not text or text in ("[]", "null") or "No services reported" in text:
            log.info("Removed %s", name)
            return
        # empty list after parse
        if text.startswith("[") and text.rstrip().endswith("]") and len(text) <= 3:
            log.info("Removed %s", name)
            return
    raise OperationFailedError(f"{name} still present after orch rm ({timeout}s)")


def _wait_nfs_running(installer, service_id, expect_size, timeout=180):
    name = f"nfs.{service_id}"
    for _ in WaitUntil(timeout=timeout, interval=5):
        out, _ = _ceph(
            installer,
            f"ceph orch ls --service-name {name} --format json",
            check_ec=False,
        )
        try:
            import json

            rows = json.loads(out or "[]")
        except Exception:
            continue
        if not rows:
            continue
        status = rows[0].get("status") or {}
        running = int(status.get("running") or 0)
        size = int(status.get("size") or 0)
        if running >= expect_size and size >= expect_size:
            log.info("%s running=%s size=%s", name, running, size)
            return
    raise OperationFailedError(
        f"{name} did not reach running>={expect_size} within {timeout}s"
    )


class _OrchHammer:
    """Background orch ls/ps/host ls loop."""

    def __init__(self, installer):
        self.installer = installer
        self._stop = threading.Event()
        self.errors = []
        self.iters = 0
        self._thread = None

    def start(self):
        self._thread = threading.Thread(target=self._run, name="orch-hammer", daemon=True)
        self._thread.start()

    def stop(self, join_timeout=60):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=join_timeout)

    def _run(self):
        while not self._stop.is_set():
            for cmd in HAMMER_CMDS:
                if self._stop.is_set():
                    break
                try:
                    _ceph(self.installer, cmd, check_ec=False, timeout=60)
                    self.iters += 1
                except Exception as exc:
                    self.errors.append(f"{cmd}: {exc}")
                    log.debug("hammer error %s", exc)
            time.sleep(0.2)


def _mgr_nodes(ceph_cluster):
    nodes = ceph_cluster.get_nodes(role="mgr")
    if not nodes:
        nodes = ceph_cluster.get_nodes(role="mon")
    return nodes or [ceph_cluster.get_nodes(role="installer")[0]]


def _scan_dict_iteration(mgr_nodes, since):
    """Return list of hits of DICT_ITERATION since timestamp on mgr hosts."""
    hits = []
    # journalctl --since accepts 'YYYY-MM-DD HH:MM:SS'
    since_arg = since.strftime("%Y-%m-%d %H:%M:%S")
    for node in mgr_nodes:
        cmd = (
            f"journalctl --since '{since_arg}' --no-pager 2>/dev/null "
            f"| grep -F '{DICT_ITERATION}' || true"
        )
        out, _ = _ceph(node, cmd, check_ec=False, timeout=120)
        text = (out or "").strip()
        if text:
            hits.append((node.hostname, text[:2000]))
        # also cephadm.log if present
        out2, _ = _ceph(
            node,
            f"grep -F '{DICT_ITERATION}' /var/log/ceph/*/cephadm.log 2>/dev/null || true",
            check_ec=False,
            timeout=60,
        )
        text2 = (out2 or "").strip()
        if text2 and DICT_ITERATION in text2:
            # only count lines that may be new — best-effort; journal is primary
            hits.append((node.hostname + ":cephadm.log", text2[:2000]))
    return hits


def _orch_usable(installer):
    out, err = _ceph(installer, "ceph orch ls", check_ec=False, timeout=90)
    if getattr(installer, "exit_status", 0):
        raise OperationFailedError(
            f"ceph orch ls failed after churn "
            f"(rc={installer.exit_status}): {out or err}"
        )
    # health may warn for unrelated reasons; ensure no cephadm module crash string
    hout, _ = _ceph(installer, "ceph health detail", check_ec=False, timeout=60)
    if DICT_ITERATION in (hout or ""):
        raise OperationFailedError(
            f"ceph health detail still reports dict-iteration: {(hout or '')[:1500]}"
        )


def _run_nfs_rm_hammers(ceph_cluster, config):
    installer = ceph_cluster.get_nodes(role="installer")[0]
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    if len(nfs_nodes) < 2:
        raise ConfigError("TC-1 requires >=2 NFS-labeled hosts")
    hosts = [n.hostname for n in nfs_nodes[:2]]
    iterations = int(config.get("iterations", 20))
    use_qos = bool(config.get("enable_cluster_qos_port", False))
    mgr_nodes = _mgr_nodes(ceph_cluster)
    failures = []

    for i in range(iterations):
        sid = f"stresnfs{_rand()}"
        nports = 3 if use_qos else 2
        ports = _pick_ports(nfs_nodes, nports, start=int(config.get("port_scan_start", 51000)))
        qos = ports[2] if use_qos else None
        spec = _nfs_spec(sid, hosts, ports[0], ports[1], qos)
        log.info(
            "[nfs_rm_hammers] iter %s/%s deploy nfs.%s on %s ports=%s",
            i + 1,
            iterations,
            sid,
            hosts,
            ports,
        )
        since = datetime.now()
        hammer = _OrchHammer(installer)
        try:
            if not create_nfs_via_file_and_verify(
                installer, [spec], int(config.get("timeout", 300)), nfs_nodes
            ):
                raise OperationFailedError(f"Failed to deploy nfs.{sid}")
            _wait_nfs_running(installer, sid, expect_size=len(hosts))
            hammer.start()
            time.sleep(float(config.get("hammer_warmup_sec", 2)))
            _orch_rm_nfs(installer, sid)
            hammer.stop()
            hits = _scan_dict_iteration(mgr_nodes, since)
            if hits:
                msg = f"iter {i+1}: found {DICT_ITERATION} after orch rm nfs.{sid}"
                log.error("%s\n%s", msg, hits[0][1][:800])
                failures.append(msg)
            _orch_usable(installer)
        except Exception as exc:
            hammer.stop()
            log.error("[nfs_rm_hammers] iter %s failed: %s", i + 1, exc)
            log.error(traceback.format_exc())
            failures.append(f"iter {i+1}: {exc}")
            try:
                _orch_rm_nfs(installer, sid)
            except Exception as cleanup_exc:
                log.warning("cleanup orch rm nfs.%s: %s", sid, cleanup_exc)
        finally:
            if hammer._thread and hammer._thread.is_alive():
                hammer.stop()

    if failures:
        raise OperationFailedError(
            f"nfs_rm_hammers failed {len(failures)}/{iterations}: "
            + "; ".join(failures[:5])
        )
    log.info("PASS nfs_rm_hammers: %s iterations, no dict-iteration", iterations)


def _run_active_specs_churn(ceph_cluster, config):
    installer = ceph_cluster.get_nodes(role="installer")[0]
    nfs_nodes = ceph_cluster.get_nodes("nfs")
    if len(nfs_nodes) < 2:
        raise ConfigError("TC-2 requires >=2 NFS-labeled hosts")
    hosts = [n.hostname for n in nfs_nodes[:2]]
    iterations = int(config.get("iterations", 20))
    use_qos = bool(config.get("enable_cluster_qos_port", False))
    mgr_nodes = _mgr_nodes(ceph_cluster)
    since = datetime.now()
    hammer = _OrchHammer(installer)
    hammer.start()
    failures = []
    live = []

    try:
        for i in range(iterations):
            sid = f"churn{_rand()}"
            nports = 3 if use_qos else 2
            ports = _pick_ports(
                nfs_nodes, nports, start=int(config.get("port_scan_start", 52000))
            )
            qos = ports[2] if use_qos else None
            spec = _nfs_spec(sid, hosts, ports[0], ports[1], qos)
            log.info(
                "[active_specs_churn] iter %s/%s apply+rm nfs.%s",
                i + 1,
                iterations,
                sid,
            )
            try:
                if not create_nfs_via_file_and_verify(
                    installer, [spec], int(config.get("timeout", 300)), nfs_nodes
                ):
                    raise OperationFailedError(f"Failed to deploy nfs.{sid}")
                live.append(sid)
                # brief overlap with hammers before remove
                time.sleep(float(config.get("churn_hold_sec", 1)))
                _orch_rm_nfs(installer, sid)
                live.remove(sid)
            except Exception as exc:
                log.error("[active_specs_churn] iter %s: %s", i + 1, exc)
                failures.append(f"iter {i+1}: {exc}")
                try:
                    _orch_rm_nfs(installer, sid)
                    if sid in live:
                        live.remove(sid)
                except Exception as cleanup_exc:
                    log.warning("cleanup nfs.%s: %s", sid, cleanup_exc)
        # let serve loop / orphan scan continue briefly under hammers
        time.sleep(float(config.get("post_churn_sec", 15)))
    finally:
        hammer.stop()
        for sid in list(live):
            try:
                _orch_rm_nfs(installer, sid)
            except Exception as cleanup_exc:
                log.warning("final cleanup nfs.%s: %s", sid, cleanup_exc)

    hits = _scan_dict_iteration(mgr_nodes, since)
    if hits:
        raise OperationFailedError(
            f"active_specs_churn: found {DICT_ITERATION}:\n{hits[0][1][:1500]}"
        )
    if failures:
        raise OperationFailedError(
            f"active_specs_churn deploy/rm errors {len(failures)}/{iterations}: "
            + "; ".join(failures[:5])
        )
    _orch_usable(installer)
    log.info(
        "PASS active_specs_churn: %s iterations, hammer_iters=%s, no dict-iteration",
        iterations,
        hammer.iters,
    )


def run(ceph_cluster, **kw):
    """Run cephadm NFS orch dict-iteration race coverage."""
    config = kw.get("config") or {}
    mode = config.get("mode", "nfs_rm_hammers")
    log.info("Starting test_cephadm_nfs_orch_dict_iteration_race mode=%s", mode)
    try:
        if mode == "nfs_rm_hammers":
            _run_nfs_rm_hammers(ceph_cluster, config)
        elif mode == "active_specs_churn":
            _run_active_specs_churn(ceph_cluster, config)
        else:
            raise ConfigError(f"Unknown mode={mode!r}")
        return 0
    except Exception as exc:
        log.error("FAIL mode=%s: %s", mode, exc)
        log.error(traceback.format_exc())
        return 1
