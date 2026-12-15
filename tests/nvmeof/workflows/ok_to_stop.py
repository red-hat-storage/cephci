"""
NVMe-oF ok-to-stop helpers.

Shared utilities for testing ``ceph nvme-gw ok-to-stop`` and cephadm
serialized redeploy/upgrade behaviour under continuous IO.
"""

from __future__ import annotations

import json
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

from ceph.ceph_admin.orch import Orch
from cli.ceph.nvme_gw import NvmeGw
from tests.nvmeof.workflows.nvme_utils import validate_io
from utility.log import Log

LOG = Log(__name__)

MAX_DOWN_GWS_OPT = "mon_nvmeofgw_max_down_gws"
DEFAULT_GW_READY_TIMEOUT = 900
DEFAULT_POLL_INTERVAL = 10
DEFAULT_FAST_RETRY_SEC = 120
DEFAULT_FIO_STALL_GRACE_SEC = 30
DEFAULT_FIO_WATCHDOG_INTERVAL = 5
DEFAULT_FIO_OUTPUT_DIR = "/tmp/cephci_nvmeof_ok_to_stop_fio"
DELAYING_REDEPLOY_RE = re.compile(r"Delaying redeploy.*nvmeof", re.IGNORECASE)


class OkToStopError(Exception):
    """Hard failure for ok-to-stop automation."""


class GracefulReport:
    """Collect soft/hard failures and dump diagnostic context on raise/finalize."""

    def __init__(self, orch: Orch, nvme_service=None, pool: str = "", group: str = ""):
        self.orch = orch
        self.nvme_service = nvme_service
        self.pool = pool or getattr(nvme_service, "nvme_metadata_pool", "")
        self.group = group or getattr(nvme_service, "group", "")
        self.soft: List[str] = []
        self.hard: List[str] = []
        self.notes: List[str] = []

    def soft_fail(self, msg: str):
        LOG.warning("[soft] %s", msg)
        self.soft.append(msg)

    def hard_fail(self, msg: str):
        LOG.error("[hard] %s", msg)
        self.hard.append(msg)

    def note(self, msg: str):
        LOG.info("%s", msg)
        self.notes.append(msg)

    def dump_evidence(self, initiator_nodes=None):
        """Best-effort dump of show/ps/mgr logs for failure analysis."""
        try:
            show = self.orch.shell(
                args=[
                    "ceph",
                    "nvme-gw",
                    "show",
                    self.pool,
                    self.group if self.group is not None else "",
                    "-f",
                    "json",
                ]
            )[0]
            LOG.error("Evidence nvme-gw show:\n%s", show)
        except Exception as exc:
            LOG.error("Failed to dump nvme-gw show: %s", exc)

        try:
            ps_out = self.orch.shell(
                args=[
                    "ceph",
                    "orch",
                    "ps",
                    "--daemon_type",
                    "nvmeof",
                    "--format",
                    "yaml",
                ]
            )[0]
            LOG.error("Evidence orch ps nvmeof:\n%s", ps_out)
        except Exception as exc:
            LOG.error("Failed to dump orch ps: %s", exc)

        try:
            # Grep mgr logs for deferral / ok-to-stop lines (best effort).
            installer = getattr(self.orch, "installer", None)
            node = getattr(installer, "node", installer)
            if node:
                out, _ = node.exec_command(
                    sudo=True,
                    check_ec=False,
                    cmd=(
                        "grep -hE 'Delaying redeploy|ok-to-stop|nvme-gw' "
                        "/var/log/ceph/*/ceph-mgr.*.log 2>/dev/null | tail -n 50"
                    ),
                )
                LOG.error("Evidence mgr log excerpt:\n%s", out)
        except Exception as exc:
            LOG.error("Failed to dump mgr logs: %s", exc)

        for node in initiator_nodes or []:
            try:
                out, _ = node.exec_command(
                    sudo=True, check_ec=False, cmd="nvme list-subsys"
                )
                LOG.error("Evidence nvme list-subsys on %s:\n%s", node.hostname, out)
            except Exception as exc:
                LOG.error(
                    "Failed nvme list-subsys on %s: %s",
                    getattr(node, "hostname", node),
                    exc,
                )

    def raise_if_hard(self, initiator_nodes=None):
        if self.hard:
            self.dump_evidence(initiator_nodes=initiator_nodes)
            raise OkToStopError(
                "ok-to-stop hard failures:\n- " + "\n- ".join(self.hard)
            )

    def finalize(self, initiator_nodes=None):
        """Raise if any hard failures; log soft failures as warnings."""
        if self.soft:
            LOG.warning(
                "ok-to-stop soft failures (%s):\n- %s",
                len(self.soft),
                "\n- ".join(self.soft),
            )
        self.raise_if_hard(initiator_nodes=initiator_nodes)


def get_nvme_gw(orch: Orch) -> NvmeGw:
    return NvmeGw(orch.installer, "ceph")


def parse_nvme_gw_show(nvme_gw: NvmeGw, pool: str, group: str) -> Dict[str, Any]:
    """Return parsed ``ceph nvme-gw show`` JSON and a per-gw map."""
    raw = nvme_gw.show(pool, group, format="json")
    data = json.loads(raw) if isinstance(raw, str) else raw
    gateways = {}
    for gw in data.get("Created Gateways:", []) or []:
        gw_id = gw.get("gw-id")
        if not gw_id:
            continue
        gateways[gw_id] = {
            "gw-id": gw_id,
            "admin_state": gw.get("admin state") or gw.get("admin_state"),
            "Availability": gw.get("Availability"),
            "anagrp-id": gw.get("anagrp-id"),
            "ana states": gw.get("ana states"),
            "raw": gw,
        }
    return {"raw": data, "gateways": gateways}


def count_availability(show: Dict[str, Any]) -> Dict[str, Any]:
    """Count AVAILABLE vs non-AVAILABLE gateways from parse_nvme_gw_show output."""
    avail_ids = []
    down_ids = []
    for gw_id, st in (show.get("gateways") or {}).items():
        if st.get("Availability") == "AVAILABLE":
            avail_ids.append(gw_id)
        else:
            down_ids.append(gw_id)
    return {
        "num_avail": len(avail_ids),
        "num_down": len(down_ids),
        "avail_ids": avail_ids,
        "down_ids": down_ids,
        "num_gws": len(show.get("gateways") or {}),
    }


def get_max_down_gws(orch: Orch) -> int:
    out, _ = orch.shell(args=["ceph", "config", "get", "mon", MAX_DOWN_GWS_OPT])
    return int(str(out).strip())


def set_max_down_gws(orch: Orch, value: int) -> None:
    LOG.info("Setting %s = %s", MAX_DOWN_GWS_OPT, value)
    orch.shell(args=["ceph", "config", "set", "mon", MAX_DOWN_GWS_OPT, str(int(value))])


def assert_ok_to_stop(
    nvme_gw: NvmeGw,
    pool: str,
    group: str,
    gw_id: Optional[str] = None,
    disable_if_ok: Optional[bool] = None,
    expect_rc: Optional[Iterable[int]] = None,
    expect_success: Optional[bool] = None,
    expect_msg_re: Optional[str] = None,
    fmt: Optional[str] = None,
) -> Tuple[int, str, str]:
    """
    Run ok-to-stop and validate return code / message.

    Args:
        expect_rc: iterable of acceptable return codes
        expect_success: if True require rc==0; if False require rc!=0
        expect_msg_re: optional regex matched against stdout+stderr
    """
    rc, out, err = nvme_gw.ok_to_stop(
        pool,
        group,
        gw_id=gw_id,
        disable_if_ok=disable_if_ok,
        format=fmt,
    )
    combined = f"{out}\n{err}"
    LOG.info(
        "ok-to-stop pool=%s group=%s id=%s disable_if_ok=%s -> rc=%s out=%s err=%s",
        pool,
        group,
        gw_id,
        disable_if_ok,
        rc,
        out,
        err,
    )

    if expect_rc is not None:
        allowed = set(expect_rc)
        if rc not in allowed:
            raise OkToStopError(
                f"ok-to-stop rc={rc} not in {sorted(allowed)}; out={out} err={err}"
            )
    if expect_success is True and rc != 0:
        raise OkToStopError(f"ok-to-stop expected success, got rc={rc}: {combined}")
    if expect_success is False and rc == 0:
        raise OkToStopError(f"ok-to-stop expected failure, got rc=0: {combined}")
    if expect_msg_re and not re.search(expect_msg_re, combined, re.IGNORECASE):
        raise OkToStopError(
            f"ok-to-stop output did not match /{expect_msg_re}/: {combined}"
        )
    return rc, out, err


def _parse_init_time(value: Any) -> Optional[float]:
    """Parse gateway initialization_over_time into epoch seconds if possible."""
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if not text:
        return None
    # Try numeric epoch
    try:
        return float(text)
    except ValueError:
        pass
    # Common ISO / ctime-ish formats
    for fmt in (
        "%Y-%m-%d %H:%M:%S.%f%z",
        "%Y-%m-%d %H:%M:%S%z",
        "%Y-%m-%dT%H:%M:%S.%f%z",
        "%Y-%m-%dT%H:%M:%S%z",
        "%Y-%m-%d %H:%M:%S.%f",
        "%Y-%m-%d %H:%M:%S",
        "%Y-%m-%dT%H:%M:%S.%f",
        "%Y-%m-%dT%H:%M:%S",
        "%a %b %d %H:%M:%S %Y",
    ):
        try:
            dt = datetime.strptime(text, fmt)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            continue
    # Fallback: lexicographic compare still works if we keep raw string
    return None


def snapshot_gw_init_times(gateways, orch: Optional[Orch] = None) -> Dict[str, Dict]:
    """
    Snapshot per-gateway init metadata from ``gateway info`` and orch ps.

    Returns:
        {hostname_or_daemon: {initialization_over_time, initialization_over_epoch,
         gateway_initialization_over, ceph_version, orch_started, orch_last_refresh, raw_info}}
    """
    snaps: Dict[str, Dict] = {}
    orch_ps = {}
    if orch is not None:
        try:
            out, _ = orch.shell(
                args=[
                    "ceph",
                    "orch",
                    "ps",
                    "--daemon_type",
                    "nvmeof",
                    "--format",
                    "json",
                ]
            )
            for d in json.loads(out or "[]"):
                key = d.get("daemon_name") or d.get("daemon_id") or d.get("hostname")
                if key:
                    orch_ps[key] = d
                    if d.get("hostname"):
                        orch_ps[d["hostname"]] = d
        except Exception as exc:
            LOG.warning("Could not snapshot orch ps for init times: %s", exc)

    for gw in gateways or []:
        hostname = getattr(gw, "hostname", None) or gw.node.hostname
        daemon = getattr(gw, "daemon_name", None) or ""
        entry: Dict[str, Any] = {
            "hostname": hostname,
            "daemon_name": daemon,
            "gw_id": getattr(gw, "gw_id", None),
            "initialization_over_time": None,
            "initialization_over_epoch": None,
            "gateway_initialization_over": False,
            "ceph_version": None,
            "orch_started": None,
            "orch_last_refresh": None,
            "raw_info": {},
            "snapshot_ts": time.time(),
        }
        try:
            out, _ = gw.gateway.info(**{"base_cmd_args": {"format": "json"}})
            info = json.loads(out)
            entry["raw_info"] = info
            entry["gateway_initialization_over"] = bool(
                info.get("gateway_initialization_over")
            )
            init_over = info.get("initialization_over_time")
            entry["initialization_over_time"] = init_over
            entry["initialization_over_epoch"] = _parse_init_time(init_over)
            entry["ceph_version"] = info.get("ceph_version")
        except Exception as exc:
            LOG.warning("gateway info failed on %s: %s", hostname, exc)

        ps = orch_ps.get(daemon) or orch_ps.get(hostname) or {}
        entry["orch_started"] = ps.get("started") or ps.get("created")
        entry["orch_last_refresh"] = ps.get("last_refresh")
        snaps[hostname] = entry
        if daemon:
            snaps[daemon] = entry
        if entry.get("gw_id"):
            snaps[entry["gw_id"]] = entry
    return snaps


def wait_gw_redeployed(
    gw,
    pre_snap: Dict,
    nvme_gw: Optional[NvmeGw] = None,
    pool: str = "",
    group: str = "",
    orch: Optional[Orch] = None,
    timeout: int = DEFAULT_GW_READY_TIMEOUT,
    interval: int = DEFAULT_POLL_INTERVAL,
    expect_admin_enabled: bool = True,
) -> Dict:
    """
    Wait until a gateway has completed redeploy/init after ``pre_snap``.

    Pass when:
      - gateway_initialization_over is True
      - initialization_over_time advanced vs pre (when available), OR orch started advanced
      - if expect_admin_enabled: nvme-gw show Availability == AVAILABLE and admin ENABLED
      - if not expect_admin_enabled: admin DISABLED (Availability may stay CREATED /
        UNAVAILABLE until an explicit enable; do not require AVAILABLE)
    """
    hostname = getattr(gw, "hostname", None) or gw.node.hostname
    deadline = time.time() + timeout
    pre_epoch = pre_snap.get("initialization_over_epoch")
    pre_raw = pre_snap.get("initialization_over_time")
    pre_orch = pre_snap.get("orch_started") or pre_snap.get("orch_last_refresh")
    last: Dict[str, Any] = {}

    LOG.info(
        "Waiting for GW %s redeploy completion (timeout=%ss, expect_enabled=%s)",
        hostname,
        timeout,
        expect_admin_enabled,
    )
    while time.time() < deadline:
        snaps = snapshot_gw_init_times([gw], orch=orch)
        cur = snaps.get(hostname) or {}
        last = cur
        init_ok = bool(cur.get("gateway_initialization_over"))
        cur_epoch = cur.get("initialization_over_epoch")
        cur_raw = cur.get("initialization_over_time")
        time_advanced = False
        if pre_epoch is not None and cur_epoch is not None:
            time_advanced = cur_epoch > pre_epoch
        elif pre_raw and cur_raw:
            time_advanced = str(cur_raw) > str(pre_raw)
        else:
            # Fall back to orch ps timestamps / any init-over becoming true after snap
            cur_orch = cur.get("orch_started") or cur.get("orch_last_refresh")
            if pre_orch and cur_orch and str(cur_orch) != str(pre_orch):
                time_advanced = True
            elif init_ok and cur.get("snapshot_ts", 0) > pre_snap.get("snapshot_ts", 0):
                # Weak signal when init fields missing on older builds
                time_advanced = True

        show_ok = True
        admin_ok = True
        if nvme_gw and pool:
            try:
                show = parse_nvme_gw_show(nvme_gw, pool, group)
                gw_id = cur.get("gw_id") or getattr(gw, "gw_id", None)
                # Match by gw-id or hostname substring
                st = None
                if gw_id and gw_id in show["gateways"]:
                    st = show["gateways"][gw_id]
                else:
                    for gid, gst in show["gateways"].items():
                        if hostname in gid:
                            st = gst
                            break
                if st:
                    admin = (st.get("admin_state") or "").upper()
                    if expect_admin_enabled:
                        show_ok = st.get("Availability") == "AVAILABLE"
                        admin_ok = admin == "ENABLED"
                    else:
                        # Admin-disabled GWs commonly remain CREATED/UNAVAILABLE
                        # after redeploy until explicitly enabled (IBMCEPH-22816).
                        show_ok = True
                        admin_ok = admin == "DISABLED"
            except Exception as exc:
                LOG.debug("show check during wait_gw_redeployed: %s", exc)
                show_ok = False

        if init_ok and time_advanced and show_ok and admin_ok:
            LOG.info("GW %s redeploy complete: %s", hostname, cur)
            return cur

        time.sleep(interval)

    raise OkToStopError(
        f"Gateway {hostname} did not finish redeploy within {timeout}s; last={last}"
    )


def wait_group_stable(
    nvme_gw: NvmeGw,
    pool: str,
    group: str,
    expect_avail: Optional[int] = None,
    expect_enabled: bool = True,
    timeout: int = DEFAULT_GW_READY_TIMEOUT,
    interval: int = DEFAULT_POLL_INTERVAL,
) -> Dict[str, Any]:
    """Wait until expected number of GWs are AVAILABLE (+ ENABLED)."""
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        show = parse_nvme_gw_show(nvme_gw, pool, group)
        counts = count_availability(show)
        last = {"show": show, "counts": counts}
        ok_avail = expect_avail is None or counts["num_avail"] == expect_avail
        ok_admin = True
        if expect_enabled:
            for st in show["gateways"].values():
                if (st.get("admin_state") or "").upper() != "ENABLED":
                    ok_admin = False
                    break
        if ok_avail and ok_admin and counts["num_down"] == 0:
            LOG.info("Gateway group stable: %s", counts)
            return last
        time.sleep(interval)
    raise OkToStopError(
        f"Group {pool}/{group} not stable within {timeout}s; last={last.get('counts')}"
    )


def wait_gw_availability(
    nvme_gw: NvmeGw,
    pool: str,
    group: str,
    gw_id: str,
    availability: Optional[str] = None,
    admin_state: Optional[str] = None,
    timeout: int = DEFAULT_GW_READY_TIMEOUT,
    interval: int = DEFAULT_POLL_INTERVAL,
) -> Dict:
    """Wait until a specific GW reaches expected Availability / admin state."""
    deadline = time.time() + timeout
    last = {}
    while time.time() < deadline:
        show = parse_nvme_gw_show(nvme_gw, pool, group)
        st = show["gateways"].get(gw_id)
        if not st:
            for gid, gst in show["gateways"].items():
                if gw_id in gid or gid.endswith(gw_id):
                    st = gst
                    gw_id = gid
                    break
        last = st or {}
        if availability is None:
            avail_ok = True
        elif availability.startswith("!"):
            avail_ok = bool(st) and st.get("Availability") != availability[1:]
        else:
            avail_ok = bool(st) and st.get("Availability") == availability
        admin_ok = True
        if admin_state is not None:
            admin_ok = st is not None and (st.get("admin_state") or "").upper() == (
                admin_state.upper()
            )
        if st and avail_ok and admin_ok:
            return st
        time.sleep(interval)
    raise OkToStopError(
        f"GW {gw_id} did not reach availability={availability} "
        f"admin={admin_state} within {timeout}s; last={last}"
    )


def schedule_redeploy_daemon(orch: Orch, daemon_name: str) -> str:
    """Schedule ``ceph orch daemon redeploy <daemon>``."""
    # daemon_name may be client.<orch-daemon-name>
    name = daemon_name
    if name.startswith("client."):
        name = name[len("client.") :]
    out, err = orch.shell(args=["ceph", "orch", "daemon", "redeploy", name])
    text = out if isinstance(out, str) else str(out)
    LOG.info("Scheduled daemon redeploy %s: %s %s", name, text, err)
    if "Scheduled" not in text:
        raise OkToStopError(f"Daemon redeploy of {name} not scheduled: {text}")
    return text


def schedule_redeploy_service(orch: Orch, service_name: str) -> str:
    """Schedule ``ceph orch redeploy <service>``."""
    cmd = f"ceph orch redeploy {service_name}"
    LOG.info("Scheduling service redeploy: %s", cmd)
    out, err = orch.shell(args=[cmd])
    text = out if isinstance(out, str) else str(out)
    LOG.info("Service redeploy result: %s %s", text, err)
    return text


def assert_no_io_disruption(orch: Orch, namespaces, negative: bool = False) -> None:
    """Hard-fail if continuous IO is disrupted (via validate_io)."""
    if not namespaces:
        LOG.warning("assert_no_io_disruption called with empty namespaces; skipping")
        return
    validate_io(orch, namespaces, negative=negative)


def _dev_basename(path: str) -> str:
    return str(path).rstrip("/").split("/")[-1]


def _read_nvme_write_sectors(
    node, devices: Optional[List[str]] = None
) -> Dict[str, int]:
    """Return {device: write_sectors} from /sys/block/<dev>/stat for nvme devices."""
    stats: Dict[str, int] = {}
    if devices:
        devs = [_dev_basename(d) for d in devices]
    else:
        out, _ = node.exec_command(
            sudo=True,
            check_ec=False,
            cmd="ls -1 /sys/block | grep -E '^nvme' || true",
        )
        devs = [d.strip() for d in (out or "").splitlines() if d.strip()]

    for dev in devs:
        try:
            out, _ = node.exec_command(
                sudo=True,
                check_ec=False,
                cmd=f"cat /sys/block/{dev}/stat 2>/dev/null || true",
            )
            parts = (out or "").split()
            # field index 6 (0-based) is write sectors
            if len(parts) >= 7:
                stats[dev] = int(parts[6])
        except Exception as exc:
            LOG.debug("stat read failed for %s on %s: %s", dev, node.hostname, exc)
    return stats


def _fio_process_count(node) -> int:
    out, _ = node.exec_command(sudo=True, check_ec=False, cmd="pgrep -c fio || true")
    try:
        return int((out or "0").strip() or "0")
    except ValueError:
        return 0


def _count_live_nvme_paths(node) -> int:
    """Count Path entries with State=live from ``nvme list-subsys -o json`` if possible."""
    out, _ = node.exec_command(
        sudo=True, check_ec=False, cmd="nvme list-subsys -o json 2>/dev/null || true"
    )
    text = (out or "").strip()
    if not text:
        # Fallback: non-json list-subsys lines mentioning live
        out2, _ = node.exec_command(
            sudo=True, check_ec=False, cmd="nvme list-subsys 2>/dev/null || true"
        )
        return len(re.findall(r"\blive\b", out2 or "", flags=re.IGNORECASE))
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return len(re.findall(r"\blive\b", text, flags=re.IGNORECASE))

    live = 0
    # nvme-cli JSON shapes vary; walk conservatively
    entries = data if isinstance(data, list) else [data]
    for entry in entries:
        for subsys in entry.get("Subsystems", []) if isinstance(entry, dict) else []:
            for path in subsys.get("Paths", []) or []:
                if str(path.get("State", "")).lower() == "live":
                    live += 1
    return live


def parse_fio_json_artifacts(node, output_dir: str) -> List[Dict[str, Any]]:
    """Load fio JSON job files under output_dir on an initiator."""
    listing, _ = node.exec_command(
        sudo=True,
        check_ec=False,
        cmd=f"ls -1 {output_dir}/*_json {output_dir}/*.json 2>/dev/null || true",
    )
    artifacts = []
    for path in [p.strip() for p in (listing or "").splitlines() if p.strip()]:
        content, _ = node.exec_command(sudo=True, check_ec=False, cmd=f"cat {path}")
        try:
            artifacts.append({"path": path, "data": json.loads(content)})
        except (TypeError, json.JSONDecodeError) as exc:
            LOG.warning(
                "Could not parse fio JSON %s on %s: %s", path, node.hostname, exc
            )
    return artifacts


def assert_fio_json_healthy(
    initiators,
    output_dir: str,
    max_clat_sec: Optional[float] = None,
    report: Optional[GracefulReport] = None,
) -> None:
    """
    Hard-fail on fio JSON errors / total_err and optional clat budget.

    Append-only post-run check; does not modify run_fio/start_fio.
    """

    def _hard(msg):
        if report is not None:
            report.hard_fail(msg)
        else:
            raise OkToStopError(msg)

    def _soft(msg):
        if report is not None:
            report.soft_fail(msg)
        else:
            LOG.warning(msg)

    def _note(msg):
        if report is not None:
            report.note(msg)
        else:
            LOG.info(msg)

    found = False
    for initiator in initiators or []:
        node = initiator.node
        for art in parse_fio_json_artifacts(node, output_dir):
            found = True
            data = art["data"]
            for job in data.get("jobs", []) or []:
                job_name = job.get("jobname") or art["path"]
                err = int(job.get("error", 0) or 0)
                if err:
                    _hard(
                        f"fio job {job_name} on {node.hostname} error={err} "
                        f"(file={art['path']})"
                    )

                for rw in ("read", "write", "trim"):
                    section = job.get(rw) or {}
                    total_err = int(section.get("total_err", 0) or 0)
                    if total_err:
                        _hard(
                            f"fio job {job_name} {rw}.total_err={total_err} "
                            f"on {node.hostname}"
                        )

                if max_clat_sec is not None:
                    write_clat = ((job.get("write") or {}).get("clat_ns")) or {}
                    read_clat = ((job.get("read") or {}).get("clat_ns")) or {}
                    clat = write_clat or read_clat
                    max_ns = clat.get("max")
                    if max_ns is None and isinstance(clat.get("percentile"), dict):
                        max_ns = clat["percentile"].get("99.000000")
                    if max_ns is not None:
                        max_sec = float(max_ns) / 1e9
                        _note(
                            f"fio clat max={max_sec:.3f}s on {node.hostname} "
                            f"job={job_name} (budget={max_clat_sec}s)"
                        )
                        if max_sec > float(max_clat_sec):
                            _hard(
                                f"fio clat max {max_sec:.3f}s exceeded budget "
                                f"{max_clat_sec}s on {node.hostname} job={job_name}"
                            )

    if not found:
        _soft(f"No fio JSON artifacts under {output_dir} on any initiator")


class FioIoWatchdog:
    """
    Background watchdog that hard-fails on fio death or IO stalls during redeploy.

    Signals (sampled every ``interval`` seconds):
      - fio process count on each initiator (must stay >= min_fio_procs)
      - /sys/block/nvme*/stat write-sector counters must advance within stall_grace_sec
      - optional live nvme path count > 0
      - completed start_fio futures must not have raised

    Does not modify existing start_fio / validate_io APIs.
    """

    def __init__(
        self,
        initiators,
        io_futures=None,
        interval: float = DEFAULT_FIO_WATCHDOG_INTERVAL,
        stall_grace_sec: float = DEFAULT_FIO_STALL_GRACE_SEC,
        min_fio_procs: int = 1,
        require_live_paths: bool = True,
        devices_by_host: Optional[Dict[str, List[str]]] = None,
    ):
        self.initiators = list(initiators or [])
        self.io_futures = list(io_futures or [])
        self.interval = float(interval)
        self.stall_grace_sec = float(stall_grace_sec)
        self.min_fio_procs = int(min_fio_procs)
        self.require_live_paths = require_live_paths
        self.devices_by_host = devices_by_host or {}
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self.failures: List[str] = []
        self.samples: List[Dict[str, Any]] = []
        self._last_sectors: Dict[str, Dict[str, int]] = {}
        self._last_progress_ts = time.time()
        self._started_ts = time.time()
        # Warm-up: allow fio/blkdiscard to start before enforcing stalls
        self._warm_until = self._started_ts + max(self.interval * 3, 15.0)

    def start(self):
        if self._thread and self._thread.is_alive():
            return self
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run, name="FioIoWatchdog", daemon=True
        )
        self._thread.start()
        LOG.info(
            "FioIoWatchdog started (interval=%ss stall_grace=%ss min_fio=%s)",
            self.interval,
            self.stall_grace_sec,
            self.min_fio_procs,
        )
        return self

    def stop(self, timeout: float = 30.0) -> List[str]:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=timeout)
        LOG.info(
            "FioIoWatchdog stopped; failures=%s samples=%s",
            len(self.failures),
            len(self.samples),
        )
        return list(self.failures)

    def raise_if_failed(self):
        with self._lock:
            fails = list(self.failures)
        if fails:
            raise OkToStopError(
                "FioIoWatchdog detected IO disruption:\n- " + "\n- ".join(fails)
            )

    def check_once(self) -> Optional[str]:
        """Synchronous single sample; returns failure message or None."""
        return self._sample()

    def _fail(self, msg: str):
        LOG.error("[FioIoWatchdog] %s", msg)
        with self._lock:
            if msg not in self.failures:
                self.failures.append(msg)
        # Stop further sampling after first hard failure
        self._stop.set()

    def _run(self):
        while not self._stop.is_set():
            try:
                self._sample()
            except Exception as exc:
                self._fail(f"watchdog sample raised: {exc}")
                break
            self._stop.wait(self.interval)

    def _sample(self) -> Optional[str]:
        now = time.time()
        # Surface early start_fio failures
        for fut in self.io_futures:
            if fut.done():
                try:
                    fut.result(timeout=0)
                except Exception as exc:
                    msg = f"background start_fio failed early: {exc}"
                    self._fail(msg)
                    return msg

        any_progress = False
        sample = {"ts": now, "hosts": {}}
        for initiator in self.initiators:
            node = initiator.node
            host = node.hostname
            fio_count = _fio_process_count(node)
            devices = self.devices_by_host.get(host)
            if not devices:
                try:
                    devices = list(initiator.list_devices() or [])
                    self.devices_by_host[host] = devices
                except Exception:
                    devices = []
            sectors = _read_nvme_write_sectors(node, devices)
            live_paths = (
                _count_live_nvme_paths(node) if self.require_live_paths else None
            )

            prev = self._last_sectors.get(host) or {}
            host_progress = False
            for dev, val in sectors.items():
                if dev in prev and val > prev[dev]:
                    host_progress = True
                    any_progress = True
                    break
                if dev not in prev:
                    # first sample for device — establish baseline, not progress yet
                    pass
            self._last_sectors[host] = sectors

            sample["hosts"][host] = {
                "fio_count": fio_count,
                "sectors": sectors,
                "live_paths": live_paths,
                "progress": host_progress,
            }

            if now >= self._warm_until and fio_count < self.min_fio_procs:
                msg = (
                    f"fio process count {fio_count} < min {self.min_fio_procs} "
                    f"on {host}"
                )
                self._fail(msg)
                self.samples.append(sample)
                return msg

            if (
                self.require_live_paths
                and now >= self._warm_until
                and live_paths is not None
                and live_paths < 1
            ):
                msg = f"no live nvme paths on {host} during IO watchdog"
                self._fail(msg)
                self.samples.append(sample)
                return msg

        if any_progress:
            self._last_progress_ts = now

        # If we have no nvme devices to observe, don't pretend IO is fine.
        total_devs = sum(len(h.get("sectors") or {}) for h in sample["hosts"].values())
        if now >= self._warm_until and total_devs == 0:
            msg = (
                "IO watchdog found zero nvme block devices with /sys/block stats "
                f"on initiators; sample={sample}"
            )
            self._fail(msg)
            self.samples.append(sample)
            return msg

        stalled_for = now - self._last_progress_ts
        if now >= self._warm_until and stalled_for > self.stall_grace_sec:
            msg = (
                f"IO stall: no nvme write-sector progress for {stalled_for:.1f}s "
                f"(grace={self.stall_grace_sec}s); last_sample={sample}"
            )
            self._fail(msg)
            self.samples.append(sample)
            return msg

        with self._lock:
            self.samples.append(sample)
            # keep memory bounded
            if len(self.samples) > 500:
                self.samples = self.samples[-300:]
        return None


def default_ok_to_stop_fio_kwargs(config: Optional[Dict] = None) -> Dict[str, Any]:
    """FIO kwargs for continuous redeploy IO (time-based randwrite + JSON artifacts)."""
    cfg = config or {}
    output_dir = cfg.get("fio_output_dir", DEFAULT_FIO_OUTPUT_DIR)
    runtime = int(cfg.get("fio_runtime_sec", 10800))  # cover multi-GW long init
    return {
        "runtime": runtime,
        "time_based": True,
        "io_type": cfg.get("fio_io_type", "randwrite"),
        "iodepth": int(cfg.get("fio_iodepth", 16)),
        "bs": cfg.get("fio_bs", "4k"),
        "execute_blkdiscard": bool(cfg.get("fio_blkdiscard", False)),
        "test_name": cfg.get("fio_test_name", "ok-to-stop-io"),
        "output_dir": output_dir,
        "output_format": "json",
    }


def max_down_quota_ok(num_down: int, max_down: int, num_avail: int) -> bool:
    """Mirror MON is_ok_to_stop availability quota (excluding non-AVAILABLE target early-exit)."""
    if num_avail == 0:
        return False
    return max_down == 0 or max_down > num_down


def assert_serialized_redeploy(
    report: GracefulReport,
    nvme_gw: NvmeGw,
    pool: str,
    group: str,
    max_down: int = 1,
    max_non_avail: Optional[int] = None,
) -> Dict[str, Any]:
    """
    Assert current group down-count respects max_down quota.

    With default max_down=1, at most 1 GW may be non-AVAILABLE at poll time
    (the one currently being redeployed).
    """
    show = parse_nvme_gw_show(nvme_gw, pool, group)
    counts = count_availability(show)
    limit = max_non_avail if max_non_avail is not None else max(max_down, 1)
    if max_down == 0:
        # Override disabled — skip hard serialization assert
        report.note(f"max_down=0; skip serialization assert counts={counts}")
        return counts
    if counts["num_down"] > limit:
        report.hard_fail(
            f"Serialization broken: num_down={counts['num_down']} > limit={limit}; "
            f"down={counts['down_ids']}"
        )
    return counts


def monitor_serialized_redeploys(
    orch: Orch,
    nvme_gw: NvmeGw,
    nvme_service,
    pre_snaps: Dict[str, Dict],
    namespaces,
    pool: str,
    group: str,
    timeout: int = DEFAULT_GW_READY_TIMEOUT * 4,
    interval: int = DEFAULT_POLL_INTERVAL,
    max_down: int = 1,
    expect_fast_retry: bool = False,
    fast_retry_sec: int = DEFAULT_FAST_RETRY_SEC,
    io_check: bool = True,
    fio_watchdog: Optional[FioIoWatchdog] = None,
    rbd_du_check: bool = True,
) -> GracefulReport:
    """
    Poll until all gateways have advanced init times vs ``pre_snaps``.

    Enforces one-down serialization (default), optional IO checks, and optional
    fast-retry timing (IBMCEPH-22770 / ceph#74286).

    When ``fio_watchdog`` is provided it is the primary stall detector; ``rbd du``
    via validate_io remains secondary when ``rbd_du_check`` is True.
    """
    report = GracefulReport(orch, nvme_service, pool=pool, group=group)
    gateways = list(nvme_service.gateways)
    pending = {
        (getattr(gw, "hostname", None) or gw.node.hostname): gw for gw in gateways
    }
    completed_order: List[str] = []
    last_available_ts: Optional[float] = None
    inter_gaps: List[float] = []
    deadline = time.time() + timeout
    saw_delay_log = False

    while pending and time.time() < deadline:
        counts = assert_serialized_redeploy(
            report, nvme_gw, pool, group, max_down=max_down
        )
        if fio_watchdog is not None:
            fail = fio_watchdog.check_once()
            if fail:
                report.hard_fail(f"FioIoWatchdog: {fail}")
                report.raise_if_hard()
            else:
                try:
                    fio_watchdog.raise_if_failed()
                except OkToStopError as exc:
                    report.hard_fail(str(exc))
                    report.raise_if_hard()
        if io_check and rbd_du_check and namespaces:
            try:
                assert_no_io_disruption(orch, namespaces)
            except Exception as exc:
                # Secondary signal — still hard-fail, but note watchdog is primary
                report.hard_fail(f"rbd-du IO disruption during redeploy monitor: {exc}")
                report.raise_if_hard()

        # Detect completions
        snaps = snapshot_gw_init_times(gateways, orch=orch)
        newly_done = []
        for host, gw in list(pending.items()):
            pre = pre_snaps.get(host) or {}
            cur = snaps.get(host) or {}
            pre_epoch = pre.get("initialization_over_epoch")
            cur_epoch = cur.get("initialization_over_epoch")
            advanced = False
            if pre_epoch is not None and cur_epoch is not None:
                advanced = cur_epoch > pre_epoch and cur.get(
                    "gateway_initialization_over"
                )
            elif pre.get("initialization_over_time") and cur.get(
                "initialization_over_time"
            ):
                advanced = str(cur["initialization_over_time"]) > str(
                    pre["initialization_over_time"]
                ) and cur.get("gateway_initialization_over")
            else:
                pre_orch = pre.get("orch_started") or pre.get("orch_last_refresh")
                cur_orch = cur.get("orch_started") or cur.get("orch_last_refresh")
                if (
                    pre_orch
                    and cur_orch
                    and str(cur_orch) != str(pre_orch)
                    and cur.get("gateway_initialization_over")
                ):
                    advanced = True

            # Also require AVAILABLE in show
            if advanced:
                try:
                    show = parse_nvme_gw_show(nvme_gw, pool, group)
                    st = None
                    gw_id = cur.get("gw_id") or getattr(gw, "gw_id", None)
                    if gw_id and gw_id in show["gateways"]:
                        st = show["gateways"][gw_id]
                    else:
                        for gid, gst in show["gateways"].items():
                            if host in gid:
                                st = gst
                                break
                    if not st or st.get("Availability") != "AVAILABLE":
                        advanced = False
                except Exception:
                    advanced = False

            if advanced:
                newly_done.append(host)

        now = time.time()
        for host in newly_done:
            if last_available_ts is not None:
                gap = now - last_available_ts
                inter_gaps.append(gap)
                report.note(
                    f"Inter-redeploy gap after previous AVAILABLE before {host}: {gap:.1f}s"
                )
                if expect_fast_retry and gap > fast_retry_sec:
                    report.hard_fail(
                        f"IBMCEPH-22770: inter-redeploy gap {gap:.1f}s > {fast_retry_sec}s "
                        f"(expect_fast_retry=true / ceph#74286)"
                    )
                elif not expect_fast_retry and gap > fast_retry_sec:
                    report.soft_fail(
                        f"IBMCEPH-22770: inter-redeploy gap {gap:.1f}s > {fast_retry_sec}s "
                        f"(expect_fast_retry=false; recording only — see ceph#74286)"
                    )
            last_available_ts = now
            completed_order.append(host)
            pending.pop(host, None)
            LOG.info(
                "Redeploy completion detected for %s (%s/%s)",
                host,
                len(completed_order),
                len(gateways),
            )

        if not saw_delay_log and counts.get("num_down", 0) >= 1 and pending:
            # Soft-check mgr logs for Delaying redeploy
            try:
                installer = getattr(orch, "installer", None)
                node = getattr(installer, "node", installer)
                if node:
                    out, _ = node.exec_command(
                        sudo=True,
                        check_ec=False,
                        cmd=(
                            "grep -h 'Delaying redeploy' "
                            "/var/log/ceph/*/ceph-mgr.*.log 2>/dev/null | tail -n 5"
                        ),
                    )
                    if out and DELAYING_REDEPLOY_RE.search(out):
                        saw_delay_log = True
                        report.note("Observed 'Delaying redeploy' in mgr logs")
            except Exception:
                pass

        time.sleep(interval)

    if pending:
        report.hard_fail(
            f"Timed out waiting for redeploy completion of: {sorted(pending)}"
        )

    if not saw_delay_log and len(gateways) > 1:
        report.soft_fail(
            "Did not observe 'Delaying redeploy' mgr log lines during multi-GW redeploy"
        )

    report.note(f"Redeploy completion order: {completed_order}")
    report.note(f"Inter-redeploy gaps (s): {inter_gaps}")
    return report


def start_background_io(initiators, io_kwargs=None):
    """Start fio on initiators in a thread pool; return (executor, futures, initiators)."""
    io_kwargs = dict(io_kwargs or {})
    output_dir = io_kwargs.get("output_dir")
    executor = ThreadPoolExecutor(max_workers=max(1, len(initiators)))
    futures = []
    for initiator in initiators:
        if output_dir:
            try:
                initiator.node.exec_command(
                    sudo=True, check_ec=False, cmd=f"mkdir -p {output_dir}"
                )
            except Exception as exc:
                LOG.warning(
                    "mkdir fio output_dir on %s failed: %s",
                    initiator.node.hostname,
                    exc,
                )
        futures.append(executor.submit(initiator.start_fio, **io_kwargs))
    # Give fio a moment to start
    deadline = time.time() + 90
    while time.time() < deadline:
        ready = True
        for initiator in initiators:
            if _fio_process_count(initiator.node) < 1:
                ready = False
                break
        if ready:
            break
        # Surface immediate start failures
        for fut in futures:
            if fut.done():
                fut.result(timeout=0)
        time.sleep(3)
    else:
        LOG.warning("FIO processes not visibly started within 90s; continuing")
    return executor, futures, initiators


def stop_background_io(executor, initiators, futures=None):
    """Stop fio on all initiators and shutdown executor."""
    fio_outputs = []
    for initiator in initiators or []:
        try:
            initiator.stop_fio()
        except Exception as exc:
            LOG.warning("stop_fio failed: %s", exc)
    if futures:
        for fut in futures:
            try:
                fio_outputs.append(fut.result(timeout=120))
            except Exception as exc:
                LOG.warning("fio future result: %s", exc)
    if executor:
        executor.shutdown(wait=False, cancel_futures=True)
    return fio_outputs


def start_fio_watchdog(
    initiators,
    io_futures=None,
    config: Optional[Dict] = None,
) -> FioIoWatchdog:
    """Create and start a FioIoWatchdog from suite config knobs."""
    cfg = config or {}
    devices_by_host = {}
    for initiator in initiators or []:
        try:
            devices_by_host[initiator.node.hostname] = list(
                initiator.list_devices() or []
            )
        except Exception:
            devices_by_host[initiator.node.hostname] = []
    watchdog = FioIoWatchdog(
        initiators=initiators,
        io_futures=io_futures,
        interval=float(cfg.get("fio_watchdog_interval", DEFAULT_FIO_WATCHDOG_INTERVAL)),
        stall_grace_sec=float(
            cfg.get("fio_stall_grace_sec", DEFAULT_FIO_STALL_GRACE_SEC)
        ),
        min_fio_procs=int(cfg.get("fio_min_procs", 1)),
        require_live_paths=bool(cfg.get("fio_require_live_paths", True)),
        devices_by_host=devices_by_host,
    )
    return watchdog.start()


def enable_all_gateways(nvme_gw: NvmeGw, pool: str, group: str) -> None:
    """Best-effort enable every GW in the group."""
    show = parse_nvme_gw_show(nvme_gw, pool, group)
    for gw_id, st in show["gateways"].items():
        if (st.get("admin_state") or "").upper() != "ENABLED":
            LOG.info("Enabling gateway %s", gw_id)
            try:
                nvme_gw.enable(gw_id, pool, group, check_ec=False)
            except Exception as exc:
                LOG.warning("enable %s failed: %s", gw_id, exc)


def resolve_gw_ids(nvme_service) -> List[str]:
    """Return list of mon gw-ids for service gateways."""
    ids = []
    for gw in nvme_service.gateways:
        gid = getattr(gw, "gw_id", None)
        if not gid:
            daemon = getattr(gw, "daemon_name", None)
            gid = daemon if str(daemon).startswith("client.") else f"client.{daemon}"
        ids.append(gid)
    return ids


def pick_gw_by_index(nvme_service, index: int = 0):
    return nvme_service.gateways[index]


def orch_ps_nvmeof(orch: Orch) -> List[Dict]:
    out, _ = orch.shell(
        args=["ceph", "orch", "ps", "--daemon_type", "nvmeof", "--format", "json"]
    )
    return json.loads(out or "[]")


def daemon_running(orch: Orch, daemon_name: str) -> bool:
    name = (
        daemon_name[len("client.") :]
        if daemon_name.startswith("client.")
        else daemon_name
    )
    for d in orch_ps_nvmeof(orch):
        dname = d.get("daemon_name") or ""
        if dname == name or dname.endswith(name) or name.endswith(dname):
            return int(d.get("status", 0)) == 1
    return False
