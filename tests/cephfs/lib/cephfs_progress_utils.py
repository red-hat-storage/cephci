"""
Reusable helpers for Ceph mgr progress_events (ceph -s / ceph status).

No daemon debug enable/disable here — that belongs in suite YAML via
cephfs_logs_util.py / cephfs_crash_util.py.

Mgr module enable/disable: use CephFSCommonUtils.enable_mgr_module /
disable_mgr_module (not duplicated here).
"""

import json
import re
import time

from utility.log import Log

log = Log(__name__)


def clear_progress_events(client):
    """Clear all mgr progress events via cli_api."""
    client.exec_command(
        sudo=True, cmd="ceph mgr cli clear_all_progress_events", check_ec=False
    )
    time.sleep(1)


def sample_progress_events(client):
    """
    Parse progress_events from `ceph status -f json`.

    Returns dict: {"progress": [event,...], "completed": [event,...], "raw": {...}}
    Each event is the mgr progress event dict (message, progress, ...).
    Progress values are treated as percent (0–100) when comparing completion.
    """
    out, _ = client.exec_command(sudo=True, cmd="ceph status -f json")
    status = json.loads(out)
    events = status.get("progress_events") or {}
    result = {"progress": [], "completed": [], "raw": events}
    for evid, event in events.items():
        if not isinstance(event, dict):
            continue
        item = dict(event)
        item["id"] = evid
        prog = float(item.get("progress", 0) or 0)
        # mgr may report 0..1 or 0..100 depending on path; normalize to percent
        if 0.0 <= prog <= 1.0:
            pct = prog * 100.0
        else:
            pct = prog
        item["_percent"] = pct
        if pct >= 100.0:
            result["completed"].append(item)
        else:
            result["progress"].append(item)
    return result


def find_events(client, name_substr, event_type="all"):
    """Return events whose message or id contains name_substr."""
    sampled = sample_progress_events(client)
    if event_type == "progress":
        pool = sampled["progress"]
    elif event_type == "completed":
        pool = sampled["completed"]
    else:
        pool = sampled["progress"] + sampled["completed"]
    matches = []
    for event in pool:
        blob = f"{event.get('id', '')} {event.get('message', '')}"
        if name_substr in blob:
            matches.append(event)
    return matches


def wait_for_event(client, name_substr, timeout=120, interval=2, event_type="all"):
    """Poll until at least one matching event appears; return first match or None."""
    end = time.time() + timeout
    while time.time() < end:
        matches = find_events(client, name_substr, event_type=event_type)
        if matches:
            return matches[0]
        time.sleep(interval)
    return None


def poll_progress(client, name_substr, duration, interval=1):
    """
    Collect percent samples for matching in-progress events over duration seconds.
    Returns list of {"ts", "percent", "message", "id"}.
    """
    samples = []
    end = time.time() + duration
    while time.time() < end:
        for event in find_events(client, name_substr, event_type="progress"):
            samples.append(
                {
                    "ts": time.time(),
                    "percent": event.get("_percent", 0.0),
                    "message": event.get("message", ""),
                    "id": event.get("id", ""),
                }
            )
        time.sleep(interval)
    return samples


def assert_monotonic(samples, max_back_pct=5.0):
    """
    Ensure percent does not regress by more than max_back_pct.
    Small ETA/percent jitter is allowed.
    Returns (ok: bool, detail: str).
    """
    if not samples:
        return False, "no progress samples"
    last = samples[0]["percent"]
    worst = 0.0
    for sample in samples[1:]:
        cur = sample["percent"]
        back = last - cur
        if back > worst:
            worst = back
        if back > max_back_pct:
            return False, f"percent regress {last} -> {cur} (>{max_back_pct})"
        if cur >= last:
            last = cur
    return True, f"monotonic ok (max_back={worst})"


def event_has_eta_or_rate(event):
    """True if message mentions ETA or rate-like telemetry."""
    msg = (event or {}).get("message", "") or ""
    return bool(re.search(r"(eta|remaining|objs?/s|objects?/s|per second)", msg, re.I))


def wait_pid_exit(client, pid, timeout=3600, interval=5):
    """Wait until PID is gone on client. Returns True if exited, False on timeout."""
    end = time.time() + timeout
    while time.time() < end:
        out, _ = client.exec_command(
            sudo=True,
            cmd=f"kill -0 {pid} 2>/dev/null; echo $?",
            check_ec=False,
        )
        if out.strip().splitlines()[-1].strip() != "0":
            return True
        time.sleep(interval)
    return False


def read_scan_log(client, log_path, tail=80):
    """Return last lines of a background scan log."""
    out, _ = client.exec_command(
        sudo=True, cmd=f"tail -n {tail} {log_path} 2>/dev/null || true", check_ec=False
    )
    return out or ""
