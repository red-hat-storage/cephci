#!/usr/bin/env python3
"""Detached multi-day soak collector (HRN-A2 / IBMCEPHQE-27469).

Runs ON THE INSTALLER under nohup - deliberately outside run.py so it
survives Jenkins job boundaries (audit T2: run_burst_case stops its
monitors in a finally, so the in-process BackgroundMonitor resets the
RSS trend every case; the 20993-class 4-5 day climb is invisible to
that shape by construction). The client IO workers already survive the
same way (nohup + mode file); this is the missing cluster-side half.

Stdlib only, single file, pushed to the installer by
scale_burst_ops.push_soak_collector. Control and output all live in one
directory (default /root/agent_scale_soak):

    soak_config.json   written by the suite before start
    control            "stop" makes the collector exit cleanly; any other
                       content (or absence) keeps it running
    status.json        heartbeat, rewritten atomically every sample cycle
                       (the suite's liveness check across job boundaries)
    samples.jsonl      append-only RSS/CPU samples - one JSON per line,
                       fsynced every ``fsync_every`` lines, resumable:
                       a restart appends, the gate reads the whole file
    agent_stats.jsonl  optional `ceph cephadm agent-stats` snapshots
                       (trend evidence for reports/latency/persistence)

Sample format (samples.jsonl):

    {"t": <epoch float>, "ts": "<utc iso>", "active_mgr": "mgr.a",
     "hostname": "node1", "pid": 1234, "rss_kb": 1234567, "pmem": "2.1",
     "cpu_pct": "12.3"}
    {"t": ..., "rss_kb": null, "error": "ssh timed out"}   # failed sample

Sampling modes:

    remote-ps   default: resolve the active mgr via the ceph CLI
                (``<ceph> mgr dump -f json`` + ``<ceph> orch ps
                --daemon-type mgr -f json``, matching the suite's
                BackgroundMonitor), then ``ssh`` to the mgr host and run
                ``ps`` on the pgrep'd daemon - the established
                methodology (mantle sample_mgr_proc.sh).
    local-ps    pgrep + ps on the collector's own host: validation mode
                for the controlled-climb acceptance test (A2.4), and
                usable when the collector runs on the mgr host itself.

The sampling loop NEVER exits on errors (a daemon that must live for
days treats a transient cephadm-shell hiccup as a null sample, not a
death); only the stop file (or SIGKILL) ends it.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone

CMD_TIMEOUT = 120  # ssh / cephadm shell calls can be slow; bounded though


def utc_now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def pgrep_safe_pattern(pattern: str) -> str:
    """Bracket-escape a pgrep -f pattern so it cannot match the wrapping
    shell's own cmdline (the classic ps|grep trick).

    On Linux (procps), ``sh -c 'pid=$(pgrep -n -f <pat> || true); ...'``
    runs the substitution in a subshell whose argv STILL CONTAINS the
    command string - pgrep -n (newest) returns that subshell, which is
    dead by the time ps runs, so every sample errors (CI-caught: the
    controlled-climb test failed with rss_kb=None on Linux while passing
    on macOS, where bash's subshell execs pgrep directly). ``[s]oak-...``
    matches the literal in the target's cmdline but never the bracketed
    spelling in the wrapper's argv.
    """
    if not pattern:
        return pattern
    return "[{0}]{1}".format(pattern[0], pattern[1:])


def _run(cmd, timeout=CMD_TIMEOUT):
    """Shell command -> (stdout, None) or (None, error text)."""
    try:
        proc = subprocess.run(
            cmd,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return None, "command timed out after {0}s: {1}".format(timeout, cmd[:200])
    except OSError as exc:
        return None, "command failed: {0}".format(exc)
    if proc.returncode != 0:
        err = (proc.stderr or "").strip().splitlines()
        return None, "rc={0}: {1}".format(
            proc.returncode, err[-1] if err else cmd[:200]
        )
    return proc.stdout, None


def atomic_json(path, data):
    tmp = "{0}.tmp".format(path)
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh)
        fh.write("\n")
    os.replace(tmp, path)


def append_line(fh, data, fsync):
    fh.write(json.dumps(data) + "\n")
    fh.flush()
    if fsync:
        fh.flush()
        os.fsync(fh.fileno())


def resolve_active_mgr(ceph):
    """(active_name, hostname) via the ceph CLI; ("", "") on failure."""
    out, err = _run("{0} mgr dump -f json".format(ceph))
    if err is not None:
        return "", ""
    try:
        active = json.loads(out).get("active_name", "")
    except ValueError:
        return "", ""
    out, err = _run("{0} orch ps --daemon-type mgr -f json".format(ceph))
    if err is not None:
        return active, ""
    try:
        mgrs = json.loads(out)
    except ValueError:
        return active, ""
    hostname = ""
    for m in mgrs:
        if m.get("daemon_id") == active or m.get("is_active"):
            hostname = m.get("hostname", "")
            break
    if not hostname and active:
        for m in mgrs:
            if (
                active.startswith(m.get("hostname", ""))
                or m.get("hostname", "") in active
            ):
                hostname = m.get("hostname", "")
                break
    return active, hostname


def sample_ps(ssh_cmd, hostname, pgrep):
    """remote-ps: ps on the mgr host; (sample_fields, error)."""
    if not hostname:
        return {}, "no hostname for the active mgr"
    remote = (
        "pid=$(pgrep -n -x {0} || true); "
        'if [ -n "$pid" ]; then '
        # separate -o flags with the portable %mem/%cpu spellings: procps
        # (RHEL) accepts them as pmem/pcpu aliases, BSD ps (macOS) only
        # accepts the % forms - the validation path runs on both
        "ps -p $pid -o pid= -o rss= -o %mem= -o %cpu=; else echo none; fi"
    ).format(pgrep)
    out, err = _run("{0} '{1}'".format(ssh_cmd.format(host=hostname), remote))
    if err is not None:
        return {}, err
    line = (out or "").strip().splitlines()
    if not line or line[0].strip() == "none":
        return {}, "no {0} process on {1}".format(pgrep, hostname)
    parts = line[0].split()
    fields = {"pid": None, "rss_kb": None, "pmem": None, "cpu_pct": None}
    if parts:
        try:
            fields["pid"] = int(parts[0])
        except ValueError:
            return {}, "unparsable ps output: {0!r}".format(line[0])
    if len(parts) > 1:
        fields["rss_kb"] = int(parts[1])
    if len(parts) > 2:
        fields["pmem"] = parts[2]
    if len(parts) > 3:
        fields["cpu_pct"] = parts[3]
    if fields["rss_kb"] is None:
        return {}, "ps returned no rss: {0!r}".format(line[0])
    return fields, None


def sample_ps_local(pgrep_pattern):
    """local-ps: (sample_fields, error) against a local process.

    The -f pattern is bracket-escaped (pgrep_safe_pattern) so the
    wrapping shell cannot self-match on Linux (procps) - see this
    function's CI-caught lesson in pgrep_safe_pattern's docstring.
    """
    out, err = _run(
        "pid=$(pgrep -n -f {0} || true); "
        'if [ -n "$pid" ]; then '
        "ps -p $pid -o pid= -o rss= -o %mem= -o %cpu=; else echo none; fi".format(
            pgrep_safe_pattern(pgrep_pattern)
        )
    )
    if err is not None:
        return {}, err
    line = (out or "").strip().splitlines()
    if not line or line[0].strip() == "none":
        return {}, "no local process matches {0}".format(pgrep_pattern)
    parts = line[0].split()
    if len(parts) < 3:
        return {}, "unparsable ps output: {0!r}".format(line[0])
    try:
        return {
            "pid": int(parts[0]),
            "rss_kb": int(parts[1]),
            "pmem": parts[2],
            "cpu_pct": parts[3] if len(parts) > 3 else None,
        }, None
    except ValueError:
        return {}, "unparsable ps output: {0!r}".format(line[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", required=True, help="collector config JSON")
    args = parser.parse_args()

    with open(args.config, "r", encoding="utf-8") as fh:
        cfg = json.load(fh)

    out_dir = cfg["out_dir"]
    os.makedirs(out_dir, exist_ok=True)
    mode = cfg.get("mode", "remote-ps")
    pgrep = cfg.get("pgrep", "ceph-mgr")
    ssh_cmd = cfg.get("ssh_cmd", "")
    ceph = cfg.get("ceph", "cephadm shell -- ceph")
    sample_interval = float(cfg.get("sample_interval", 30))
    agent_stats_interval = float(cfg.get("agent_stats_interval", 60))
    fsync_every = max(1, int(cfg.get("fsync_every", 10)))

    control_file = os.path.join(out_dir, "control")
    status_file = os.path.join(out_dir, "status.json")
    samples_path = os.path.join(out_dir, "samples.jsonl")
    agent_stats_path = os.path.join(out_dir, "agent_stats.jsonl")

    started_at = time.time()
    sample_count = 0
    error_count = 0
    last_error = ""
    since_fsync = 0

    samples_fh = open(samples_path, "a", encoding="utf-8")
    agent_stats_fh = (
        open(agent_stats_path, "a", encoding="utf-8")
        if cfg.get("agent_stats")
        else None
    )
    next_agent_stats = 0.0

    def write_status(extra=None):
        status = {
            "t": time.time(),
            "ts": utc_now(),
            "mode": mode,
            "samples": sample_count,
            "errors": error_count,
            "last_error": last_error,
            "started_at": started_at,
            "stopped": False,
        }
        if extra:
            status.update(extra)
        atomic_json(status_file, status)

    try:
        while True:
            # stop file is the ONLY clean exit (missing/other content = run)
            try:
                with open(control_file, "r", encoding="utf-8") as fh:
                    if fh.read().strip() == "stop":
                        break
            except OSError:
                pass

            t = time.time()
            sample = {"t": t, "ts": utc_now()}
            if mode == "local-ps":
                fields, err = sample_ps_local(pgrep)
                sample.update(fields)
                sample.setdefault("active_mgr", "")
                sample.setdefault("hostname", os.uname().nodename)
            else:
                active, hostname = resolve_active_mgr(ceph)
                sample["active_mgr"] = active
                sample["hostname"] = hostname
                fields, err = sample_ps(ssh_cmd, hostname, pgrep)
                sample.update(fields)
            if err is not None:
                sample["rss_kb"] = None
                sample["error"] = err
                error_count += 1
                last_error = err
            else:
                sample.pop("error", None)
            append_line(samples_fh, sample, False)
            sample_count += 1
            since_fsync += 1
            if since_fsync >= fsync_every:
                samples_fh.flush()
                os.fsync(samples_fh.fileno())
                since_fsync = 0
            write_status(
                {k: sample.get(k) for k in ("active_mgr", "hostname", "pid", "rss_kb")}
            )

            if agent_stats_fh is not None and t >= next_agent_stats:
                entry = {"t": t, "ts": utc_now()}
                out, err = _run(
                    "{0} cephadm agent-stats -f json".format(ceph), timeout=300
                )
                if err is None:
                    try:
                        entry["agent_stats"] = json.loads(out)
                    except ValueError:
                        entry["agent_stats"] = None
                        entry["error"] = "unparsable agent-stats output"
                else:
                    entry["agent_stats"] = None
                    entry["error"] = err
                append_line(agent_stats_fh, entry, False)
                next_agent_stats = t + agent_stats_interval

            # sleep the remainder of the interval (drift-free cadence)
            delay = sample_interval - (time.time() - t)
            if delay > 0:
                time.sleep(delay)
    finally:
        samples_fh.flush()
        os.fsync(samples_fh.fileno())
        samples_fh.close()
        if agent_stats_fh is not None:
            agent_stats_fh.close()
        write_status({"stopped": True})


if __name__ == "__main__":
    sys.exit(main())
