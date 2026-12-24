"""Shared helpers and constants for cephadm agent tests."""

import json
import re
import time

from utility.log import Log

log = Log(__name__)

AGENT_SERVICE = "agent"
AGENT_HEALTH_WARNING = "CEPHADM_AGENT_DOWN"

# cephadm agent pacing (PR #64435).
#
# agent_refresh_rate defaults to -1 (auto) and explicit values below 20 s are
# raised to 20 s.  In auto mode the effective period also grows with the host
# count, so these are floors, not the values a large cluster will use.  The
# dynamic helpers below read the effective values from the mgr.
DEFAULT_AGENT_REFRESH = 20
DEFAULT_AGENT_JITTER = 10
DEFAULT_AGENT_STARTUP_DELAY = 10
DEFAULT_AGENT_DOWN_MULTIPLIER = 3.0
DEFAULT_AGENT_REPORT_MAX = DEFAULT_AGENT_REFRESH + DEFAULT_AGENT_JITTER
DEFAULT_AGENT_DOWN_TIMEOUT = int(
    DEFAULT_AGENT_DOWN_MULTIPLIER * DEFAULT_AGENT_REPORT_MAX
)

AGENT_PACING_OPTIONS = (
    "agent_refresh_rate",
    "agent_avg_concurrency",
    "agent_jitter_seconds",
    "agent_initial_startup_delay_max",
    "agent_report_timeout",
    "agent_down_multiplier",
    "agent_starting_port",
)

KNOWN_IGNORABLE_WARNINGS = {
    "CEPHADM_APPLY_SPEC_FAIL",
    "TOO_FEW_OSDS",
    "CEPHADM_REFRESH_FAILED",
}


# cephadm shell has a known transient failure mode where the mon config file
# disappears mid-flight, e.g.
#
#     Inferring fsid <fsid>
#     Inferring config /var/lib/ceph/<fsid>/mon.<host>/config
#     Error: statfs /var/lib/ceph/<fsid>/mon.<host>/config: no such file or directory
#     (exit 125)
#
# Observed ~28x more often on the 20.2.2-234..254 builds than elsewhere, but it
# also shows up as a one-off on healthy builds. It is not caused by the test, so
# a single transient must not abort an entire suite. Retry those specific
# signatures briefly, then give up and let the caller fail for real.
# Only signatures unique to this transient belong here. Do NOT add generic
# fragments such as "cephadm shell -- " — that is the prefix of every command
# and would retry genuine failures (permission denied, EINVAL, command not
# found) three times with a 20s penalty before failing anyway.
# The discriminator is the missing mon config file. "statfs",
# "Inferring fsid" and "Inferring config" always accompany it in this failure,
# so they add nothing to the match.
TRANSIENT_SHELL_PATTERN = "no such file or directory"
TRANSIENT_SHELL_ATTEMPTS = 3
TRANSIENT_SHELL_DELAY = 10


def _is_transient_shell_error(exc):
    """Return True when a cephadm shell failure looks like the known transient.

    Requires the exit-125 marker *and* one of the mon-config signatures, so a
    plain non-zero exit with an unrelated error is never retried.
    """
    msg = str(exc)
    if "code 125" not in msg:
        return False
    return TRANSIENT_SHELL_PATTERN in msg


def shell(installer, cmd):
    """Run a cephadm shell command and return (stdout, stderr).

    Retries the known cephadm-shell transient (exit 125 / missing mon config)
    a few times before surfacing the original error, so an intermittent
    infrastructure hiccup does not fail the whole test.
    """
    last_exc = None
    for attempt in range(1, TRANSIENT_SHELL_ATTEMPTS + 1):
        try:
            return installer.exec_command(sudo=True, cmd=f"cephadm shell -- {cmd}")
        except Exception as exc:  # noqa: BLE001 - classify by message below
            if not _is_transient_shell_error(exc):
                raise
            last_exc = exc
            if attempt == TRANSIENT_SHELL_ATTEMPTS:
                break
            log.warning(
                "cephadm shell transient failure (attempt %d/%d), retrying in %ds: %s",
                attempt,
                TRANSIENT_SHELL_ATTEMPTS,
                TRANSIENT_SHELL_DELAY,
                str(exc).splitlines()[-1][:200] if str(exc) else exc,
            )
            time.sleep(TRANSIENT_SHELL_DELAY)
    raise last_exc


def get_agent_option(installer, option):
    """Return a raw mgr/cephadm option value (or None when unavailable)."""
    try:
        out, _ = shell(installer, f"ceph config get mgr mgr/cephadm/{option}")
        lines = [line.strip() for line in (out or "").splitlines() if line.strip()]
        return lines[-1] if lines else None
    except Exception:
        return None


def _agent_host_count(installer):
    try:
        out, _ = shell(installer, "ceph orch host ls -f json")
        return len(json.loads(out))
    except Exception:
        return 0


def _auto_pacing_for_hosts(host_count):
    """Mirror the PR #64435 auto-pacing formulas for fallback use."""
    n = max(1, int(host_count or 0))
    concurrency = max(2, min(20, int(n**0.5 / 2)))
    refresh = max(DEFAULT_AGENT_REFRESH, (n * 2) // concurrency)
    jitter = max(2, refresh // 2)
    startup_delay = max(DEFAULT_AGENT_STARTUP_DELAY, n // concurrency)
    return {
        "refresh": refresh,
        "jitter": jitter,
        "startup_delay": startup_delay,
        "concurrency": concurrency,
    }


def get_agent_config(installer):
    """
    Return the effective agent pacing values as strings.

    Preferred source is `ceph orch agent show-config` (PR #64435), which
    reports the computed values the agents are actually using.  Fall back to
    `ceph cephadm agent-stats -f json`, then to the raw mgr options for older
    builds.
    """
    try:
        out, _ = shell(installer, "ceph orch agent show-config")
        cfg = json.loads(out)
        if isinstance(cfg, dict) and cfg.get("agent_refresh_rate") is not None:
            return {str(k): str(v) for k, v in cfg.items()}
    except Exception:
        pass

    try:
        out, _ = shell(installer, "ceph cephadm agent-stats -f json")
        stats = json.loads(out)
        pacing = stats.get("pacing") or {}
        if pacing.get("refresh_period_s") is not None:
            cfg = {
                "agent_refresh_rate": pacing.get("refresh_period_s"),
                "agent_avg_concurrency": pacing.get("avg_concurrency"),
                "agent_jitter_seconds": pacing.get("jitter_seconds"),
                "agent_initial_startup_delay_max": pacing.get(
                    "initial_startup_delay_max_s"
                ),
            }
            return {str(k): str(v) for k, v in cfg.items() if v is not None}
    except Exception:
        pass

    cfg = {}
    for option in AGENT_PACING_OPTIONS:
        value = get_agent_option(installer, option)
        if value is not None:
            cfg[option] = value
    return cfg


def _cfg_supports_adaptive_pacing(cfg):
    """True when the mgr exposes the PR #64435 pacing options."""
    return all(
        key in cfg
        for key in (
            "agent_jitter_seconds",
            "agent_initial_startup_delay_max",
            "agent_avg_concurrency",
        )
    )


def agent_supports_adaptive_pacing(installer):
    """Return True for PR #64435 pacing, False for legacy (e.g. 9.2)."""
    return _cfg_supports_adaptive_pacing(get_agent_config(installer))


def get_agent_effective_pacing(installer):
    """
    Return effective agent pacing as ints/floats.

    The returned dict always contains refresh, jitter, startup_delay,
    concurrency, down_multiplier, report_timeout, host_count and adaptive.
    Values reported by show-config/agent-stats are already effective; when
    only raw options are available, derive the auto values from the host
    count.  Legacy builds without the PR #64435 options use a fixed refresh
    and have no jitter/startup/concurrency model.
    """
    cfg = get_agent_config(installer)
    host_count = _agent_host_count(installer)
    auto = _auto_pacing_for_hosts(host_count)
    adaptive = _cfg_supports_adaptive_pacing(cfg)

    def _as_int(value, default=-1):
        try:
            return int(float(value))
        except (TypeError, ValueError):
            return default

    def _as_float(value, default):
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    down_multiplier = _as_float(
        cfg.get("agent_down_multiplier"), DEFAULT_AGENT_DOWN_MULTIPLIER
    )

    if not adaptive:
        # Legacy code (e.g. IBM Ceph 9.2): fixed refresh, no jitter or
        # startup spread, and values below 20 s are accepted as-is.
        refresh = _as_int(cfg.get("agent_refresh_rate"), DEFAULT_AGENT_REFRESH)
        if refresh < 0:
            refresh = DEFAULT_AGENT_REFRESH
        return {
            "refresh": refresh,
            "jitter": 0,
            "startup_delay": 0,
            "concurrency": 1,
            "down_multiplier": down_multiplier,
            "report_timeout": refresh,
            "host_count": host_count,
            "adaptive": False,
        }

    refresh = _as_int(cfg.get("agent_refresh_rate"), -1)
    if refresh < 0:
        refresh = auto["refresh"]
    else:
        # PR #64435: explicit values below 20 s are raised to 20 s.
        refresh = max(DEFAULT_AGENT_REFRESH, refresh)

    jitter = _as_int(cfg.get("agent_jitter_seconds"), -1)
    if jitter < 0:
        jitter = auto["jitter"] if refresh == auto["refresh"] else max(2, refresh // 2)

    startup_delay = _as_int(cfg.get("agent_initial_startup_delay_max"), -1)
    if startup_delay < 0:
        startup_delay = auto["startup_delay"]

    concurrency = _as_int(cfg.get("agent_avg_concurrency"), -1)
    if concurrency < 0:
        concurrency = auto["concurrency"]

    report_timeout = _as_int(cfg.get("agent_report_timeout"), refresh)

    return {
        "refresh": refresh,
        "jitter": jitter,
        "startup_delay": startup_delay,
        "concurrency": concurrency,
        "down_multiplier": down_multiplier,
        "report_timeout": report_timeout,
        "host_count": host_count,
        "adaptive": True,
    }


def get_agent_down_timeout(installer):
    """Return the effective CEPHADM_AGENT_DOWN threshold in seconds."""
    pacing = get_agent_effective_pacing(installer)
    multiplier = float(pacing["down_multiplier"])
    if pacing["adaptive"]:
        # PR #64435: max(multiplier, 1.5) * (R + J).
        return int(max(multiplier, 1.5) * (pacing["refresh"] + pacing["jitter"]))
    # Legacy: multiplier * refresh, no jitter.
    return int(multiplier * pacing["refresh"])


def wait_for_agent_config_value(installer, key, expected, timeout=180, interval=10):
    """Poll show-config/agent-stats until key matches expected."""
    end = time.time() + timeout
    last = None
    while time.time() < end:
        cfg = get_agent_config(installer)
        last = cfg.get(key)
        try:
            if last is not None and float(last) == float(expected):
                return True
        except (TypeError, ValueError):
            if str(last) == str(expected):
                return True
        time.sleep(interval)
    log.warning(f"Agent config {key}={last!r}, expected {expected!r}")
    return False


def get_agent_json(ceph_cluster, installer, hostname):
    """Read and parse the agent.json for a host."""
    node = get_node_for_host(ceph_cluster, hostname)
    assert node is not None, f"No node found for host {hostname}"
    fsid = get_fsid(installer)
    path = f"/var/lib/ceph/{fsid}/agent.{hostname}/agent.json"
    out, _ = node.exec_command(sudo=True, cmd=f"cat {path}")
    return json.loads(out)


def wait_for_agent_json_value(
    ceph_cluster, installer, hostname, key, expected, timeout=180, interval=10
):
    """Poll the agent.json on a host until key matches expected."""
    end = time.time() + timeout
    last = None
    while time.time() < end:
        try:
            cfg = get_agent_json(ceph_cluster, installer, hostname)
        except Exception:
            time.sleep(interval)
            continue
        last = cfg.get(key)
        try:
            if last is not None and float(last) == float(expected):
                return True
        except (TypeError, ValueError):
            if str(last) == str(expected):
                return True
        time.sleep(interval)
    log.warning(f"agent.json {hostname} {key}={last!r}, expected {expected!r}")
    return False


def get_agent_daemons(installer):
    """Return parsed list of agent daemons from `ceph orch ps`."""
    out, _ = shell(installer, "ceph orch ps --daemon-type agent -f json")
    return json.loads(out)


def wait_for_health_warning(
    installer, warning_code, timeout=120, interval=10, expect_present=True
):
    """
    Poll `ceph health detail` until the given warning code appears (or disappears).
    Returns True if condition met within timeout, False otherwise.

    A raising poll (e.g. transient cephadm shell failure) is logged and treated
    as "not yet", so the loop keeps trying until the timeout instead of aborting
    the whole test on the first hiccup.
    """
    end = time.time() + timeout
    last_err = None
    while time.time() < end:
        try:
            out, _ = shell(installer, "ceph health detail -f json")
            health = json.loads(out)
        except Exception as exc:  # noqa: BLE001 - keep polling until timeout
            last_err = exc
            log.warning("health poll failed, retrying: %s", str(exc)[:200])
            time.sleep(interval)
            continue
        checks = health.get("checks", {})
        present = warning_code in checks
        if present == expect_present:
            return True
        time.sleep(interval)
    if last_err:
        log.warning(
            "wait_for_health_warning timed out; last error: %s", str(last_err)[:200]
        )
    return False


def wait_for_agent_running(installer, hostname, timeout=120, interval=10):
    """Wait until agent daemon on a specific host shows status 'running'."""
    end = time.time() + timeout
    last_err = None
    while time.time() < end:
        try:
            agents = get_agent_daemons(installer)
        except Exception as exc:  # noqa: BLE001 - keep polling until timeout
            last_err = exc
            log.warning("agent poll failed, retrying: %s", str(exc)[:200])
            time.sleep(interval)
            continue
        for a in agents:
            if a.get("hostname") == hostname and a.get("status_desc") == "running":
                return True
        time.sleep(interval)
    if last_err:
        log.warning(
            "wait_for_agent_running(%s) timed out; last error: %s",
            hostname,
            str(last_err)[:200],
        )
    return False


def get_cluster_health_status(installer):
    """Return the overall cluster health status string."""
    out, _ = shell(installer, "ceph health -f json")
    return json.loads(out).get("status", "HEALTH_ERR")


def get_fsid(installer):
    """Return the cluster fsid, stripped."""
    fsid, _ = shell(installer, "ceph fsid")
    return fsid.strip()


def get_node_for_host(ceph_cluster, hostname):
    """Find and return the CephNode matching hostname (or its shortname)."""
    for node in ceph_cluster.get_nodes():
        if node.hostname == hostname:
            return node
    # orch/daemon output can carry the short hostname while the conf carries
    # the FQDN (or vice versa) -- fall back to the short form
    for node in ceph_cluster.get_nodes():
        if getattr(node, "shortname", "") == hostname:
            return node
    return None


def agent_service_name(fsid, hostname):
    """Return the systemd service name for the agent on a host."""
    return f"ceph-{fsid}@agent.{hostname}"


def ensure_agent_running_on_all(installer, ceph_cluster, timeout=180):
    """Wait until agent daemons are running on every cluster host.

    The whole poll body is retried until the timeout so a single transient
    cephadm shell failure does not abort a multi-minute wait.
    """
    last_err = None
    end = time.time() + timeout
    expected = None
    while time.time() < end:
        try:
            if expected is None:
                hosts_out, _ = shell(installer, "ceph orch host ls -f json")
                expected = {h["hostname"] for h in json.loads(hosts_out)}
            agents = get_agent_daemons(installer)
        except Exception as exc:  # noqa: BLE001 - keep polling until timeout
            last_err = exc
            log.warning("agent poll failed, retrying: %s", str(exc)[:200])
            time.sleep(15)
            continue
        running = {a["hostname"] for a in agents if a.get("status_desc") == "running"}
        if running >= expected:
            return True
        time.sleep(15)
    if last_err:
        log.warning(
            "ensure_agent_running_on_all timed out; last error: %s", str(last_err)[:200]
        )
    return False


def get_host_facts(installer, hostname):
    """Retrieve cached host facts for a hostname."""
    out, _ = shell(installer, f"ceph orch host facts {hostname} -f json")
    return json.loads(out)


def get_orch_ps(installer, daemon_type=None, hostname=None, refresh=False):
    """Get daemon list via `ceph orch ps`, optionally filtered and refreshed."""
    cmd = "ceph orch ps"
    if daemon_type:
        cmd += f" --daemon-type {daemon_type}"
    if hostname:
        cmd += f" --hostname {hostname}"
    if refresh:
        cmd += " --refresh"
    cmd += " -f json"
    out, _ = shell(installer, cmd)
    return json.loads(out)


def get_installer(ceph_cluster):
    """Get the installer node from the cluster."""
    installers = ceph_cluster.get_nodes(role="installer")
    if not installers:
        installers = ceph_cluster.get_nodes(role="_admin")
    return installers[0]


def setup_run(ceph_cluster, kw):
    """Common run() setup: get config, installer, enable agent."""
    config = kw.get("config", {})
    build = config.get("build", config.get("rhbuild"))
    if build:
        ceph_cluster.rhcs_version = build
    installer = get_installer(ceph_cluster)
    shell(installer, "ceph config set mgr mgr/cephadm/use_agent true")
    time.sleep(10)
    return config, installer


def ensure_packet_filter_cli(node):
    """
    Ensure a usable iptables CLI exists (RHEL 10 often has nft only).
    Prefers iptables-nft; installs package if missing.
    """
    check, _ = node.exec_command(
        sudo=True,
        cmd="command -v iptables || command -v iptables-nft || true",
        check_ec=False,
    )
    if check.strip():
        return check.strip().splitlines()[0]

    log.info("iptables not found — installing iptables-nft for agent network tests")
    node.exec_command(
        sudo=True,
        cmd="dnf install -y iptables-nft iptables >/dev/null 2>&1 || "
        "yum install -y iptables-nft iptables >/dev/null 2>&1 || true",
        check_ec=False,
    )
    check2, _ = node.exec_command(
        sudo=True,
        cmd="command -v iptables || command -v iptables-nft || true",
        check_ec=False,
    )
    path = check2.strip().splitlines()[0] if check2.strip() else ""
    assert path, (
        "Neither iptables nor iptables-nft is available after install attempt. "
        "RHEL 10 images need iptables-nft for agent network-partition tests."
    )
    return path


def iptables_cmd(node, args):
    """Run iptables with auto-detected binary (iptables or iptables-nft)."""
    binary = ensure_packet_filter_cli(node)
    return node.exec_command(sudo=True, cmd=f"{binary} {args}")


def get_active_mgr_ip(installer):
    """Return active mgr IP from `ceph mgr dump`."""
    out, _ = shell(installer, "ceph mgr dump -f json")
    dump = json.loads(out)
    addr = dump.get("active_addr", "")
    # formats like 10.0.0.1:6800/123 or [v2:10.0.0.1:6800/123]
    m = re.search(r"(\d+\.\d+\.\d+\.\d+)", addr)
    return m.group(1) if m else addr.split(":")[0].strip("/").strip()


def pick_non_active_mgr_agent_host(installer, ceph_cluster):
    """
    Prefer an agent host that is not the current active mgr host and not the
    installer when possible — avoids failover landing on the stopped-agent host.
    """
    agents = get_agent_daemons(installer)
    assert agents, "No agent daemons found"

    mgr_out, _ = shell(installer, "ceph mgr stat -f json")
    active_name = json.loads(mgr_out).get("active_name", "")
    installer_host = get_installer(ceph_cluster).hostname

    def score(hostname):
        s = 0
        if hostname and hostname in active_name:
            s -= 100
        if hostname == installer_host:
            s -= 50
        return s

    ranked = sorted(agents, key=lambda a: score(a.get("hostname", "")), reverse=True)
    chosen = ranked[0]["hostname"]
    log.info(
        f"Selected agent host {chosen} "
        f"(active_mgr={active_name}, installer={installer_host})"
    )
    return chosen


def wait_for_agent_json_target_ip(
    node, agent_dir, expected_ip, timeout=300, interval=10
):
    """Poll agent.json until target_ip matches expected_ip (or timeout)."""
    end = time.time() + timeout
    last = None
    while time.time() < end:
        out, _ = node.exec_command(sudo=True, cmd=f"cat {agent_dir}/agent.json")
        cfg = json.loads(out)
        last = cfg.get("target_ip")
        if last == expected_ip:
            return True, last
        time.sleep(interval)
    return False, last


def run_capture(installer, cmd, timeout=600):
    """(combined_output, exit_code) of a cephadm shell command (never raises).

    ceph CLI errors can arrive on either stream, so both are concatenated.
    """
    out, err, rc, _ = installer.exec_command(
        sudo=True,
        cmd=f"cephadm shell -- {cmd}",
        timeout=timeout,
        check_ec=False,
        verbose=True,
    )
    return (out or "") + (err or ""), rc


def expect_command_error(installer, cmd, timeout=600):
    """Run a cephadm shell command expected to FAIL; assert it did.

    Returns the combined output text. Raises AssertionError when the
    command unexpectedly succeeds.
    """
    out, rc = run_capture(installer, cmd, timeout=timeout)
    if rc == 0:
        raise AssertionError(f"Command unexpectedly succeeded: {cmd}\nOutput: {out}")
    return out


def config_get(installer, key):
    """Return the effective value of a ceph config option (string)."""
    out, _ = shell(installer, f"ceph config get {key}")
    return (out or "").strip()


def get_agent_stats(installer):
    """Parse `ceph cephadm agent-stats -f json`, or None when unavailable."""
    out, rc = run_capture(installer, "ceph cephadm agent-stats -f json", timeout=120)
    if rc != 0:
        return None
    text = (out or "").strip()
    # the CLI can print a leading warning line before the JSON document
    start = text.find("{")
    if start < 0:
        return None
    try:
        return json.loads(text[start:])
    except ValueError:
        return None


def agent_daemon_dir(fsid, hostname):
    """On-host directory of the agent daemon."""
    return f"/var/lib/ceph/{fsid}/agent.{hostname}"


def orch_host_ls(installer):
    """Parsed `ceph orch host ls -f json`."""
    out, _ = shell(installer, "ceph orch host ls -f json")
    return json.loads(out)


def wait_for_host_in_orch(installer, hostname, timeout=300, interval=10, present=True):
    """Poll orch host ls until hostname appears (or disappears)."""
    end = time.time() + timeout
    while time.time() < end:
        hosts = {h["hostname"] for h in orch_host_ls(installer)}
        if (hostname in hosts) == present:
            return True
        time.sleep(interval)
    return False


def active_mgr_hostname(installer, ceph_cluster):
    """Node object of the host running the active mgr (or None)."""
    out, _ = shell(installer, "ceph mgr dump -f json")
    active_name = json.loads(out).get("active_name", "")
    if not active_name:
        return None
    out, _ = shell(installer, "ceph orch ps --daemon-type mgr -f json")
    for daemon in json.loads(out):
        if daemon.get("daemon_id") == active_name or daemon.get(
            "daemon_name", ""
        ).endswith(active_name):
            return get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
    return None
