"""Shared helpers and constants for cephadm agent tests."""

import json
import re
import time

from utility.log import Log

log = Log(__name__)

AGENT_SERVICE = "agent"
AGENT_HEALTH_WARNING = "CEPHADM_AGENT_DOWN"
DEFAULT_AGENT_REFRESH = 20
DEFAULT_AGENT_DOWN_TIMEOUT = DEFAULT_AGENT_REFRESH * 3
KNOWN_IGNORABLE_WARNINGS = {
    "CEPHADM_APPLY_SPEC_FAIL",
    "TOO_FEW_OSDS",
    "CEPHADM_REFRESH_FAILED",
}


def shell(installer, cmd):
    """Run a cephadm shell command and return (stdout, stderr)."""
    return installer.exec_command(sudo=True, cmd=f"cephadm shell -- {cmd}")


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
    """
    end = time.time() + timeout
    while time.time() < end:
        out, _ = shell(installer, "ceph health detail -f json")
        health = json.loads(out)
        checks = health.get("checks", {})
        present = warning_code in checks
        if present == expect_present:
            return True
        time.sleep(interval)
    return False


def wait_for_agent_running(installer, hostname, timeout=120, interval=10):
    """Wait until agent daemon on a specific host shows status 'running'."""
    end = time.time() + timeout
    while time.time() < end:
        agents = get_agent_daemons(installer)
        for a in agents:
            if a.get("hostname") == hostname and a.get("status_desc") == "running":
                return True
        time.sleep(interval)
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
    """Wait until agent daemons are running on every cluster host."""
    hosts_out, _ = shell(installer, "ceph orch host ls -f json")
    expected = {h["hostname"] for h in json.loads(hosts_out)}
    end = time.time() + timeout
    while time.time() < end:
        agents = get_agent_daemons(installer)
        running = {a["hostname"] for a in agents if a.get("status_desc") == "running"}
        if running >= expected:
            return True
        time.sleep(15)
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
