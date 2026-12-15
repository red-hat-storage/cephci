"""Host-add path tests for agent mode (PR366 A12/A13/A14-lite).

- A12: ``check_mtu_on_host_add`` is off by default; the flag-on path is
  exercised through a real host add inside the host-add/remove cycle.
- A13: a failed host add (unreachable address, or an existing hostname
  with a different address) leaves no residue — the host is neither in
  the inventory nor in offline_hosts, and health stays clean.
- A14-lite: the per-host agent/cert-store config-key entries created for
  an added host are cleaned up when the host is removed.
"""

import json
import time

from cephadm_agent.helpers import (
    config_get,
    ensure_agent_running_on_all,
    get_agent_daemons,
    get_agent_stats,
    log,
    orch_host_ls,
    run_capture,
    setup_run,
    shell,
    wait_for_host_in_orch,
)

MTU_OPTION = "mgr/cephadm/check_mtu_on_host_add"


def run_mtu_check_default_test(ceph_cluster, installer):
    """A12: the MTU check on host add is disabled by default."""
    log.info("=== TEST: A12 - check_mtu_on_host_add defaults to false ===")
    value = config_get(installer, MTU_OPTION)
    log.info(f"{MTU_OPTION} = {value!r}")
    assert value.lower().startswith("false"), (
        f"Expected {MTU_OPTION} to default to false, got {value!r}"
    )
    log.info("PASS: MTU check on host add is off by default "
             "(flag-on path exercised in the host add/remove cycle)")


def run_failed_add_hygiene_test(ceph_cluster, installer):
    """A13: failed host adds leave no inventory/offline_hosts residue."""
    log.info("=== TEST: A13 - failed host add hygiene ===")

    bogus_host = "bogus-agent-host"
    bogus_addr = "192.0.2.99"  # TEST-NET-1: guaranteed unreachable

    # Snapshot the inventory before the failed adds.
    hosts_before = {h["hostname"]: h.get("addr") for h in orch_host_ls(installer)}

    # 1. Unreachable address: the add must fail (check-host timeout), and
    #    the host must not appear in the inventory nor as offline.
    out, rc = run_capture(
        installer, f"ceph orch host add {bogus_host} {bogus_addr}", timeout=600
    )
    assert rc != 0, f"Add of unreachable {bogus_host} unexpectedly succeeded: {out}"
    log.info(f"Failed add output: {out.strip()[:300]}")

    hosts_after = {h["hostname"]: h.get("addr") for h in orch_host_ls(installer)}
    assert bogus_host not in hosts_after, (
        f"Failed host {bogus_host} left in the inventory: {hosts_after}"
    )

    health_out, _ = shell(installer, "ceph health detail -f json")
    health_text = json.dumps(json.loads(health_out or "{}"))
    assert bogus_host not in health_text, (
        f"Failed host {bogus_host} appears in health (offline_hosts residue): "
        f"{health_text[:400]}"
    )

    # 2. Existing hostname with a different address: refused, and the
    #    existing entry must be untouched.
    existing_host = next(iter(hosts_before))
    original_addr = hosts_before[existing_host]
    out, rc = run_capture(
        installer,
        f"ceph orch host add {existing_host} 192.0.2.98",
        timeout=600,
    )
    assert rc != 0, (
        f"Re-adding existing host {existing_host} with a new address "
        f"unexpectedfully succeeded: {out}"
    )
    hosts_final = {h["hostname"]: h.get("addr") for h in orch_host_ls(installer)}
    assert hosts_final.get(existing_host) == original_addr, (
        f"Existing host {existing_host} addr changed by failed re-add: "
        f"{original_addr} -> {hosts_final.get(existing_host)}"
    )
    assert set(hosts_final) == set(hosts_before), (
        "Failed adds changed the host inventory: "
        f"{set(hosts_final) ^ set(hosts_before)}"
    )
    log.info("PASS: failed adds leave no inventory/offline residue")


def run_host_add_remove_cycle_test(ceph_cluster, installer):
    """A12 flag-on + A6 no-fanout + A14-lite key cleanup via a client host.

    Adds the (non-cluster) client node as a ceph host with the MTU check
    enabled, then removes it again — restoring the original shape. While
    added, the host gets an agent; the pre-existing agents must NOT be
    redeployed or config-pushed (host-count changes are not a dependency
    of the agent config), and the per-host config-key entries must be
    gone after the removal.
    """
    log.info("=== TEST: host add/remove cycle (MTU on, no fan-out, key cleanup) ===")
    clients = ceph_cluster.get_nodes(role="client")
    assert clients, "No client node available for the host add/remove cycle"
    client = clients[0]
    hostname = client.hostname
    log.info(f"Using client node {hostname} ({client.ip_address}) for the cycle")

    def set_mtu(value):
        shell(installer, f"ceph config set mgr {MTU_OPTION} {value}")

    try:
        pre_hosts = {h["hostname"] for h in orch_host_ls(installer)}
        assert hostname not in pre_hosts, (
            f"Client node {hostname} already in the inventory; refusing to "
            "run the add/remove cycle on a cluster-shaped conf"
        )
        pre_agents = {
            a["hostname"]
            for a in get_agent_daemons(installer)
            if a.get("status_desc") == "running"
        }
        pre_stats = get_agent_stats(installer)
        pre_config_push = _config_push_total(pre_stats)

        # Flag ON: the host add runs the MTU check; a mismatch must not
        # block the add (failure -> host still added + WARNING upstream).
        set_mtu("true")

        out, rc = run_capture(
            installer,
            f"ceph orch host add {hostname} {client.ip_address} client",
            timeout=900,
        )
        assert rc == 0, f"Host add with MTU check enabled failed: {out}"
        log.info(f"Host added with MTU check on: {out.strip()[:200]}")

        assert wait_for_host_in_orch(
            installer, hostname, timeout=300
        ), f"{hostname} never appeared in the inventory"
        assert ensure_agent_running_on_all(
            ceph_cluster, installer, timeout=600
        ), f"Agents not N/N (incl. new {hostname}) after host add"

        post_agents = {
            a["hostname"]
            for a in get_agent_daemons(installer)
            if a.get("status_desc") == "running"
        }
        assert pre_agents <= post_agents, (
            f"Pre-existing agents lost during host add: {pre_agents - post_agents}"
        )
        assert post_agents == pre_agents | {hostname}, (
            f"Agent set changed unexpectedly during host add: "
            f"{pre_agents} -> {post_agents}"
        )

        # A6: adding a host must not config-push to the existing agents
        # (pacing is runtime policy, not a daemon dependency). A single
        # push for the new host is tolerated; a fan-out would be >= N-1.
        post_stats = get_agent_stats(installer)
        if pre_stats is not None and post_stats is not None:
            delta = _config_push_total(post_stats) - pre_config_push
            log.info(f"config_push delta across host add: {delta}")
            assert delta <= 1, (
                f"Host add fanned out config pushes to existing agents "
                f"(delta={delta}); host-count changes must not trigger a "
                f"config fan-out"
            )
        else:
            log.warning(
                "agent-stats unavailable; skipping the config_push fan-out gate"
            )

        # A14-lite: the added host has per-host config-key entries
        # (agent keyring, cert-store targets). They must all be gone
        # after the host is removed.
        keys_with_host = _config_keys_for(installer, hostname)
        log.info(f"config-key entries mentioning {hostname}: {keys_with_host}")
        assert keys_with_host, (
            f"No config-key entries created for added host {hostname}"
        )

        out, rc = run_capture(
            installer, f"ceph orch host rm {hostname}", timeout=900
        )
        assert rc == 0, f"Host removal failed: {out}"

        assert wait_for_host_in_orch(
            installer, hostname, timeout=600, present=False
        ), f"{hostname} still in the inventory after removal"
        end = time.time() + 600
        while time.time() < end:
            remaining = {
                a["hostname"]
                for a in get_agent_daemons(installer)
                if a.get("status_desc") == "running"
            }
            if remaining == pre_agents:
                break
            time.sleep(15)
        assert remaining == pre_agents, (
            f"Agent set did not return to pre-cycle state: {remaining}"
        )

        leftovers = _config_keys_for(installer, hostname)
        assert not leftovers, (
            f"Stale config-key entries for removed host {hostname}: {leftovers}"
        )
        log.info("PASS: host add/remove cycle clean (no fan-out, keys cleaned)")
    finally:
        set_mtu("false")
        # belt and braces: never leave the client node in the cluster
        hosts_now = {h["hostname"] for h in orch_host_ls(installer)}
        if hostname in hosts_now:
            log.warning(f"{hostname} still present in finally; removing")
            run_capture(installer, f"ceph orch host rm {hostname}", timeout=900)


def _config_push_total(stats):
    """ack_fanout config-push host total of an agent-stats snapshot."""
    if not stats:
        return 0
    fanout = stats.get("ack_fanout") or {}
    return int(fanout.get("config_push_hosts_total", 0) or 0)


def _config_keys_for(installer, hostname):
    """config-key dump keys mentioning the hostname (any namespace)."""
    out, rc = run_capture(installer, "ceph config-key dump -f json", timeout=120)
    if rc != 0:
        return []
    text = (out or "").strip()
    start = text.find("{")
    if start < 0:
        return []
    try:
        dump = json.loads(text[start:])
    except ValueError:
        return []
    return [k for k in (dump.keys() if isinstance(dump, dict) else []) if hostname in k]


TEST_REGISTRY = {
    "mtu_check_default": run_mtu_check_default_test,
    "failed_add_hygiene": run_failed_add_hygiene_test,
    "host_add_remove_cycle": run_host_add_remove_cycle_test,
}


def run(ceph_cluster, **kw):
    """Run agent host-add path tests."""
    config, installer = setup_run(ceph_cluster, kw)
    test_selection = config.get("tests", "all")
    if test_selection == "all":
        tests_to_run = list(TEST_REGISTRY.keys())
    elif isinstance(test_selection, list):
        tests_to_run = test_selection
    else:
        tests_to_run = [test_selection]

    passed, failed = [], []
    for test_name in tests_to_run:
        if test_name not in TEST_REGISTRY:
            log.warning(f"Unknown test '{test_name}', skipping")
            continue
        log.info(f"\n{'='*60}\nRunning test: {test_name}\n{'='*60}")
        try:
            TEST_REGISTRY[test_name](ceph_cluster, installer)
            passed.append(test_name)
            log.info(f"[PASSED] {test_name}")
        except Exception as e:
            failed.append(test_name)
            log.error(f"[FAILED] {test_name}: {e}", exc_info=True)

    log.info(f"\n{'='*60}")
    log.info(
        f"RESULTS: {len(passed)} passed, {len(failed)} failed "
        f"out of {len(tests_to_run)} tests"
    )
    log.info(f"Passed: {passed}")
    if failed:
        log.error(f"Failed: {failed}")
    log.info(f"{'='*60}")
    return 1 if failed else 0
