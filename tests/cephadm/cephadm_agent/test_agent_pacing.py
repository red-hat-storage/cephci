"""Agent pacing, persistence-skip and compression tests (PR366 A6/A7/A10).

- A6: with the pacing options in auto (-1) mode, `ceph orch agent
  show-config` must match the AgentEndpoint formulas for N hosts, and
  the agents must have adopted refresh_period / jitter_seconds /
  report_timeout into their agent.json.
- A7: two report cycles with unchanged state must advance the
  persistence `skipped` counters (agent-stats); store writes are
  skipped when nothing changed.
- A10: metadata compression on/off — with the (typo'd, public) option
  `agent_metadata_compresion_enabled` enabled, reports still flow with
  no bad_metadata; negative: `Content-Encoding: deflate` is rejected
  with 415 and a corrupt gzip body with 400.
"""

import json
import textwrap
import time

from cephadm_agent.helpers import (
    agent_daemon_dir,
    config_get,
    ensure_agent_running_on_all,
    get_agent_stats,
    get_fsid,
    get_node_for_host,
    log,
    orch_host_ls,
    pick_non_active_mgr_agent_host,
    run_capture,
    setup_run,
    shell,
)
from cephadm_agent.utils.functional_ops import (
    expected_jitter,
    expected_refresh_rate,
    expected_pacing_values,
    parse_show_config_output,
    sum_skipped_counters,
)

AUTO_OPTIONS = (
    "agent_refresh_rate",
    "agent_avg_concurrency",
    "agent_initial_startup_delay_max",
    "agent_jitter_seconds",
)
COMPRESSION_OPTION = "mgr/cephadm/agent_metadata_compresion_enabled"


def _host_count(installer):
    return len(orch_host_ls(installer))


def run_pacing_show_config_test(ceph_cluster, installer):
    """A6: show-config matches the auto-pacing formulas for N hosts."""
    log.info("=== TEST: A6 - show-config matches the auto-pacing formulas ===")

    # Force auto mode so the formulas apply regardless of prior state.
    for option in AUTO_OPTIONS:
        shell(installer, f"ceph config set mgr mgr/cephadm/{option} -1")

    n = _host_count(installer)
    down_multiplier = float(
        config_get(installer, "mgr/cephadm/agent_down_multiplier") or 3
    )
    starting_port = int(
        float(config_get(installer, "mgr/cephadm/agent_starting_port") or 4721)
    )

    out, rc = run_capture_or_fail(
        installer, "ceph orch agent show-config -f json"
    )
    show = parse_show_config_output(out)
    expected = expected_pacing_values(n, down_multiplier, starting_port)
    log.info(f"N={n} show-config: {show}")
    log.info(f"N={n} expected:    {expected}")

    for key in AUTO_OPTIONS + ("agent_report_timeout",):
        assert key in show, f"show-config missing '{key}': {show}"
        assert float(show[key]) == float(expected[key]), (
            f"show-config {key}={show[key]} does not match the formula "
            f"value {expected[key]} at N={n} (auto mode)"
        )
    assert float(show.get("agent_down_multiplier", -1)) == down_multiplier, (
        f"show-config agent_down_multiplier={show.get('agent_down_multiplier')} "
        f"!= config {down_multiplier}"
    )
    assert int(float(show.get("agent_starting_port", -1))) == starting_port, (
        f"show-config agent_starting_port={show.get('agent_starting_port')} "
        f"!= config {starting_port}"
    )

    # The agents must have adopted the pacing values into agent.json
    # (runtime policy carried on the /data replies). Allow one report
    # cycle for the adoption.
    hostname = pick_non_active_mgr_agent_host(installer, ceph_cluster)
    node = get_node_for_host(ceph_cluster, hostname)
    assert node is not None, f"Could not find node object for {hostname}"
    fsid = get_fsid(installer)
    agent_dir = agent_daemon_dir(fsid, hostname)
    settle = expected_refresh_rate(n) + expected_jitter(n) + 10
    log.info(f"Waiting {settle}s for one report cycle before reading agent.json")
    time.sleep(settle)

    out_cfg, _ = node.exec_command(sudo=True, cmd=f"cat {agent_dir}/agent.json")
    cfg = json.loads(out_cfg)
    log.info(f"agent.json pacing fields on {hostname}: "
             f"{ {k: cfg.get(k) for k in ('refresh_period', 'jitter_seconds', 'report_timeout')} }")
    for key, show_key in (
        ("refresh_period", "agent_refresh_rate"),
        ("jitter_seconds", "agent_jitter_seconds"),
        ("report_timeout", "agent_report_timeout"),
    ):
        assert key in cfg, (
            f"agent.json on {hostname} has no '{key}' field (pre-PR366 "
            f"agent?): {sorted(cfg)}"
        )
        assert int(cfg[key]) == int(float(show[show_key])), (
            f"agent.json {key}={cfg[key]} does not match show-config "
            f"{show_key}={show[show_key]}"
        )
    log.info("PASS: show-config matches formulas; agents adopted the pacing")


def run_persistence_skip_test(ceph_cluster, installer):
    """A7: unchanged report cycles advance the persistence skip counters."""
    log.info("=== TEST: A7 - persistence skip counters increment ===")
    first = get_agent_stats(installer)
    if first is None:
        log.warning(
            "ceph cephadm agent-stats unavailable on this build; "
            "skipping the persistence-skip gate (report-only)"
        )
        return

    n = _host_count(installer)
    wait = max(expected_refresh_rate(n) + expected_jitter(n) + 15, 60)
    log.info(f"Waiting {wait}s (>= one report cycle with unchanged state)")
    time.sleep(wait)
    last = get_agent_stats(installer)
    assert last is not None, "agent-stats became unavailable mid-test"

    skipped_first = sum_skipped_counters(first)
    skipped_last = sum_skipped_counters(last)
    log.info(
        f"persistence skipped counters: first={skipped_first} last={skipped_last}"
    )
    assert skipped_last > skipped_first, (
        f"persistence skip counters did not advance over one unchanged "
        f"report cycle ({skipped_first} -> {skipped_last}); the digest-based "
        "store skip (PR366 #74102/#73413) is not engaging"
    )
    log.info("PASS: persistence skip counters advance on unchanged reports")


def run_compression_toggle_test(ceph_cluster, installer):
    """A10: compression on/off plus the 415/400 negative paths."""
    log.info("=== TEST: A10 - metadata compression toggle + negatives ===")
    try:
        # Negative paths first (server-side decode, independent of the
        # option): unsupported encoding -> 415, corrupt gzip -> 400.
        hostname = pick_non_active_mgr_agent_host(installer, ceph_cluster)
        node = get_node_for_host(ceph_cluster, hostname)
        assert node is not None, f"Could not find node object for {hostname}"
        fsid = get_fsid(installer)
        results = _run_negative_posts(node, agent_daemon_dir(fsid, hostname))
        log.info(f"Negative POST results: {results}")
        assert results.get("deflate") == 415, (
            f"Content-Encoding: deflate was not rejected with 415: {results}"
        )
        assert results.get("corrupt_gzip") == 400, (
            f"A corrupt gzip body was not rejected with 400: {results}"
        )
        log.info("PASS: deflate rejected with 415, corrupt gzip with 400")

        # Compression ON: reports must keep flowing with no bad metadata.
        stats_before = get_agent_stats(installer)
        shell(installer, f"ceph config set mgr {COMPRESSION_OPTION} true")
        n = _host_count(installer)
        wait = expected_refresh_rate(n) + expected_jitter(n) + 60
        log.info(f"Waiting {wait}s for agents to adopt compression and report")
        time.sleep(wait)

        assert ensure_agent_running_on_all(
            ceph_cluster, installer, timeout=300
        ), "Agents not N/N with compression enabled"

        stats_after = get_agent_stats(installer)
        if stats_before is None or stats_after is None:
            log.warning("agent-stats unavailable; skipping the stats gate")
            return
        reports = stats_after.get("reports") or {}
        first_reports = stats_before.get("reports") or {}
        reports_delta = int(reports.get("total", 0) or 0) - int(
            first_reports.get("total", 0) or 0
        )
        bad_delta = int(reports.get("bad_metadata", 0) or 0) - int(
            first_reports.get("bad_metadata", 0) or 0
        )
        log.info(f"compression window: reports_delta={reports_delta} "
                 f"bad_metadata_delta={bad_delta}")
        assert reports_delta > 0, (
            "No reports processed with compression enabled (reports_delta=0)"
        )
        assert bad_delta == 0, (
            f"bad_metadata increased with compression enabled ({bad_delta}); "
            f"gzipped reports are failing to parse"
        )
        log.info("PASS: compression on — reports flow, no bad metadata")
    finally:
        shell(installer, f"ceph config set mgr {COMPRESSION_OPTION} false")


def run_capture_or_fail(installer, cmd, timeout=300):
    """(combined_output, rc) with a hard failure when the command errors."""
    out, rc = run_capture(installer, cmd, timeout=timeout)
    assert rc == 0, f"Command failed ({cmd}): {out}"
    return out, rc


def _run_negative_posts(node, agent_dir):
    """POST crafted compression bodies to the mgr /data endpoint.

    Runs on the agent host (same place the real agent posts from) using
    the agent's root CA for TLS. The endpoint must reject an unsupported
    Content-Encoding with 415 and a corrupt gzip stream with 400.
    """
    results_path = "/tmp/agent_compression_post_results.json"
    script = textwrap.dedent(f"""\
        import json, ssl
        from urllib.request import Request, urlopen
        from urllib.error import HTTPError

        agent_dir = {agent_dir!r}
        with open(agent_dir + "/agent.json") as f:
            cfg = json.load(f)
        url = "https://%s:%s/data" % (cfg["target_ip"], str(cfg["target_port"]))
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_REQUIRED
        ctx.load_verify_locations(agent_dir + "/root_cert.pem")

        def post(body, encoding):
            req = Request(url, data=body, headers={{
                "Content-Type": "application/json",
                "Content-Encoding": encoding,
            }})
            try:
                with urlopen(req, context=ctx, timeout=15) as resp:
                    return resp.status
            except HTTPError as e:
                return e.code
            except Exception as e:
                return -1

        results = {{
            "deflate": post(b'{{"host": "compression-negative"}}', "deflate"),
            "corrupt_gzip": post(b"\\x1f\\x8b\\x08\\x00corrupted-not-gzip", "gzip"),
        }}
        with open({results_path!r}, "w") as f:
            json.dump(results, f)
        print(json.dumps(results))
    """)
    node.exec_command(
        sudo=True,
        cmd="cat > /tmp/agent_compression_post.py <<'CEPHCI_EOF'\n"
        + script
        + "CEPHCI_EOF",
    )
    out, _ = node.exec_command(
        sudo=True, cmd="python3 /tmp/agent_compression_post.py", timeout=120
    )
    text = (out or "").strip()
    start = text.find("{")
    if start >= 0:
        try:
            return json.loads(text[start:])
        except ValueError:
            pass
    # fall back to the results file
    try:
        res, _ = node.exec_command(sudo=True, cmd=f"cat {results_path}")
        return json.loads((res or "").strip())
    except Exception:
        return {"deflate": None, "corrupt_gzip": None, "raw": text[:200]}


TEST_REGISTRY = {
    "pacing_show_config": run_pacing_show_config_test,
    "persistence_skip": run_persistence_skip_test,
    "compression_toggle": run_compression_toggle_test,
}


def run(ceph_cluster, **kw):
    """Run agent pacing / persistence / compression tests."""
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
