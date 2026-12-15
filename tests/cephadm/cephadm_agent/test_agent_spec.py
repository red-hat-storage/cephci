"""Agent service spec ownership and validation tests (PR366 A3/A5).

The agent service is owned by ``mgr/cephadm/use_agent``:

- ``orch apply`` of an agent spec is refused while use_agent=false, and
  otherwise normalized to the canonical spec (all hosts, cephadm-signed
  TLS) with a WARNING; an unchanged spec is a no-op ("nothing to do...
  orch redeploy agent").
- ``orch rm agent`` is refused while use_agent=true; re-enabling
  use_agent mid-removal cancels the pending removal (SpecStore.undelete).
- AgentSpec validation: any spec gets ssl=true + certificate_source=
  cephadm-signed defaulted; ``ssl: false`` or a non-cephadm-signed
  certificate_source is a validation error.
"""

import json

from cephadm_agent.helpers import (
    ensure_agent_running_on_all,
    log,
    run_capture,
    setup_run,
    shell,
    expect_command_error,
)

SPEC_PATH = "/tmp/cephpi_agent_spec.yaml"
OWNERSHIP_MSG = "The agent service is managed by the mgr/cephadm/use_agent setting"
REPLACED_MSG = (
    "the agent service is managed by the mgr/cephadm/use_agent setting. "
    "The applied spec was replaced with the default agent spec "
    "(all hosts, cephadm-signed TLS); other settings are ignored"
)
NOTHING_TO_DO_MSG = "nothing to do"
REDEPLOY_HINT = "To redeploy the agents, run: ceph orch redeploy agent"


def _write_spec(installer, content):
    installer.exec_command(
        sudo=True,
        cmd="cat > {0} <<'CEPHCI_EOF'\n{1}CEPHCI_EOF".format(SPEC_PATH, content),
    )


def _raw_capture(installer, full_cmd, timeout=300):
    """(combined_output, exit_code) of a full sudo command (no cephadm shell
    prefix added — needed for `cephadm shell --mount ...` forms)."""
    out, err, rc, _ = installer.exec_command(
        sudo=True, cmd=full_cmd, timeout=timeout, check_ec=False, verbose=True
    )
    return (out or "") + (err or ""), rc


def _apply_spec(installer):
    """Apply the spec file; returns (combined_output, exit_code).

    The spec file is host-side /tmp, which cephadm shell only sees via
    --mount (the mount option must precede the first `--`).
    """
    return _raw_capture(
        installer,
        f"cephadm shell --mount /tmp:/tmp -- ceph orch apply -i {SPEC_PATH}",
        timeout=300,
    )


def _expect_apply_error(installer):
    """Apply the spec file expecting failure; returns combined output."""
    out, rc = _apply_spec(installer)
    if rc == 0:
        raise AssertionError(
            f"Command unexpectedly succeeded: ceph orch apply -i {SPEC_PATH}"
            f"\nOutput: {out}"
        )
    return out


def _set_use_agent(installer, value):
    shell(installer, f"ceph config set mgr mgr/cephadm/use_agent {value}")


def _stored_agent_spec(installer):
    """The stored agent service spec from `ceph orch ls agent -f json`."""
    out, _ = shell(installer, "ceph orch ls agent -f json")
    entries = json.loads(out)
    if isinstance(entries, dict):
        entries = entries.get("services", [entries])
    for entry in entries:
        if entry.get("service_type") == "agent" or entry.get("service_name") == "agent":
            return entry.get("spec") or {}
    return {}


def _ensure_use_agent_true(ceph_cluster, installer):
    """Leave the cluster with use_agent=true and N/N agents running."""
    _set_use_agent(installer, "true")
    assert ensure_agent_running_on_all(
        ceph_cluster, installer, timeout=420
    ), "Agents not N/N after restoring use_agent=true"


def run_spec_defaults_when_unset_test(ceph_cluster, installer):
    """A5: a hand-written spec without ssl/cert fields is defaulted safely."""
    log.info("=== TEST: A5 - minimal agent spec defaults to cephadm-signed TLS ===")
    _write_spec(installer, "service_type: agent\n")
    out, rc = _apply_spec(installer)
    assert rc == 0, f"Applying minimal agent spec failed: {out}"

    spec = _stored_agent_spec(installer)
    log.info(f"Stored agent spec: {json.dumps(spec)[:300]}")
    assert spec, "No agent spec stored after apply"
    assert spec.get("ssl") is True, (
        f'Agent spec "ssl" not defaulted to true: {spec.get("ssl")}'
    )
    assert spec.get("certificate_source") == "cephadm-signed", (
        f'Agent spec "certificate_source" not cephadm-signed: '
        f'{spec.get("certificate_source")}'
    )
    assert ensure_agent_running_on_all(
        ceph_cluster, installer, timeout=300
    ), "Agents not N/N after applying the defaulted spec"
    log.info("PASS: minimal spec normalized to cephadm-signed TLS; agents N/N")


def run_spec_normalization_test(ceph_cluster, installer):
    """A3: a custom agent spec is replaced with a WARNING; re-apply is a no-op."""
    log.info("=== TEST: A3 - custom spec replaced by canonical + no-op re-apply ===")
    # A spec that differs from the canonical (placement on a label instead
    # of all hosts) must be replaced with a WARNING in the apply output.
    _write_spec(
        installer,
        "service_type: agent\nplacement:\n  label: mon\n",
    )
    out, rc = _apply_spec(installer)
    assert rc == 0, f"Applying custom agent spec failed: {out}"
    assert REPLACED_MSG in out, (
        f"Custom agent spec was not replaced with the expected WARNING. "
        f"Apply output: {out}"
    )
    spec = _stored_agent_spec(installer)
    placement = (spec or {}).get("placement") or {}
    assert placement.get("host_pattern") == "*", (
        f"Stored spec not canonical after normalization: {spec}"
    )
    log.info("Custom spec replaced with canonical (WARNING present)")

    # Applying the same custom spec again normalizes to the unchanged
    # canonical spec: apply must report "nothing to do" with the redeploy
    # hint instead of re-saving / triggering a redeploy.
    out, rc = _apply_spec(installer)
    assert rc == 0, f"Re-applying custom agent spec failed: {out}"
    assert NOTHING_TO_DO_MSG in out and REDEPLOY_HINT in out, (
        f"Unchanged agent spec apply did not report a no-op. Output: {out}"
    )
    assert ensure_agent_running_on_all(
        ceph_cluster, installer, timeout=300
    ), "Agents not N/N after no-op spec apply"
    log.info("PASS: unchanged spec apply is a no-op with redeploy hint")


def run_spec_validation_ssl_false_test(ceph_cluster, installer):
    """A5: ssl: false in an agent spec is a validation error."""
    log.info("=== TEST: A5 - agent spec with ssl: false is refused ===")
    _write_spec(
        installer,
        "service_type: agent\nplacement:\n  host_pattern: '*'\nssl: false\n",
    )
    out = _expect_apply_error(installer)
    assert "The agent service always uses TLS" in out, (
        f"Expected the ssl validation error, got: {out}"
    )
    log.info("PASS: ssl: false refused with the expected validation error")


def run_spec_validation_cert_source_test(ceph_cluster, installer):
    """A5: a non-cephadm-signed certificate_source is a validation error."""
    log.info("=== TEST: A5 - agent spec with certificate_source: custom is refused ===")
    _write_spec(
        installer,
        "service_type: agent\nplacement:\n  host_pattern: '*'\n"
        "certificate_source: custom\n",
    )
    out = _expect_apply_error(installer)
    assert (
        "The agent service only supports cephadm-signed certificates" in out
    ), f"Expected the certificate_source validation error, got: {out}"
    log.info("PASS: certificate_source: custom refused with expected error")


def run_spec_remove_refused_test(ceph_cluster, installer):
    """A3: `ceph orch rm agent` is refused while use_agent=true."""
    log.info("=== TEST: A3 - orch rm agent refused while use_agent=true ===")
    out = expect_command_error(installer, "ceph orch rm agent", timeout=300)
    assert OWNERSHIP_MSG in out, f"Expected the ownership refusal, got: {out}"
    assert "To remove the agents, run:" in out, (
        f"Refusal missing the use_agent=false hint: {out}"
    )
    assert ensure_agent_running_on_all(
        ceph_cluster, installer, timeout=300
    ), "Agents not N/N after refused removal"
    log.info("PASS: orch rm agent refused while use_agent=true")


def run_spec_apply_refused_test(ceph_cluster, installer):
    """A3: applying an agent spec is refused while use_agent=false."""
    log.info("=== TEST: A3 - agent spec apply refused while use_agent=false ===")
    try:
        _set_use_agent(installer, "false")
        _write_spec(
            installer,
            "service_type: agent\nplacement:\n  host_pattern: '*'\n",
        )
        out = expect_command_error(installer, f"ceph orch apply -i {SPEC_PATH}")
        assert OWNERSHIP_MSG in out, f"Expected the ownership refusal, got: {out}"
        assert "To deploy agents, run:" in out, (
            f"Refusal missing the use_agent=true hint: {out}"
        )
        log.info("PASS: agent spec apply refused while use_agent=false")
    finally:
        _ensure_use_agent_true(ceph_cluster, installer)


def run_spec_undelete_cancellation_test(ceph_cluster, installer):
    """A3/A4: re-enabling use_agent mid-removal cancels the pending removal."""
    log.info("=== TEST: A3 - use_agent re-enable cancels pending agent removal ===")
    try:
        _set_use_agent(installer, "false")
        # Accepted while use_agent=false: the spec is marked deleted
        # (pending removal) and daemons start draining.
        out, rc = run_capture(installer, "ceph orch rm agent", timeout=300)
        assert rc == 0, f"ceph orch rm agent failed while use_agent=false: {out}"
        log.info(f"Removal scheduled: {out.strip()[:200]}")
        # Immediately re-enable: the next serve pass must undelete the
        # spec instead of completing the removal.
        _set_use_agent(installer, "true")
        assert ensure_agent_running_on_all(
            ceph_cluster, installer, timeout=600
        ), "Agents not N/N after cancelling pending removal"
        # Best-effort: the mgr logs the cancellation on the active host.
        try:
            from cephadm_agent.helpers import active_mgr_hostname

            mgr_node = active_mgr_hostname(installer, ceph_cluster)
            if mgr_node is not None:
                log_out, _ = mgr_node.exec_command(
                    sudo=True,
                    cmd="cephadm logs 2>/dev/null | grep -i "
                    "'cancelled the pending removal' | tail -3 || true",
                    check_ec=False,
                    timeout=120,
                )
                log.info(
                    "Cancellation log evidence: "
                    f"{(log_out or '').strip()[:300] or '(not found)'}"
                )
        except Exception as e:  # best effort only
            log.warning(f"Could not check mgr log for cancellation: {e}")
        log.info("PASS: pending agent removal cancelled; agents N/N")
    finally:
        _ensure_use_agent_true(ceph_cluster, installer)


TEST_REGISTRY = {
    "spec_defaults_when_unset": run_spec_defaults_when_unset_test,
    "spec_normalization": run_spec_normalization_test,
    "spec_validation_ssl_false": run_spec_validation_ssl_false_test,
    "spec_validation_cert_source": run_spec_validation_cert_source_test,
    "spec_remove_refused": run_spec_remove_refused_test,
    "spec_apply_refused": run_spec_apply_refused_test,
    "spec_undelete_cancellation": run_spec_undelete_cancellation_test,
}


def run(ceph_cluster, **kw):
    """Run agent spec ownership/validation tests."""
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
