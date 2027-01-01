#!/usr/bin/env python3
"""Reject pull requests that add tests to fixed RGW regression suites."""

import subprocess
import sys
from collections import Counter
from pathlib import Path

import yaml

SUITE_NAMES = (
    "tier-2_rgw_test_using_s3cmd.yaml",
    "tier-2_rgw_3_way_multisite.yaml",
    "tier-2_rgw_ms-archive_resharding_granular_sync.yaml",
    "tier-2_rgw_ms_regression_test.yaml",
    "tier-2_rgw_multisite_scenarios.yaml",
    "tier-4-rgw.yaml",
    "tier-2_rgw_ms_failover_failback.yaml",
    "tier-2_rgw_test_bucket_notifications.yaml",
    "tier-2_rgw_single_site_regression_extended.yaml",
    "tier-2_rgw_ms_test_bucket_notifications.yaml",
    "tier-3_archive_zone_colocate_data_zone.yaml",
    "tier-2_ssl_rgw_ecpool_test.yaml",
    "tier-2_rgw_ms_with_haproxy_ec_22_4.yaml",
    "tier-1-extn_rgw_multisite-secondary-to-primary.yaml",
    "tier-2_rgw_test_basic_sanity_with_d3n_enabled.yaml",
    "tier-2_rgw_sts_aswi.yaml",
    "tier-1_rgw_sw_qat.yaml",
    "tier-2_rgw_conditional_put_delete.yaml",
    "tier-1_rgw_smb.yaml",
    "tier-1_rgw_and_lc.yaml",
)
PROTECTED_SUITES = tuple(
    Path("suites") / release / "rgw" / suite_name
    for release in ("tentacle", "umbrella")
    for suite_name in SUITE_NAMES
)


def tests_from_yaml(contents, source):
    """Return the top-level tests list, with useful errors for invalid suites."""
    document = yaml.safe_load(contents) or {}
    if not isinstance(document, dict) or not isinstance(document.get("tests"), list):
        raise ValueError(f"{source} must contain a top-level tests list")
    return document["tests"]


def base_file_contents(base_revision, suite_path):
    """Read a suite at the pull request base revision, if it existed then."""
    result = subprocess.run(
        ["git", "show", f"{base_revision}:{suite_path.as_posix()}"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        return None
    return result.stdout


def script_config_pairs(test):
    """Return every script/config pair used by a test definition."""
    pairs = []

    def visit(value):
        if isinstance(value, dict):
            script = value.get("script-name")
            config = value.get("config-file-name")
            if isinstance(script, str) and isinstance(config, str):
                pairs.append((script, config))
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(test)
    return tuple(sorted(set(pairs)))


def test_fingerprints(contents, source):
    """Return test identities based on their script and configuration files."""
    fingerprints = Counter()
    for test in tests_from_yaml(contents, source):
        pairs = script_config_pairs(test)
        if pairs:
            fingerprints[("script-config", pairs)] += 1
        else:
            # Tests without both fields cannot use the move exception.
            fingerprints[("unmatched", yaml.safe_dump(test, sort_keys=True))] += 1
    return fingerprints


def non_regression_suites(release):
    """Return RGW suites that are outside the protected regression list."""
    protected = set(PROTECTED_SUITES)
    return tuple(
        suite_path
        for suite_path in sorted((Path("suites") / release / "rgw").glob("*.yaml"))
        if suite_path not in protected
    )


def removed_non_regression_tests(base_revision, release):
    """Return tests removed from RGW suites outside the protected regression list."""
    removed = Counter()
    for suite_path in non_regression_suites(release):
        base_contents = base_file_contents(base_revision, suite_path)
        if base_contents is None or not suite_path.is_file():
            continue

        current_contents = suite_path.read_text(encoding="utf-8")
        removed.update(
            test_fingerprints(base_contents, f"{base_revision}:{suite_path}")
            - test_fingerprints(current_contents, suite_path)
        )
    return removed


def added_tests(base_revision):
    """Return protected additions that are not moves from non-regression suites."""
    additions = []
    for release in ("tentacle", "umbrella"):
        moved_tests = removed_non_regression_tests(base_revision, release)
        protected_suites = (
            suite_path
            for suite_path in PROTECTED_SUITES
            if suite_path.parts[1] == release
        )
        for suite_path in protected_suites:
            base_contents = base_file_contents(base_revision, suite_path)
            if base_contents is None or not suite_path.is_file():
                continue

            current_contents = suite_path.read_text(encoding="utf-8")
            added = test_fingerprints(current_contents, suite_path) - test_fingerprints(
                base_contents, f"{base_revision}:{suite_path}"
            )
            movable = Counter(
                {
                    fingerprint: count
                    for fingerprint, count in moved_tests.items()
                    if fingerprint[0] == "script-config"
                }
            )
            new_tests = added - movable
            moved_tests.subtract(added - new_tests)
            if new_tests:
                additions.append((suite_path, sum(new_tests.values())))
    return additions


def main():
    if len(sys.argv) != 2:
        raise SystemExit(f"Usage: {Path(sys.argv[0]).name} <base-revision>")

    additions = added_tests(sys.argv[1])
    if not additions:
        return

    print("New test cases cannot be added to protected RGW regression suites:")
    for suite_path, added_count in additions:
        test_case_label = "test case" if added_count == 1 else "test cases"
        print(
            f"- You have added {added_count} new {test_case_label} to {suite_path}. "
            "Please do not add new test cases to this regression suite."
        )
    raise SystemExit(1)


if __name__ == "__main__":
    main()
