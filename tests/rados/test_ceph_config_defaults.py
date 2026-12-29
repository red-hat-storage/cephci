"""
Module to verify Ceph config defaults on a cluster against stored reference values.

The test loads a pre-captured TSV of expected config defaults (per daemon type)
and compares them against the running cluster using:
  - ceph config show-with-defaults <type>.<id> -f json

Verification flow:
  1. Confirm every reference "default" param is present on the cluster with
     source == "default".
  2. At the end, list unique params that are NOT at default (with value/source).
  3. Fail if any expected-default param is missing or not at default.
"""

import csv
import os
import re
from collections import defaultdict

from ceph.ceph_admin import CephAdmin
from ceph.parallel import parallel
from ceph.rados.core_workflows import RadosOrchestrator
from utility.log import Log
from utility.utils import get_rhbuild_major_version

log = Log(__name__)

RELEASE_MAP = {"7": "reef", "8": "squid", "9": "tentacle", "10": "umbrella"}
DAEMON_TYPES = ["mon", "osd", "mgr", "mds"]


def run(ceph_cluster, **kw) -> int:
    """
    Verify Ceph config defaults are present and report non-default params.
    Returns:
        0 -> Pass, 1 -> Fail
    """
    log.info(run.__doc__)
    config = kw["config"]
    cephadm = CephAdmin(cluster=ceph_cluster, **config)
    rados_obj = RadosOrchestrator(node=cephadm)

    rhbuild = config.get("rhbuild") or rados_obj.rhbuild
    release = _get_release_name(rhbuild)
    if not release:
        log.error(f"Unable to determine release from rhbuild: {rhbuild}")
        return 1

    log.info(f"Detected release: {release} (from rhbuild: {rhbuild})")

    ref_path = _resolve_reference_tsv(release, rhbuild)
    if not ref_path:
        log.error(
            "Failed to find reference TSV for " f"release={release}, rhbuild={rhbuild}"
        )
        return 1

    log.info(f"Using reference TSV: {ref_path}")
    reference, override_params = _load_reference_tsv(ref_path)
    if not reference:
        log.error(f"Failed to load reference TSV from: {ref_path}")
        return 1

    override_count = sum(len(v) for v in override_params.values())
    log.info(
        f"Loaded reference with {sum(len(v) for v in reference.values())} "
        f"default params + {override_count} override params "
        f"across {len(reference)} daemon types"
    )

    daemon_map = _get_daemon_ids(rados_obj)
    if not daemon_map:
        log.error("Failed to get daemon IDs from cluster")
        return 1

    log.info(f"Daemon map: {daemon_map}")

    # Fetch show-with-defaults for all daemon types in parallel
    show_results = {}
    with parallel(max_workers=len(daemon_map)) as p:
        for dtype, daemon_id in daemon_map.items():
            p.spawn(_fetch_config_show, rados_obj, dtype, daemon_id)
        for result in p:
            if isinstance(result, tuple) and len(result) == 2:
                dtype, params = result
                show_results[dtype] = params
            elif isinstance(result, Exception):
                log.error(f"Exception during config fetch: {result}")
            elif result is None:
                log.error("A daemon config fetch returned no data")

    log.info(
        f"Fetched config for {len(show_results)} daemon types "
        f"via 'ceph config show-with-defaults'"
    )

    # Step 1: verify every reference-default param is present with source=default
    log.info("-" * 100)
    log.info("STEP 1: Verify expected parameters are at DEFAULT source")
    log.info("-" * 100)

    missing_defaults = []  # (daemon, param)
    not_at_default = []  # dict: daemon, param, value, source, expected_value
    value_mismatches = []  # dict: daemon, param, expected, actual, source
    defaults_ok = 0

    for dtype in DAEMON_TYPES:
        if dtype not in reference:
            log.warning(f"No reference default data for daemon type: {dtype}")
            continue

        if dtype not in show_results:
            log.error(f"Could not fetch config for daemon type: {dtype}")
            for param_name in reference[dtype]:
                missing_defaults.append((dtype, param_name))
            continue

        actual_params = show_results[dtype]
        for param_name, expected_value in reference[dtype].items():
            if param_name not in actual_params:
                missing_defaults.append((dtype, param_name))
                continue

            entry = actual_params[param_name]
            actual_value = entry.get("value", "")
            actual_source = str(entry.get("source", "")).strip().lower()

            if actual_source != "default":
                not_at_default.append(
                    {
                        "daemon_type": dtype,
                        "param": param_name,
                        "value": actual_value,
                        "source": entry.get("source", ""),
                        "expected_value": expected_value,
                    }
                )
                continue

            if not _values_match(expected_value, actual_value):
                value_mismatches.append(
                    {
                        "daemon_type": dtype,
                        "param": param_name,
                        "expected": expected_value,
                        "actual": actual_value,
                        "source": entry.get("source", "default"),
                    }
                )
                continue

            defaults_ok += 1

        log.info(f"  {dtype}: checked {len(reference[dtype])} expected-default params")

    # Deduplicate failure lists (preserve order)
    missing_defaults = _dedupe_pairs(missing_defaults)
    not_at_default = _dedupe_dicts(not_at_default, keys=("daemon_type", "param"))
    value_mismatches = _dedupe_dicts(value_mismatches, keys=("daemon_type", "param"))

    log.info(
        f"Step 1 summary: OK={defaults_ok}, "
        f"missing={len(missing_defaults)}, "
        f"not_at_default={len(not_at_default)}, "
        f"value_mismatch={len(value_mismatches)}"
    )

    # Step 2: collect ALL unique non-default params from the cluster
    log.info("-" * 100)
    log.info("STEP 2: Collect all unique NON-DEFAULT parameters from cluster")
    log.info("-" * 100)

    all_non_defaults = []
    for dtype in DAEMON_TYPES:
        if dtype not in show_results:
            continue
        for param_name, entry in show_results[dtype].items():
            source = str(entry.get("source", "")).strip().lower()
            if source != "default":
                all_non_defaults.append(
                    {
                        "daemon_type": dtype,
                        "param": param_name,
                        "value": entry.get("value", ""),
                        "source": entry.get("source", ""),
                    }
                )

    all_non_defaults = _dedupe_dicts(all_non_defaults, keys=("daemon_type", "param"))
    log.info(f"Found {len(all_non_defaults)} unique non-default params on cluster")

    # Final report
    _log_final_report(
        defaults_ok=defaults_ok,
        missing_defaults=missing_defaults,
        not_at_default=not_at_default,
        value_mismatches=value_mismatches,
        all_non_defaults=all_non_defaults,
    )

    if missing_defaults or not_at_default or value_mismatches:
        log.error(
            "FAIL: One or more expected-default parameters are missing, "
            "not at default, or do not match the stored default value"
        )
        return 1

    log.info("PASS: All expected config defaults are present with source=default")
    return 0


def _log_final_report(
    defaults_ok,
    missing_defaults,
    not_at_default,
    value_mismatches,
    all_non_defaults,
):
    """Log a clear end-of-run report: failures first, then full non-default list."""
    sep = "-" * 110
    log.info(sep)
    log.info("CONFIG DEFAULTS VERIFICATION REPORT")
    log.info(sep)
    log.info(
        f"  Defaults OK: {defaults_ok} | "
        f"Missing: {len(missing_defaults)} | "
        f"Not at default: {len(not_at_default)} | "
        f"Value mismatch: {len(value_mismatches)} | "
        f"Cluster non-defaults (unique): {len(all_non_defaults)}"
    )
    log.info(sep)

    if missing_defaults:
        log.error("")
        log.error("TABLE: EXPECTED DEFAULT PARAMS MISSING ON CLUSTER")
        log.error(f"{'DAEMON':<6} | {'PARAM'}")
        log.error(sep)
        for dtype, param in missing_defaults:
            log.error(f"{dtype:<6} | {param}")

    if not_at_default:
        log.error("")
        log.error(
            "TABLE: EXPECTED DEFAULT PARAMS THAT ARE NOT AT DEFAULT "
            "(source != default)"
        )
        log.error(
            f"{'DAEMON':<6} | {'PARAM':<45} | {'SOURCE':<12} | "
            f"{'ACTUAL VALUE':<30} | {'EXPECTED DEFAULT':<30}"
        )
        log.error(sep)
        for item in not_at_default:
            log.error(
                f"{item['daemon_type']:<6} | {item['param']:<45} | "
                f"{str(item['source']):<12} | "
                f"{_short(item['value'], 30):<30} | "
                f"{_short(item['expected_value'], 30):<30}"
            )

    if value_mismatches:
        log.error("")
        log.error(
            "TABLE: PARAMS AT DEFAULT SOURCE BUT VALUE DIFFERS FROM STORED DEFAULT"
        )
        log.error(
            f"{'DAEMON':<6} | {'PARAM':<45} | {'STORED DEFAULT':<30} | "
            f"{'ACTUAL VALUE':<30}"
        )
        log.error(sep)
        for item in value_mismatches:
            log.error(
                f"{item['daemon_type']:<6} | {item['param']:<45} | "
                f"{_short(item['expected'], 30):<30} | "
                f"{_short(item['actual'], 30):<30}"
            )

    # Always print the full unique non-default list at the end
    log.info("")
    log.info("TABLE: ALL UNIQUE NON-DEFAULT PARAMETERS ON CLUSTER")
    log.info(f"{'DAEMON':<6} | {'PARAM':<45} | {'SOURCE':<12} | {'VALUE'}")
    log.info(sep)
    if all_non_defaults:
        for item in all_non_defaults:
            log.info(
                f"{item['daemon_type']:<6} | {item['param']:<45} | "
                f"{str(item['source']):<12} | {item['value']}"
            )
    else:
        log.info("  (none)")

    log.info(sep)
    log.info(f"Total unique non-default params listed: {len(all_non_defaults)}")
    log.info(sep)


def _short(value, width: int) -> str:
    text = str(value)
    if len(text) <= width:
        return text
    return text[: width - 3] + "..."


def _dedupe_pairs(items):
    """Deduplicate (daemon, param) pairs while preserving order."""
    seen = set()
    unique = []
    for item in items:
        if item in seen:
            continue
        seen.add(item)
        unique.append(item)
    return unique


def _dedupe_dicts(items, keys):
    """Deduplicate list-of-dicts by selected keys while preserving order."""
    seen = set()
    unique = []
    for item in items:
        key = tuple(item.get(k) for k in keys)
        if key in seen:
            continue
        seen.add(key)
        unique.append(item)
    return unique


def _get_release_name(rhbuild: str) -> str:
    """Map rhbuild string to release name. E.g., '9.0-rhel-9' -> 'tentacle'."""
    if not rhbuild:
        return ""
    regex = r"(\d+)\."
    match = re.search(regex, rhbuild)
    if match:
        major = match.group(1)
        return RELEASE_MAP.get(major, "")
    return ""


def _resolve_reference_tsv(release: str, rhbuild: str) -> str:
    """
    Resolve the config-defaults reference TSV path for a release/rhbuild.

    Preference order:
      1. ceph_config_defaults_<x.y>.tsv   (e.g. 9.2, 10.0)
      2. ceph_config_defaults_<major>.tsv (e.g. 9, 10)
      3. ceph_config_defaults.tsv         (unversioned fallback)
    """
    conf_dir = f"conf/{release}/rados/test-confs"
    version_tag = str(rhbuild).split("-", 1)[0].strip() if rhbuild else ""
    major = get_rhbuild_major_version(rhbuild)

    candidates = []
    if version_tag:
        candidates.append(f"{conf_dir}/ceph_config_defaults_{version_tag}.tsv")
    if major:
        candidates.append(f"{conf_dir}/ceph_config_defaults_{major}.tsv")
    candidates.append(f"{conf_dir}/ceph_config_defaults.tsv")

    # Preserve order while dropping duplicates
    seen = set()
    unique_candidates = []
    for path in candidates:
        if path not in seen:
            seen.add(path)
            unique_candidates.append(path)

    for path in unique_candidates:
        if os.path.isfile(path):
            return path

    log.error("No reference TSV found. Tried: " + ", ".join(unique_candidates))
    return ""


def _load_reference_tsv(path: str) -> tuple:
    """
    Load reference TSV file into two nested dicts:
    - defaults: {daemon_type: {param_name: value}} -- source == "default"
    - overrides: {daemon_type: set(param_name)} -- source != "default"

    TSV format: daemon_type<TAB>name<TAB>value<TAB>source
    """
    defaults = defaultdict(dict)
    overrides = defaultdict(set)
    try:
        with open(path, "r") as f:
            reader = csv.DictReader(f, delimiter="\t")
            for row in reader:
                dtype = row.get("daemon_type")
                name = row.get("name")
                value = row.get("value", "")
                source = row.get("source", "default")
                if not dtype or not name:
                    continue
                if source == "default":
                    defaults[dtype][name] = value
                else:
                    overrides[dtype].add(name)
    except FileNotFoundError:
        log.error(f"Reference file not found: {path}")
        return {}, {}
    except Exception as e:
        log.error(f"Error reading reference file: {e}")
        return {}, {}

    return dict(defaults), dict(overrides)


def _get_daemon_ids(rados_obj: RadosOrchestrator) -> dict:
    """Get one running daemon ID per daemon type. Only picks daemons with status 'running'."""
    daemon_map = {}
    for dtype in DAEMON_TYPES:
        try:
            cmd = f"ceph orch ps --daemon-type {dtype}"
            out = rados_obj.run_ceph_command(cmd=cmd)
            if out and len(out) > 0:
                for daemon in out:
                    status = str(daemon.get("status_desc", "")).lower()
                    daemon_id = daemon.get("daemon_id")
                    if daemon_id and "running" in status:
                        daemon_map[dtype] = daemon_id
                        break
                if dtype not in daemon_map:
                    log.error(
                        f"No running daemon found for type: {dtype}. "
                        f"Available: {[d.get('daemon_id') for d in out]}"
                    )
        except Exception as e:
            log.error(f"Could not get daemon ID for {dtype}: {e}")
    return daemon_map


def _fetch_config_show(
    rados_obj: RadosOrchestrator, dtype: str, daemon_id: str
) -> tuple:
    """
    Run 'ceph config show-with-defaults <type>.<id>' and return
    (dtype, {param: {"value": ..., "source": ...}}).
    """
    try:
        cmd = f"ceph config show-with-defaults {dtype}.{daemon_id}"
        out = rados_obj.run_ceph_command(cmd=cmd)
        params = {}
        if isinstance(out, list):
            for entry in out:
                name = entry.get("name")
                if not name:
                    continue
                params[name] = {
                    "value": entry.get("value", ""),
                    "source": entry.get("source", ""),
                }
        elif isinstance(out, dict):
            # Unexpected shape; treat keys as param names with unknown source
            for name, value in out.items():
                if isinstance(value, dict):
                    params[name] = {
                        "value": value.get("value", ""),
                        "source": value.get("source", ""),
                    }
                else:
                    params[name] = {"value": value, "source": ""}
        else:
            log.warning(
                f"Unexpected output type from config show-with-defaults "
                f"for {dtype}.{daemon_id}: {type(out)}"
            )
        return (dtype, params)
    except Exception as e:
        log.error(
            f"Failed to fetch config show-with-defaults "
            f"for {dtype}.{daemon_id}: {e}"
        )
        return None


def _values_match(expected: str, actual: str) -> bool:
    """
    Compare config values with tolerance for formatting differences.
    Handles: trailing zeros in floats, whitespace, empty vs dash,
    boolean case differences (true/True/TRUE).
    """
    if expected == actual:
        return True

    e = str(expected).strip()
    a = str(actual).strip()

    if e == a:
        return True

    if e.lower() == a.lower():
        return True

    if e in ("", "-") and a in ("", "-"):
        return True

    try:
        if float(e) == float(a):
            return True
    except (ValueError, TypeError):
        pass

    return False
