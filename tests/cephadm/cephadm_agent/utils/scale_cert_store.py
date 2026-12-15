"""
Cert-store (TLSObjectStore) state helpers for the cephadm agent upgrade path.

PR366 (ceph/ceph#366, upstream #73580) split the per-name cert_store
config-key entries — one entry holding every target of a name — into
per-target entries (`cert_store.target.<storage>.<obj_name>/<target>`),
because a single per-name entry outgrows
``mon_config_key_max_entry_size`` once a name has a few dozen targets
(e.g. a cephadm-signed agent cert per host — the 249/543-host fleets).
On the first mgr load after an upgrade, targets found in legacy per-name
entries are moved to entries of their own and the per-name entry is
rewritten without them (mgr log: "TLSObjectStore: Moved N target(s) of
<obj> to per-target entries").

The mgr module store is visible as `mgr/cephadm/<key>` entries in
`ceph config-key dump`, so these helpers parse one dump into a comparable
state dict and gate on it (PR366 scenarios):

  * A14 layout — every running-agent host has its own per-target cert +
    key entry, and no agent per-name entry still carries targets
  * A15 migration — pre-upgrade legacy per-name targets must have been
    moved: per-name entries drained, per-target entries present

Pure parsing/gating logic lives here (unit-tested); the cluster-facing
dump/snapshot/log-grep wrappers live here too so TC-U4 (pre-upgrade
snapshot) and TC-U4d (post-upgrade gates) stay thin.
"""

from __future__ import annotations

import json
from typing import Any, Dict, List, Optional, Set

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import write_remote_file
from cephadm_agent.utils.scale_helpers import utc_now

#: module-store entries appear under this config-key prefix
CONFIG_KEY_PREFIX = "mgr/cephadm/cert_store."
#: per-target entries: '<prefix>target.<storage>.<obj_name>/<target>'
TARGET_ENTRY_PREFIX = CONFIG_KEY_PREFIX + "target."

#: agent-scoped object names as they appear in store keys
#: ('<storage>.<obj_name>'): a cephadm-signed TLS pair per agent host
AGENT_CERT_OBJ = "cert.cephadm-signed_agent_cert"
AGENT_KEY_OBJ = "key.cephadm-signed_agent_key"
AGENT_OBJ_NAMES = (AGENT_CERT_OBJ, AGENT_KEY_OBJ)

#: snapshot handoff path on the installer (TC-U4 pre -> TC-U4d post)
CERT_STORE_SNAPSHOT_PATH = "/tmp/agent_burst_certstore_pre.json"

#: log line the umbrella mgr emits when it moves legacy targets
MIGRATION_LOG_PATTERN = "Moved"


def parse_cert_store_state(dump: Dict[str, Any]) -> Dict[str, Any]:
    """
    Pure: split a `ceph config-key dump` into legacy/per-target cert-store views.

    Returns a JSON-serializable dict::

        {
          "legacy": {obj: [target, ...]},          # targets still in per-name entries
          "legacy_undecodable": [obj, ...],        # per-name entries we could not parse
          "target": {obj: [target, ...]},          # per-target entry keys
          "malformed": [key, ...],                 # keys that parse as neither
        }

    ``obj`` keys carry the storage prefix ('cert.<name>' / 'key.<name>');
    targets are hostnames (or service ids).
    """
    legacy: Dict[str, Set[str]] = {}
    undecodable: List[str] = []
    target: Dict[str, Set[str]] = {}
    malformed: List[str] = []
    for key, val in (dump or {}).items():
        k = str(key)
        if not k.startswith(CONFIG_KEY_PREFIX):
            continue
        if k.startswith(TARGET_ENTRY_PREFIX):
            rest = k[len(TARGET_ENTRY_PREFIX) :]
            obj, sep, tgt = rest.rpartition("/")
            if not (obj and sep and tgt):
                malformed.append(k)
                continue
            target.setdefault(obj, set()).add(tgt)
        else:
            rest = k[len(CONFIG_KEY_PREFIX) :]
            if "/" in rest:  # not '<storage>.<obj>'
                malformed.append(k)
                continue
            payload: Any = None
            try:
                payload = json.loads(val) if isinstance(val, str) else val
            except ValueError:
                payload = None
            if isinstance(payload, dict):
                legacy.setdefault(rest, set()).update(str(t) for t in payload)
            else:
                undecodable.append(rest)
    return {
        "legacy": {name: sorted(t) for name, t in legacy.items()},
        "legacy_undecodable": sorted(undecodable),
        "target": {name: sorted(t) for name, t in target.items()},
        "malformed": sorted(malformed),
    }


def agent_store_objs(state: Dict[str, Any]) -> Dict[str, List[str]]:
    """The agent-scoped slice of a parsed state (per-name + per-target)."""
    return {
        "legacy": {
            name: state.get("legacy", {}).get(name, [])
            for name in AGENT_OBJ_NAMES
            if name in state.get("legacy", {})
        },
        "target": {
            name: state.get("target", {}).get(name, [])
            for name in AGENT_OBJ_NAMES
            if name in state.get("target", {})
        },
    }


def assert_agent_cert_store_layout(
    state: Dict[str, Any],
    agent_hosts: List[str],
    *,
    obj_names: "Optional[tuple]" = None,
) -> Dict[str, Any]:
    """
    Gate A14 (fresh-deploy layout): every running-agent host has its own
    per-target cert + key entry, and no agent per-name entry still carries
    targets (post-migration the per-name entries are empty tombstones).

    Returns the agent-scoped slice for the report; raises AssertionError on
    any violation.
    """
    names = obj_names or AGENT_OBJ_NAMES
    missing: Dict[str, List[str]] = {}
    for name in names:
        absent = sorted(set(agent_hosts) - set(state.get("target", {}).get(name, [])))
        if absent:
            missing[name] = absent
    leftovers = {
        name: state.get("legacy", {}).get(name, [])
        for name in names
        if state.get("legacy", {}).get(name)
    }
    problems = []
    if missing:
        problems.append(
            "running-agent hosts without a per-target entry: {0}".format(missing)
        )
    if leftovers:
        problems.append(
            "agent per-name entries still carrying targets (migration incomplete "
            "or pre-PR366 layout): {0}".format(leftovers)
        )
    if problems:
        raise AssertionError(
            "cert_store A14 layout gate failed: {0} (agent slice: {1})".format(
                "; ".join(problems), agent_store_objs(state)
            )
        )
    return agent_store_objs(state)


def cert_store_migration_delta(
    pre: Dict[str, Any], post: Dict[str, Any], *, obj_names: "Optional[tuple]" = None
) -> Dict[str, Any]:
    """
    Pure: which legacy agent targets moved between two parsed states.

    A target "moved" when it was in a pre-upgrade per-name entry and is now
    only in per-target entries. ``still_legacy`` targets mean the migration
    did not run (or was partial) — the A15 gate fails on those.
    """
    names = obj_names or AGENT_OBJ_NAMES
    moved: Dict[str, List[str]] = {}
    still_legacy: Dict[str, List[str]] = {}
    lost: Dict[str, List[str]] = {}
    for name in names:
        pre_legacy = set(pre.get("legacy", {}).get(name, []))
        post_legacy = set(post.get("legacy", {}).get(name, []))
        post_target = set(post.get("target", {}).get(name, []))
        moved[name] = sorted(pre_legacy - post_legacy)
        still_legacy[name] = sorted(post_legacy)
        # a pre-upgrade target that is neither per-name nor per-target anymore
        lost[name] = sorted(pre_legacy - post_legacy - post_target)
    return {
        "moved": moved,
        "still_legacy": {k: v for k, v in still_legacy.items() if v},
        "lost": {k: v for k, v in lost.items() if v},
    }


def assert_cert_store_migration(
    pre: Dict[str, Any], post: Dict[str, Any], *, obj_names: "Optional[tuple]" = None
) -> Dict[str, Any]:
    """
    Gate A15 (upgrade migration): every pre-upgrade legacy agent target must
    have been moved to a per-target entry on the first post-upgrade mgr
    load. Returns the migration delta for the report.
    """
    delta = cert_store_migration_delta(pre, post, obj_names=obj_names)
    problems = []
    if delta["still_legacy"]:
        problems.append(
            "legacy per-name entries still carry targets post-upgrade: "
            "{0}".format(delta["still_legacy"])
        )
    if delta["lost"]:
        problems.append(
            "pre-upgrade targets vanished entirely (neither per-name nor "
            "per-target): {0}".format(delta["lost"])
        )
    if problems:
        raise AssertionError(
            "cert_store A15 migration gate failed: {0} (delta: {1})".format(
                "; ".join(problems), delta
            )
        )
    n_moved = sum(len(v) for v in delta["moved"].values())
    log.info("cert_store migration: moved {0} agent target(s)".format(n_moved))
    return delta


# ---------------------------------------------------------------------------
# cluster-facing wrappers (timed through the OrchestrationTimer)
# ---------------------------------------------------------------------------


def dump_cert_store_state(installer, orch, timeout: float = 600.0) -> Dict[str, Any]:
    """Parse the cluster's current cert_store state from a config-key dump."""
    out, _ = orch.timed_orch(
        "ceph config-key dump -f json", name="config_key_dump", timeout=timeout
    )
    dump = json.loads(out) if out.strip() else {}
    return parse_cert_store_state(dump)


def write_cert_store_snapshot(
    installer, orch, *, remote_path: str = CERT_STORE_SNAPSHOT_PATH
) -> Dict[str, Any]:
    """Persist the current state as the pre-upgrade snapshot on the installer.

    Always writes the file (even when no cert_store entries exist) so the
    post-upgrade case can distinguish "no pre-upgrade agent state" from
    "snapshot missing".
    """
    state = dump_cert_store_state(installer, orch)
    payload = {
        "ts": utc_now(),
        "cert_store": state,
        "note": "written by TC-U4 (pre-upgrade, best-effort agent enable)",
    }
    write_remote_file(installer, remote_path, json.dumps(payload, indent=2))
    per_name_counts = {k: len(v) for k, v in state.get("legacy", {}).items() if v}
    log.info(
        "cert_store pre-upgrade snapshot written to {0} (per-name entries "
        "with targets: {1})".format(remote_path, per_name_counts)
    )
    return state


def load_cert_store_snapshot(
    installer, *, remote_path: str = CERT_STORE_SNAPSHOT_PATH
) -> Optional[Dict[str, Any]]:
    """Read the pre-upgrade snapshot; None when TC-U4 never wrote one."""
    out, _ = installer.exec_command(
        sudo=True,
        cmd="cat {0}".format(remote_path),
        check_ec=False,
    )
    if not (out or "").strip():
        return None
    try:
        return json.loads(out)
    except ValueError as exc:
        log.warning(
            "cert_store snapshot {0} unreadable ({1}) — treating as absent".format(
                remote_path, exc
            )
        )
        return None


def grep_mgr_log_for_migration(
    node, *, log_glob: str = "/var/log/ceph/ceph-mgr*.log"
) -> List[str]:
    """
    Best-effort: 'Moved N target(s)' lines from the ceph-mgr logs on a node.

    The migration runs on the first mgr module load after the upgrade, so
    the line can predate this case (and the log may have rotated) — callers
    must treat an empty result as soft evidence only.
    """
    out, _ = node.exec_command(
        sudo=True,
        cmd="grep -h '{0}.*target(s)' {1} 2>/dev/null | sort -u".format(
            MIGRATION_LOG_PATTERN, log_glob
        ),
        check_ec=False,
    )
    return [line for line in (out or "").splitlines() if line.strip()]
