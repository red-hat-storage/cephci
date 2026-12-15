"""
TC-U4d — cert_store per-target layout (PR366 A14) + legacy migration gate (A15).

Runs post-upgrade in the staged (upgrade-path) suite, after TC-U4b brought
the agent fleet up on the umbrella build:

  * A14 layout gate — every running-agent host must have its own
    `cert_store.target.*` cert + key entry, and no agent per-name entry may
    still carry targets (post-migration the per-name entries are empty
    tombstones).
  * A15 migration gate — when TC-U4 (pre-upgrade) recorded legacy per-name
    entries with targets on the baseline build, the first umbrella mgr load
    must have moved them to per-target entries (per-name drained, nothing
    lost). The mgr log line "TLSObjectStore: Moved N target(s) ..." is
    best-effort evidence — it can predate this case or have rotated away.
    Without pre-upgrade agent state (baseline agents off), the migration
    path is N/A on this run and only the A14 layout is gated.
  * `ceph cephadm cert_store_cert_ls` probe (best effort; the CLI surface
    varies by build) and the per-name entry sizes are reported for the
    TC9-style 64 KiB size concern.

The "remove host → its target entry gone" cleanup criterion of A14 stays
with the scale-N host removal cycle (coverage-gap to-do 15).
"""

from __future__ import annotations

import json
import time

from cephadm_agent.helpers import get_node_for_host, log, shell
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    run_burst_case,
    running_agent_hostnames,
    utc_now,
)
from cephadm_agent.utils.scale_cert_store import (
    AGENT_OBJ_NAMES,
    assert_agent_cert_store_layout,
    assert_cert_store_migration,
    dump_cert_store_state,
    grep_mgr_log_for_migration,
    load_cert_store_snapshot,
)
from cephadm_agent.utils.scale_helpers import get_active_mgr_hostname


def _probe_cert_store_ls(installer) -> dict:
    """Best-effort `ceph cephadm cert_store_cert_ls` probe (A14: works)."""
    for cmd in (
        "ceph cephadm cert_store_cert_ls",
        "ceph cephadm cert-store-cert-ls",
        "ceph cephadm cert_store_cert_ls --include_cephadm_signed true",
    ):
        try:
            out, _ = shell(installer, "{0} -f json 2>&1".format(cmd))
            text = (out or "").strip()
            if (
                text
                and "invalid command" not in text.lower()
                and (text.startswith("{") or text.startswith("["))
            ):
                return {"command": cmd, "ok": True, "output": text[:2000]}
        except Exception:
            continue
    return {"command": "cert_store_cert_ls", "ok": False}


def _per_name_entry_sizes(installer, orch) -> dict:
    """Byte sizes of the agent per-name entries (TC9-style 64 KiB concern)."""
    sizes = {}
    try:
        out, _ = orch.timed_orch(
            "ceph config-key dump -f json", name="config_key_dump_sizes", timeout=600
        )
        dump = json.loads(out) if out.strip() else {}
        for key, val in dump.items():
            k = str(key)
            for obj in AGENT_OBJ_NAMES:
                if k.endswith("cert_store.{0}".format(obj)):
                    sizes[obj] = (
                        len(val) if isinstance(val, str) else len(json.dumps(val))
                    )
    except Exception as exc:
        log.warning("per-name entry size probe failed: {0}".format(exc))
    return sizes


def execute_cert_store(
    ceph_cluster, installer, scale, timings, monitor, orch, agent_stats
):
    log.info("=== TC-U4d: cert_store per-target layout + migration gates ===")
    agents = running_agent_hostnames(installer)
    assert agents, "no running agents — TC-U4d must run after TC-U4b"

    rec = TimingRecord(name="tcU4d_cert_store", started_at=utc_now())
    t0 = time.time()

    post = dump_cert_store_state(installer, orch)
    log.info(
        "cert_store state: per-name-with-targets={0} per-target-objects={1} "
        "malformed={2}".format(
            {k: len(v) for k, v in post.get("legacy", {}).items() if v},
            {k: len(v) for k, v in post.get("target", {}).items()},
            post.get("malformed"),
        )
    )

    # ---- A14: per-target layout ---------------------------------------
    layout = assert_agent_cert_store_layout(post, sorted(agents))
    log.info(
        "A14 layout gate passed: per-target agent cert/key entries for all "
        "{0} running agent(s)".format(len(agents))
    )

    # ---- A15: legacy -> per-target migration ---------------------------
    pre_snapshot = load_cert_store_snapshot(installer)
    migration = {"applicable": False}
    if pre_snapshot and pre_snapshot.get("cert_store"):
        pre_state = pre_snapshot["cert_store"]
        pre_legacy = {
            name: pre_state.get("legacy", {}).get(name, [])
            for name in AGENT_OBJ_NAMES
            if pre_state.get("legacy", {}).get(name)
        }
        if pre_legacy:
            migration["applicable"] = True
            migration["snapshot_ts"] = pre_snapshot.get("ts")
            migration["pre_legacy_targets"] = pre_legacy
            migration["delta"] = assert_cert_store_migration(pre_state, post)
            # best-effort log evidence (may have rotated since the upgrade)
            mgr_host = get_active_mgr_hostname(installer)
            node = get_node_for_host(ceph_cluster, mgr_host) if mgr_host else None
            if node is not None:
                migration["mgr_log_lines"] = grep_mgr_log_for_migration(node)
                if migration["mgr_log_lines"]:
                    log.info(
                        "A15 mgr log evidence: {0}".format(migration["mgr_log_lines"])
                    )
                else:
                    log.warning(
                        "A15: no 'Moved N target(s)' line found in the active "
                        "mgr log — the migration may predate the current log "
                        "(store-state transition was gated and passed)"
                    )
        else:
            log.info(
                "A15: pre-upgrade snapshot has no agent per-name targets "
                "(snapshot ts={0}) — migration path N/A on this run".format(
                    pre_snapshot.get("ts")
                )
            )
    else:
        log.info(
            "A15: no pre-upgrade cert_store snapshot (baseline agents off) — "
            "migration path N/A on this run; A14 fresh-deploy layout gated"
        )

    # ---- diagnostics (report-only) ------------------------------------
    cli_probe = _probe_cert_store_ls(installer)
    per_name_sizes = _per_name_entry_sizes(installer, orch)
    if per_name_sizes:
        log.info(
            "agent per-name entry sizes (mon 64 KiB limit concern): {0}".format(
                per_name_sizes
            )
        )

    rec.finish(
        t0,
        agents=len(agents),
        target_entries={k: len(v) for k, v in post.get("target", {}).items()},
        migration_applicable=migration["applicable"],
    )
    timings.append(rec)
    log.info("PASS TC-U4d: cert_store layout/migration gates")
    return {
        "agents": len(agents),
        "layout": layout,
        "migration": migration,
        "cert_store_ls_probe": cli_probe,
        "per_name_entry_sizes": per_name_sizes,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-U4d cert_store gates (agents are up; agent-down enforced)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcU4d",
        execute=execute_cert_store,
        watch_health=True,
        check_agent_down=True,
    )
