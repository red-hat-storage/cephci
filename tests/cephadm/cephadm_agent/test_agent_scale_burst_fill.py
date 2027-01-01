"""
TC-B3 — Fill the cluster from the clients, then start steady 70/30 IO.

Client allocation (deterministic from the conf): within each zone, half the
clients run the RGW transport (S3 against the fastEC data pool via the zone's
rgw daemons) and half run NFS (each mounted on one of the zone's NFS cluster
exports). With nfs_clusters == 0 (RGW-only layouts) every client runs the
rgw transport, through the zone's haproxy endpoint when the conf carries
haproxy nodes.

Phases:

  1. prepare clients (nfs-utils / boto3 / ceph conf+keyring for the rados
     fallback), mount NFS exports, fetch the S3 user credentials
  2. fill: every client writes objects/files until the cluster reaches
     fill_target_raw_percent raw usage (~10% stored at EC 2+2 — the RGW
     share lands in the fastEC pool, the NFS share in the CephFS data pool)
  3. steady: flip all workers to the 70% read / 30% write mix (optionally
     with a steady_delete_ratio delete stream via the mode-file directive);
     they keep running (nohup, mode-file controlled) for the rest of the
     suite until TC-B4 stops them

resume=true (upgrade-path suite): the workers are already running in steady
mode from an earlier TC-B3 invocation; this case bumps each worker's fill
limit in place ("fill +<bytes>" mode-file directive — no restart, so the
object index and accumulated stats survive), waits for the new target
(usually the pre-upgrade percent + fill_delta_percent), then flips back to
steady (optionally with the delete stream enabled).
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict

from cephadm_agent.helpers import log
from cephadm_agent.utils.scale_burst_ops import (
    WORKER_DIR,
    TimingRecord,
    allocate_clients,
    nfs_mount_for_cluster,
    nfs_service_port,
    pool_size,
    raw_used_stats,
    read_worker_stats,
    rgw_endpoint_for_zone,
    run_burst_case,
    run_on_nodes,
    set_worker_mode,
    start_worker,
    utc_now,
    wait_for_nfs_serving,
    worker_alive,
    worker_failure_detail,
    worker_paths,
    write_remote_file,
)

from ceph.ceph import CommandFailed


def _rgw_user_keys(installer, scale, orch) -> Dict[str, str]:
    out, _ = orch.timed_orch(
        "radosgw-admin --format=json user info --uid={0}".format(scale["rgw_user_id"]),
        name="tcB3_rgw_user_info",
    )
    text = (out or "").strip()
    info = json.loads(text[text.find("{") :]) if "{" in text else {}
    user = info.get("keys", [{}])[0]
    return {
        "access_key": user.get("access_key", ""),
        "secret_key": user.get("secret_key", ""),
    }


_S3_PROBE_SCRIPT = """#!/usr/bin/env python3
\"\"\"Smoke-test the exact S3 path a TC-B3 client will use.\"\"\"
import json
import sys


def main():
    with open(sys.argv[1], "r", encoding="utf-8") as fh:
        cfg = json.load(fh)
    import boto3

    client = boto3.client(
        "s3",
        endpoint_url=cfg["endpoint"],
        aws_access_key_id=cfg["access_key"],
        aws_secret_access_key=cfg["secret_key"],
        region_name="us-east-1",
    )
    client.create_bucket(Bucket=cfg["bucket"])
    client.put_object(Bucket=cfg["bucket"], Key="probe-obj", Body=b"burst-s3-probe")
    client.list_objects_v2(Bucket=cfg["bucket"], MaxKeys=1)
    body = client.get_object(Bucket=cfg["bucket"], Key="probe-obj")["Body"].read()
    assert body == b"burst-s3-probe", body
    print("S3 OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
"""


def _smoke_test_s3(node, s3cfg: Dict[str, str]) -> None:
    """Fail fast when the S3 path this client will use is broken.

    TC-B2 only deploys the rgw service; nothing exercises the S3 data
    path until the fill workers run. In run 249/test5 all 15 s3 workers
    died instantly at init and the suite could only report "IO workers
    died during fill" without a reason. Probe create+put+list+get from
    the client itself so an endpoint/auth/placement problem fails prep
    with the real API error.
    """
    write_remote_file(node, "{0}/s3_probe.py".format(WORKER_DIR), _S3_PROBE_SCRIPT)
    write_remote_file(
        node, "{0}/s3_probe.json".format(WORKER_DIR), json.dumps(s3cfg, indent=2)
    )
    out, _ = node.exec_command(
        sudo=True,
        cmd="python3 {0}/s3_probe.py {0}/s3_probe.json 2>&1".format(WORKER_DIR),
        timeout=300,
        check_ec=False,
    )
    if "S3 OK" not in (out or ""):
        raise AssertionError(
            "s3 probe failed on {0}: {1}".format(
                node.hostname, (out or "").strip()[-1000:]
            )
        )


def _prepare_client(
    assignment: Dict[str, Any],
    scale: Dict[str, Any],
    s3_user: Dict[str, str],
    ceph_creds: Dict[str, str],
) -> Dict[str, Any]:
    """Install per-transport prerequisites; return the worker config."""
    node = assignment["node"]
    node.exec_command(
        sudo=True,
        cmd="mkdir -p {0} /mnt/agent_burst".format(WORKER_DIR),
    )
    base = {
        "mode": "fill",
        "mode_file": worker_paths(node)["mode"],
        "stats_file": worker_paths(node)["stats"],
        "read_ratio": float(scale["read_ratio"]),
        "object_size": int(scale["object_size"]),
        "fill_bytes_limit": assignment.get("fill_bytes_limit", 0),
        "stats_interval": 10,
        "index_cap": 20000,
    }
    # engine knobs (HRN-A1): pass-through only — absent keys keep the
    # worker's historical defaults, so the 249/591 suites are unchanged.
    # The engine-smoke suite variant sets these to exercise the new modes.
    # perf_ladder (with write_size) enables the deploy-time T9 pin
    # (check_transport_pinned refuses the rados fallback before any
    # worker starts); without the pass-through the knob could never fire.
    for key in (
        "concurrency",
        "shared_read_target",
        "shared_read_size",
        "access_skew_alpha",
        "list_prefix",
        "list_delimiter",
        "list_cap",
        "write_size",
        "perf_ladder",
    ):
        if scale.get(key) is not None:
            base[key] = scale[key]
    if assignment["transport"] == "rgw":
        if scale["rgw_transport"] == "s3":
            node.exec_command(
                sudo=True,
                cmd=(
                    "python3 -c 'import boto3' 2>/dev/null || "
                    "dnf install -y python3-boto3 >/dev/null 2>&1 || "
                    "pip3 install --user boto3 >/dev/null 2>&1 || true"
                ),
                timeout=900,
                check_ec=False,
            )
            can_boto, _ = node.exec_command(
                sudo=True, cmd="python3 -c 'import boto3' && echo ok", check_ec=False
            )
            transport = "s3" if "ok" in (can_boto or "") else "rados"
            if transport == "rados":
                log.warning(
                    "boto3 unavailable on {0}; rgw client falls back to the "
                    "rados transport".format(node.hostname)
                )
        else:
            transport = "rados"
        cfg = dict(base, transport=transport)
        if transport == "s3":
            cfg["s3"] = {
                "endpoint": assignment["endpoint"],
                "access_key": s3_user["access_key"],
                "secret_key": s3_user["secret_key"],
                "bucket": "burst-{0}".format(node.hostname),
            }
            _smoke_test_s3(node, cfg["s3"])
        else:
            for remote, content in ceph_creds.items():
                write_remote_file(node, remote, content)
            cfg["rados"] = {
                "pool": scale["rgw_data_pool"],
                "prefix": "{0}.".format(node.hostname),
            }
        return cfg

    # nfs transport
    node.exec_command(
        sudo=True,
        cmd="dnf install -y nfs-utils >/dev/null 2>&1 || true",
        timeout=900,
        check_ec=False,
    )
    # Three hardenings:
    # 1. The mount MUST pass the cluster's port: TC-B2 serves each NFS
    #    cluster on nfs_base_port+idx (only cluster 0 is on 2049), so a
    #    default-port mount hits a closed port and fails "Connection
    #    refused".
    # 2. Even after the serving gate, a daemon can be late to bind; use a
    #    short per-attempt mount timeout and retry a bounded number of
    #    times instead of failing the whole TC.
    # 3. Always (lazily) unmount and remount: a mount left over from an
    #    earlier run passes `mountpoint -q` but may point at an export that
    #    TC-B2 since deleted and recreated (new export id, possibly new
    #    address), leaving TC-B3's workers writing to a dead/stale export.
    mount = (
        "umount -l /mnt/agent_burst 2>/dev/null || true; "
        "timeout 60 mount -t nfs -o vers=4.1,port={0} {1}:{2} /mnt/agent_burst".format(
            assignment["nfs_port"],
            assignment["nfs_server"],
            assignment["nfs_pseudo"],
        )
    )
    mount_attempts, mount_retry_wait = 5, 15
    for attempt in range(1, mount_attempts + 1):
        try:
            node.exec_command(
                sudo=True,
                cmd=mount,
                timeout=120,
            )
            break
        except CommandFailed as exc:
            if attempt == mount_attempts:
                raise
            log.warning(
                "nfs mount on {0} failed (attempt {1}/{2}): {3}; retrying in {4}s".format(
                    node.hostname,
                    attempt,
                    mount_attempts,
                    exc,
                    mount_retry_wait,
                )
            )
            time.sleep(mount_retry_wait)
    return dict(
        base,
        transport="nfs",
        dir="/mnt/agent_burst/{0}".format(node.hostname),
    )


def _fetch_ceph_creds(installer) -> Dict[str, str]:
    """Read ceph.conf + admin keyring from the installer (rados fallback path)."""
    creds = {}
    for remote in ("/etc/ceph/ceph.conf", "/etc/ceph/ceph.client.admin.keyring"):
        content, _ = installer.exec_command(
            sudo=True, cmd="cat {0}".format(remote), check_ec=False
        )
        if content:
            creds[remote] = content
    return creds


def _failure_details(dead_assignments) -> str:
    """Per-node worker diagnostics for the failure message."""
    return "\n".join(
        "  {0}: {1}".format(a["node"].hostname, worker_failure_detail(a["node"]))
        for a in dead_assignments
    )


def execute_tc_b3(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    resume = bool(scale.get("resume", False))
    steady_delete_ratio = float(scale.get("steady_delete_ratio", 0.0))
    log.info(
        "=== TC-B3: client fill to {0}% raw + steady 70/30{1} IO ===".format(
            scale["fill_target_raw_percent"],
            (
                " + {0:.0%} delete".format(steady_delete_ratio)
                if steady_delete_ratio
                else ""
            ),
        )
    )

    assignments = allocate_clients(ceph_cluster, scale)
    rgw_clients = [a for a in assignments if a["transport"] == "rgw"]
    nfs_clients = [a for a in assignments if a["transport"] == "nfs"]
    log.info(
        "clients: {0} total -> {1} rgw / {2} nfs{3}".format(
            len(assignments),
            len(rgw_clients),
            len(nfs_clients),
            " (resume: fill delta on running workers)" if resume else "",
        )
    )
    if not rgw_clients or (int(scale["nfs_clusters"]) > 0 and not nfs_clients):
        raise AssertionError(
            "need at least one rgw client and, when nfs_clusters > 0, at "
            "least one nfs client (got {0}/{1})".format(
                len(rgw_clients), len(nfs_clients)
            )
        )

    # ---- fill shares (needed in both fresh and resume paths) ------------
    stats = raw_used_stats(installer, orch)
    target_used = stats["total_bytes"] * float(scale["fill_target_raw_percent"]) / 100.0
    delta = max(0.0, target_used - stats["used_bytes"])
    # raw multiplier: EC (k+m)/k for the rgw share, pool size for cephfs
    ec_factor = (int(scale["ec_k"]) + int(scale["ec_m"])) / float(scale["ec_k"])

    if resume:
        # ---- delta fill on the RUNNING workers (no restart) -------------
        # The upgrade-path suite fills again after the upgrade: restarting
        # workers would lose the object index (reads would miss until it
        # rebuilds), so bump each worker's fill limit in place via the
        # mode-file directive and let it keep accumulating.
        dead = [a for a in assignments if not worker_alive(a["node"])]
        if dead:
            raise AssertionError(
                "IO workers not running at fill resume: {0}\n{1}".format(
                    [a["node"].hostname for a in dead], _failure_details(dead)
                )
            )
        per_client_logical = (
            int((delta / len(assignments)) / ec_factor) if assignments else 0
        )
        log.info(
            "fill resume: raw {0:.2f}% used, target {1:.2f}% -> {2:.2f} GiB "
            "delta; per-client bump {3:.2f} GiB (logical)".format(
                stats["raw_used_percent"],
                float(scale["fill_target_raw_percent"]),
                delta / 1024**3,
                per_client_logical / 1024**3,
            )
        )
        if delta > 0:
            for assignment in assignments:
                set_worker_mode(
                    assignment["node"], "fill +{0}".format(per_client_logical)
                )
        else:
            log.warning(
                "cluster already at/above the {0}% fill target — skipping "
                "the fill wait".format(scale["fill_target_raw_percent"])
            )
    else:
        # ---- per-client endpoints / mounts --------------------------------
        for assignment in rgw_clients:
            endpoint = rgw_endpoint_for_zone(
                ceph_cluster, installer, orch, assignment["zone"], scale
            )
            if not endpoint:
                raise AssertionError(
                    "no rgw endpoint (haproxy or daemon) found for zone {0}".format(
                        assignment["zone"]
                    )
                )
            assignment["endpoint"] = endpoint
        for assignment in nfs_clients:
            mount = nfs_mount_for_cluster(
                ceph_cluster, installer, orch, assignment["nfs_service_id"]
            )
            if not mount:
                raise AssertionError(
                    "no running nfs daemon for {0}".format(assignment["nfs_service_id"])
                )
            assignment["nfs_server"], assignment["nfs_pseudo"] = mount
            assignment["nfs_port"] = nfs_service_port(
                scale, assignment["nfs_cluster_idx"]
            )

        # Gate: ganesha must accept connections before clients mount or run
        # any IO. orch ps "running" is a container-level signal only, and the
        # clients are the authoritative network path (they opened the mounts
        # in former runs), so probe each client's assigned server from that
        # client.
        gate_rec = TimingRecord(name="tcB3_nfs_serving_gate", started_at=utc_now())
        t_gate = time.time()
        elapsed = wait_for_nfs_serving(
            [
                (assignment["node"], assignment["nfs_server"], assignment["nfs_port"])
                for assignment in nfs_clients
            ],
            timeout=int(scale["service_timeout"]),
            poll=15,
        )
        gate_rec.finish(
            t_gate, elapsed_sec=round(elapsed, 1), nfs_clients=len(nfs_clients)
        )
        timings.append(gate_rec)

        per_client_raw = delta / len(assignments) if assignments else 0.0
        nfs_factor = (
            float(pool_size(installer, orch, "{0}_data".format(scale["fs_name"])))
            if nfs_clients
            else 1.0
        )
        for assignment in rgw_clients:
            assignment["fill_bytes_limit"] = int(per_client_raw / ec_factor)
        for assignment in nfs_clients:
            assignment["fill_bytes_limit"] = int(per_client_raw / nfs_factor)
        log.info(
            "fill target: raw {0:.1f}% -> {1:.2f} GiB delta; per-client shares "
            "rgw={2:.2f} GiB nfs={3:.2f} GiB (logical)".format(
                float(scale["fill_target_raw_percent"]),
                delta / 1024**3,
                rgw_clients[0]["fill_bytes_limit"] / 1024**3,
                nfs_clients[0]["fill_bytes_limit"] / 1024**3 if nfs_clients else 0.0,
            )
        )

    configs = {}
    if not resume:
        s3_user = _rgw_user_keys(installer, scale, orch)
        ceph_creds = _fetch_ceph_creds(installer)

        # ---- prepare + start workers (fill mode) -----------------------
        prep_rec = TimingRecord(name="tcB3_client_prep", started_at=utc_now())
        t_prep = time.time()
        for assignment, result in run_on_nodes(
            assignments,
            lambda a: _prepare_client(a, scale, s3_user, ceph_creds),
        ):
            if isinstance(result, Exception):
                raise AssertionError(
                    "client prep failed on {0}: {1}".format(
                        assignment["node"].hostname, result
                    )
                )
            configs[assignment["node"].hostname] = result
        prep_rec.finish(t_prep, clients=len(assignments))
        timings.append(prep_rec)

    start_rec = TimingRecord(name="tcB3_fill", started_at=utc_now())
    t_fill = time.time()
    if not resume:
        # parallel start (run 249/test5 took 32 minutes for 30 workers with
        # a serial loop) — start_worker is idempotent per node and the
        # workers stagger themselves via start_jitter_max
        for assignment, result in run_on_nodes(
            assignments,
            lambda a: start_worker(a["node"], configs[a["node"].hostname]),
        ):
            if isinstance(result, Exception):
                raise AssertionError(
                    "worker start failed on {0}: {1}".format(
                        assignment["node"].hostname, result
                    )
                )

    fill_target = float(scale["fill_target_raw_percent"])
    fill_timeout = float(scale["fill_timeout"])
    poll = float(scale["fill_poll_sec"])

    if not resume:
        # Give workers a moment to get through init, then fail fast with the
        # error a crashed init recorded in its stats file, instead of
        # discovering the deaths minutes later in the fill loop (run
        # 249/test5: all 15 s3 workers died instantly and the only signal was
        # "IO workers died during fill" with a bare node list).
        time.sleep(min(30.0, poll))
    dead = [a for a in assignments if not worker_alive(a["node"])]
    if dead:
        raise AssertionError(
            "IO workers died during startup: {0}\n{1}".format(
                [a["node"].hostname for a in dead], _failure_details(dead)
            )
        )

    t0 = time.time()
    pct = stats["raw_used_percent"]
    if resume and delta <= 0:
        log.warning("fill resume: no delta to fill — skipping the fill wait")
    else:
        while time.time() - t0 < fill_timeout:
            pct = raw_used_stats(installer, orch)["raw_used_percent"]
            alive = sum(1 for a in assignments if worker_alive(a["node"]))
            log.info(
                "fill progress: raw used {0:.2f}% (target {1:.2f}%), workers alive "
                "{2}/{3}".format(pct, fill_target, alive, len(assignments))
            )
            if pct >= fill_target:
                break
            if alive < len(assignments):
                dead = [a for a in assignments if not worker_alive(a["node"])]
                raise AssertionError(
                    "IO workers died during fill: {0}\n{1}".format(
                        [a["node"].hostname for a in dead], _failure_details(dead)
                    )
                )
            time.sleep(poll)
        else:
            raise AssertionError(
                "fill timed out after {0}s at {1:.2f}% raw (target {2:.2f}%)".format(
                    fill_timeout, pct, fill_target
                )
            )
    fill_stats = raw_used_stats(installer, orch)
    start_rec.finish(
        t_fill,
        raw_used_percent=round(fill_stats["raw_used_percent"], 2),
        target_percent=fill_target,
        resumed=resume,
    )
    timings.append(start_rec)

    # ---- flip every client to steady 70/30 (+ optional delete stream) ---
    steady_rec = TimingRecord(name="tcB3_steady_start", started_at=utc_now())
    t_steady = time.time()
    steady_line = (
        "steady delete={0}".format(steady_delete_ratio)
        if steady_delete_ratio
        else "steady"
    )
    for assignment in assignments:
        set_worker_mode(assignment["node"], steady_line)
    # confirm all workers report steady mode and are progressing
    deadline = time.time() + 300
    while time.time() < deadline:
        stats_list = [read_worker_stats(a["node"]) for a in assignments]
        steady = sum(1 for s in stats_list if s.get("mode") == "steady")
        log.info("steady workers: {0}/{1}".format(steady, len(assignments)))
        if steady >= len(assignments):
            break
        time.sleep(15)
    not_steady = [
        a for a in assignments if read_worker_stats(a["node"]).get("mode") != "steady"
    ]
    if not_steady:
        raise AssertionError(
            "workers not in steady mode: {0}\n{1}".format(
                [a["node"].hostname for a in not_steady], _failure_details(not_steady)
            )
        )
    steady_rec.finish(t_steady, clients=len(assignments))
    timings.append(steady_rec)

    log.info(
        "PASS TC-B3: raw used {0:.2f}% (target {1:.2f}%); {2} clients in "
        "steady {3:.0%} read / {4:.0%} write".format(
            fill_stats["raw_used_percent"],
            fill_target,
            len(assignments),
            float(scale["read_ratio"]),
            1 - float(scale["read_ratio"]),
        )
    )
    return {
        "raw_used_percent": round(fill_stats["raw_used_percent"], 2),
        "fill_target_raw_percent": fill_target,
        "clients_total": len(assignments),
        "clients_rgw": len(rgw_clients),
        "clients_nfs": len(nfs_clients),
        "read_ratio": float(scale["read_ratio"]),
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B3 fill + steady client IO (abort-on-fail in suite)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB3",
        execute=execute_tc_b3,
        watch_health=True,
        check_agent_down=False,
    )
