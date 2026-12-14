"""
TC-B2 — Protocol services on the burst-deployed cluster (249/414 nodes).

Deploys and validates the required services on top of TC-B1:

  * MDS   — one CephFS with mds_count daemons on the mds-labelled hosts,
            max_mds = mds_count / 2 and allow_standby_replay so exactly half
            the daemons are up:active and the other half up:standby-replay.
  * RGW   — one realm/zonegroup/zone whose default placement writes bucket
            data into an erasure-coded 2+2 pool with fast_read (fastEC);
            rgw_count daemons on the rgw-labelled hosts; one S3 user for the
            client IO (TC-B3).
  * NFS   — nfs_clusters (default 5) Ganesha clusters, each single daemon
            pinned to one zone (round-robin across zone-1/2/3), each
            exporting its own CephFS subvolume.

Every orch/radosgw-admin operation is timed via the OrchestrationTimer.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, List

from cephadm_agent.helpers import get_node_for_host, log
from cephadm_agent.utils.scale_burst_ops import (
    TimingRecord,
    nfs_cluster_zone,
    nodes_with_role,
    run_burst_case,
    running_daemons,
    utc_now,
    wait_for_mds_split,
    wait_for_nfs_serving,
    wait_for_service,
    write_remote_file,
    zone_of,
)


def _rgw_admin(installer, orch, args: str, name: str) -> Dict[str, Any]:
    """Run radosgw-admin inside cephadm shell; parse its JSON output."""
    out, _ = orch.timed_orch("radosgw-admin --format=json {0}".format(args), name=name)
    text = (out or "").strip()
    # tolerate leading non-JSON noise lines
    start = text.find("{")
    return json.loads(text[start:]) if start >= 0 else {}


def _svc_spec(
    service_type: str, service_id: str, placement: str, spec_lines: List[str]
) -> str:
    spec = "spec:\n{0}".format("".join(spec_lines)) if spec_lines else ""
    return (
        "service_type: {0}\n" "service_id: {1}\n" "placement:\n" "  {2}\n" "{3}"
    ).format(service_type, service_id, placement, spec)


def _apply_spec(installer, orch, remote: str, content: str, name: str) -> None:
    write_remote_file(installer, remote, content)
    # timed_exec: the command already carries its own `cephadm shell` prefix
    # (the --mount option must precede the first `--`).
    orch.timed_exec(
        "cephadm shell --mount {0}:{0} -- ceph orch apply -i {0}".format(remote),
        name=name,
    )


def _deploy_cephfs_mds(ceph_cluster, installer, scale, timings, orch) -> None:
    mds_count = int(scale["mds_count"])
    if mds_count <= 0:
        log.info("mds_count == 0: skipping CephFS/MDS deployment (RGW-only layout)")
        return
    fs_name = scale["fs_name"]
    max_active = int(scale["mds_max_active"])

    rec = TimingRecord(name="tcB2_mds_deploy", started_at=utc_now())
    t0 = time.time()

    for pool in ("{0}_metadata".format(fs_name), "{0}_data".format(fs_name)):
        try:
            orch.timed_orch(
                "ceph osd pool create {0} 64".format(pool),
                name="tcB2_pool_create_{0}".format(pool),
            )
        except Exception as exc:
            log.info("pool {0} exists or create deferred: {1}".format(pool, exc))
    try:
        orch.timed_orch(
            "ceph fs new {0} {0}_metadata {0}_data".format(fs_name),
            name="tcB2_fs_new",
        )
    except Exception as exc:
        log.info("fs {0} exists or create deferred: {1}".format(fs_name, exc))

    _apply_spec(
        installer,
        orch,
        "/tmp/agent_burst_mds.yaml",
        _svc_spec("mds", fs_name, "label: mds", []),
        "tcB2_apply_mds_spec",
    )
    mds_svc = wait_for_service(
        installer, orch, "mds.{0}".format(fs_name), mds_count, scale["service_timeout"]
    )
    timings.append(mds_svc)

    # half active / half standby-replay
    orch.timed_orch(
        "ceph fs set {0} max_mds {1}".format(fs_name, max_active),
        name="tcB2_fs_set_max_mds",
    )
    orch.timed_orch(
        "ceph fs set {0} allow_standby_replay true".format(fs_name),
        name="tcB2_fs_set_standby_replay",
    )
    split = wait_for_mds_split(
        installer,
        orch,
        fs_name,
        active=max_active,
        standby_replay=mds_count - max_active,
        timeout=scale["mds_state_timeout"],
    )
    timings.append(split)
    rec.finish(
        t0,
        mds_count=mds_count,
        max_active=max_active,
        split_sec=split.seconds,
    )
    timings.append(rec)


def _deploy_rgw_fastec(ceph_cluster, installer, scale, timings, orch) -> None:
    rgw_count = int(scale["rgw_count"])
    realm = scale["rgw_realm"]
    zonegroup = scale["rgw_zonegroup"]
    zone = scale["rgw_zone"]
    data_pool = scale["rgw_data_pool"]
    index_pool = scale["rgw_index_pool"]
    non_ec_pool = scale["rgw_non_ec_pool"]
    profile = scale["ec_profile"]
    k, m = int(scale["ec_k"]), int(scale["ec_m"])
    port = int(scale["rgw_port"])

    rec = TimingRecord(name="tcB2_rgw_fastec_deploy", started_at=utc_now())
    t0 = time.time()

    # pools: EC 2+2 data pool (fast_read) + replicated index/non-ec pools
    orch.timed_orch(
        "ceph osd erasure-code-profile set {0} k={1} m={2}".format(profile, k, m),
        name="tcB2_ec_profile_set",
    )
    orch.timed_orch(
        "ceph osd pool create {0} 64 64 erasure {1}".format(data_pool, profile),
        name="tcB2_create_ec_data_pool",
    )
    orch.timed_orch(
        "ceph osd pool set {0} fast_read 1".format(data_pool),
        name="tcB2_set_fast_read",
    )
    for pool in (index_pool, non_ec_pool):
        try:
            orch.timed_orch(
                "ceph osd pool create {0} 64".format(pool),
                name="tcB2_create_pool_{0}".format(pool),
            )
        except Exception as exc:
            log.info("pool {0} exists or create deferred: {1}".format(pool, exc))

    # cephadm deploys rgw daemons with cephx caps restricted to pools
    # tagged with the 'rgw' application ('osd profile rgw', formerly
    # 'allow rwx tag rgw *=*'). RGW tags the pools it creates itself, but
    # these placement pools are pre-created above and would stay untagged
    # -- every S3 op into an untagged pool then fails at the OSD with a
    # bare -EACCES that RGW surfaces as 403 'AccessDenied' with an empty
    # message (run 249/test5+test6: all 15 s3 clients died on
    # CreateBucket). Enable the tag explicitly; idempotent per pool.
    for pool in (data_pool, index_pool, non_ec_pool):
        try:
            orch.timed_orch(
                "ceph osd pool application enable {0} rgw".format(pool),
                name="tcB2_pool_app_enable_{0}".format(pool),
            )
        except Exception as exc:
            log.info("app enable on {0} deferred: {1}".format(pool, exc))

    # realm/zonegroup/zone with the EC pool as default placement data pool
    try:
        _rgw_admin(
            installer,
            orch,
            "realm create --rgw-realm={0} --default".format(realm),
            "tcB2_realm_create",
        )
    except Exception as exc:
        log.info("realm {0} exists or create deferred: {1}".format(realm, exc))
    try:
        _rgw_admin(
            installer,
            orch,
            "zonegroup create --rgw-zonegroup={0} --rgw-realm={1} --endpoints=http://127.0.0.1:{2} --master".format(
                zonegroup, realm, port
            ),
            "tcB2_zonegroup_create",
        )
    except Exception as exc:
        log.info("zonegroup {0} exists or create deferred: {1}".format(zonegroup, exc))
    try:
        _rgw_admin(
            installer,
            orch,
            "zone create --rgw-zone={0} --rgw-zonegroup={1} --rgw-realm={2} "
            "--endpoints=http://127.0.0.1:{3} --master".format(
                zone, zonegroup, realm, port
            ),
            "tcB2_zone_create",
        )
    except Exception as exc:
        log.info("zone {0} exists or create deferred: {1}".format(zone, exc))

    zone_info = _rgw_admin(
        installer, orch, "zone get --rgw-zone={0}".format(zone), "tcB2_zone_get"
    )
    placements = zone_info.get("placement_pools") or []
    placement_id = placements[0]["key"] if placements else "default-placement"
    orch.timed_orch(
        "radosgw-admin zone placement modify --rgw-zone={0} --placement-id={1} "
        "--data-pool={2} --index-pool={3} --data-extra-pool={4}".format(
            zone, placement_id, data_pool, index_pool, non_ec_pool
        ),
        name="tcB2_zone_placement_modify",
    )
    orch.timed_orch("radosgw-admin period update --commit", name="tcB2_period_update")

    # rgw service across the rgw-labelled hosts
    _apply_spec(
        installer,
        orch,
        "/tmp/agent_burst_rgw.yaml",
        _svc_spec(
            "rgw",
            scale["rgw_service_id"],
            "label: rgw",
            [
                "  rgw_realm: {0}\n".format(realm),
                "  rgw_zonegroup: {0}\n".format(zonegroup),
                "  rgw_zone: {0}\n".format(zone),
                "  rgw_frontend_port: {0}\n".format(port),
            ],
        ),
        "tcB2_apply_rgw_spec",
    )
    rgw_svc = wait_for_service(
        installer,
        orch,
        "rgw.{0}".format(scale["rgw_service_id"]),
        rgw_count,
        scale["service_timeout"],
    )
    timings.append(rgw_svc)

    # S3 user for the client IO (TC-B3 reads the keys back with user info)
    try:
        _rgw_admin(
            installer,
            orch,
            "user create --uid={0} --display-name=agent-burst-scale".format(
                scale["rgw_user_id"]
            ),
            "tcB2_rgw_user_create",
        )
    except Exception as exc:
        log.info("rgw user exists or create deferred: {0}".format(exc))

    # ---- validation: placement points at the fastEC pool ---------------
    zone_info = _rgw_admin(
        installer, orch, "zone get --rgw-zone={0}".format(zone), "tcB2_zone_get_verify"
    )
    data_pool_ok = False
    for placement in zone_info.get("placement_pools") or []:
        if placement.get("key") == placement_id:
            val = placement.get("val") or {}
            # Newer releases keep data_pool under the STANDARD storage class.
            # When that layout is present it is authoritative -- a stale
            # top-level data_pool must not short-circuit the check.
            storage_classes = val.get("storage_classes") or {}
            if storage_classes:
                standard = storage_classes.get("STANDARD") or {}
                data_pool_ok = standard.get("data_pool") == data_pool
            else:
                data_pool_ok = val.get("data_pool") == data_pool
    if not data_pool_ok:
        raise AssertionError(
            "rgw zone placement does not use data pool {0}: {1}".format(
                data_pool, zone_info.get("placement_pools")
            )
        )
    prof_out, _ = orch.timed_orch(
        "ceph osd erasure-code-profile get {0}".format(profile),
        name="tcB2_ec_profile_get",
    )
    if "k={0}".format(k) not in prof_out or "m={0}".format(m) not in prof_out:
        raise AssertionError(
            "ec profile {0} is not k={1} m={2}: {3}".format(profile, k, m, prof_out)
        )
    fast_out, _ = orch.timed_orch(
        "ceph osd pool get {0} fast_read".format(data_pool),
        name="tcB2_pool_get_fast_read",
    )
    # Plain-format output varies by release: newer Ceph reports the boolean
    # as "fast_read: 1" while older releases print "fast_read: true".
    fast_val = fast_out.strip().rsplit(":", 1)[-1].strip().lower()
    if fast_val not in ("true", "1"):
        raise AssertionError(
            "fast_read not enabled on {0}: {1}".format(data_pool, fast_out)
        )

    # A placement pool without the 'rgw' application tag is invisible to
    # the deployed daemons (their cephx caps are restricted to rgw-tagged
    # pools), and the first S3 op into it fails as an opaque 403
    # 'AccessDenied' -- gate on it here so the failure lands in TC-B2
    # with a message, not in TC-B3 client prep.
    for pool in (data_pool, index_pool, non_ec_pool):
        app_out, _ = orch.timed_orch(
            "ceph osd pool application get {0} -f json".format(pool),
            name="tcB2_pool_app_get_{0}".format(pool),
        )
        text = (app_out or "").strip()
        apps = json.loads(text[text.find("{") :]) if "{" in text else {}
        if "rgw" not in apps:
            raise AssertionError(
                "application 'rgw' not enabled on pool {0} (enabled: {1}); "
                "rgw daemons have tag-restricted caps and cannot access "
                "untagged pools".format(pool, list(apps)),
            )

    rec.finish(
        t0,
        rgw_count=rgw_count,
        data_pool=data_pool,
        ec_profile="{0} (k={1},m={2},fast_read)".format(profile, k, m),
        placement_id=placement_id,
    )
    timings.append(rec)


def _deploy_nfs_clusters(
    ceph_cluster, installer, scale, timings, orch
) -> List[Dict[str, Any]]:
    """NFS clusters, each daemon pinned to one zone (round-robin).

    Returns [] without touching the cluster when nfs_clusters == 0
    (RGW-only layouts carry no mds/nfs tier at all).
    """
    nfs_count = int(scale["nfs_clusters"])
    if nfs_count <= 0:
        log.info("nfs_clusters == 0: skipping NFS deployment (RGW-only layout)")
        return []
    fs_name = scale["fs_name"]
    group = scale["nfs_subvol_group"]
    base_port = int(scale["nfs_base_port"])
    mon_port = int(scale["nfs_monitoring_base_port"])

    # .nfs pool (normally created by the nfs mgr module; pre-create tolerantly)
    try:
        orch.timed_orch("ceph osd pool create .nfs 32", name="tcB2_nfs_pool")
    except Exception as exc:
        log.info(".nfs pool exists or create deferred: {0}".format(exc))
    try:
        orch.timed_orch(
            "ceph fs subvolumegroup create {0} {1}".format(fs_name, group),
            name="tcB2_subvolumegroup_create",
        )
    except Exception as exc:
        log.info("subvolumegroup exists or create deferred: {0}".format(exc))

    # pick one mds+nfs host per zone to pin each cluster's daemon
    nfs_hosts_by_zone: Dict[str, List[str]] = {}
    for node in nodes_with_role(ceph_cluster, "nfs"):
        nfs_hosts_by_zone.setdefault(zone_of(node), []).append(node.hostname)

    clusters = []
    rec = TimingRecord(name="tcB2_nfs_deploy", started_at=utc_now())
    t0 = time.time()
    for idx in range(nfs_count):
        service_id = "{0}{1}".format(scale["nfs_service_prefix"], idx)
        zone = nfs_cluster_zone(scale, idx)
        hosts = sorted(nfs_hosts_by_zone.get(zone) or [])
        if not hosts:
            hosts = sorted(sum(nfs_hosts_by_zone.values(), []))
        host = hosts[idx % len(hosts)]
        clusters.append(
            {
                "service_id": service_id,
                "zone": zone,
                "host": host,
                "index": idx,
                "port": base_port + idx,
            }
        )

        _apply_spec(
            installer,
            orch,
            "/tmp/agent_burst_nfs_{0}.yaml".format(idx),
            _svc_spec(
                "nfs",
                service_id,
                "hosts:\n    - {0}".format(host),
                [
                    "  port: {0}\n".format(base_port + idx),
                    "  monitoring_port: {0}\n".format(mon_port + idx),
                ],
            ),
            "tcB2_apply_nfs_spec_{0}".format(idx),
        )
        wait_for_service(
            installer, orch, "nfs.{0}".format(service_id), 1, scale["service_timeout"]
        )

        # export a dedicated subvolume through this cluster
        subvol = service_id
        try:
            orch.timed_orch(
                "ceph fs subvolume create {0} {1} --group_name {2}".format(
                    fs_name, subvol, group
                ),
                name="tcB2_subvolume_create_{0}".format(idx),
            )
        except Exception as exc:
            log.info("subvolume {0} exists or deferred: {1}".format(subvol, exc))
        path_out, _ = orch.timed_orch(
            "ceph fs subvolume getpath {0} {1} --group_name {2}".format(
                fs_name, subvol, group
            ),
            name="tcB2_subvolume_getpath_{0}".format(idx),
        )
        path = (path_out or "").strip().splitlines()[-1] if path_out else "/"
        # drop a stale export from an earlier run of this suite: otherwise
        # the create below fails with "export exists" (both syntaxes) and
        # the old export — possibly with wrong squash settings — keeps
        # serving TC-B3.
        try:
            orch.timed_orch(
                "ceph nfs export delete {0} /{1}".format(service_id, service_id),
                name="tcB2_nfs_export_delete_{0}".format(idx),
            )
        except Exception as exc:
            log.info("no stale export /{0} to delete: {1}".format(service_id, exc))
        try:
            # Pin no_root_squash: newer releases default `ceph nfs export
            # create` to root_squash, which maps the root-run TC-B3 IO
            # workers to the anonymous user — their first mkdir inside the
            # export then fails with EACCES ("Permission denied:
            # '/mnt/agent_burst/<node>'") and the whole TC fails.
            orch.timed_orch(
                "ceph nfs export create cephfs {0} /{1} {2} --path={3}"
                " --squash no_root_squash".format(
                    service_id, service_id, fs_name, path
                ),
                name="tcB2_nfs_export_create_{0}".format(idx),
            )
            # --squash can be accepted yet not honored; fail TC-B2 right
            # here instead of TC-B3's clients an hour later.
            ls_out, _ = orch.timed_orch(
                "ceph nfs export ls {0} --detailed -f json".format(service_id),
                name="tcB2_nfs_export_verify_{0}".format(idx),
            )
            exports = json.loads(ls_out) if (ls_out or "").strip() else []
            squash = next(
                (
                    e.get("squash")
                    for e in exports
                    if e.get("pseudo") == "/{0}".format(service_id)
                ),
                None,
            )
            if squash is not None and squash != "no_root_squash":
                raise AssertionError(
                    "export /{0} has squash={1} (expected no_root_squash): "
                    "root client IO in TC-B3 would fail with EACCES".format(
                        service_id, squash
                    )
                )
        except AssertionError:
            raise
        except Exception:
            # older releases use: nfs export create <fs> <cluster> <pseudo>
            # (they have no --squash flag and already default to
            # no_root_squash, so the bare form is correct there)
            orch.timed_orch(
                "ceph nfs export create {0} {1} /{2} --path={3}".format(
                    fs_name, service_id, service_id, path
                ),
                name="tcB2_nfs_export_create_{0}".format(idx),
            )
        log.info(
            "NFS cluster {0}: daemon on {1} (zone {2}), export /{3} -> {4}".format(
                service_id, host, zone, service_id, path
            )
        )
    rec.finish(t0, clusters=clusters)
    timings.append(rec)

    # validation: each cluster has exactly one running daemon, in its zone
    running = running_daemons(installer, "nfs", orch)
    by_service = {}
    for daemon in running:
        by_service.setdefault(daemon.get("service_name", ""), []).append(
            daemon.get("hostname", "")
        )
    for cluster in clusters:
        service = "nfs.{0}".format(cluster["service_id"])
        daemons = by_service.get(service, [])
        if len(daemons) != 1:
            raise AssertionError(
                "{0} has {1} running daemons (expected 1): {2}".format(
                    service, len(daemons), daemons
                )
            )
        if daemons[0] != cluster["host"]:
            raise AssertionError(
                "{0} daemon on {1}, expected zone pin {2}".format(
                    service, daemons[0], cluster["host"]
                )
            )

    # "running" above only proves the container started. ganesha binds its
    # port (2049+idx here, not necessarily 2049) shortly after; gate on the
    # port accepting connections on each daemon host so TC-B3 never mounts
    # or runs IO against a half-started server.
    gate_rec = TimingRecord(name="tcB2_nfs_serving_gate", started_at=utc_now())
    t_gate = time.time()
    probes = []
    for cluster in clusters:
        node = get_node_for_host(ceph_cluster, cluster["host"])
        if node is None:
            raise AssertionError(
                "nfs daemon host {0} not found in cluster".format(cluster["host"])
            )
        probes.append((node, "127.0.0.1", cluster["port"]))
    elapsed = wait_for_nfs_serving(
        probes, timeout=int(scale["service_timeout"]), poll=15
    )
    gate_rec.finish(t_gate, elapsed_sec=round(elapsed, 1), clusters=len(clusters))
    timings.append(gate_rec)
    return clusters


def _haproxy_cfg(backends: List[str], port: int) -> str:
    """haproxy.cfg fronting the zone's rgw daemons (round-robin backend)."""
    servers = "".join(
        "  server rgw{0} {1}:{2} check inter 2s fall 3 rise 2\n".format(
            i, backend, port
        )
        for i, backend in enumerate(backends)
    )
    return (
        "global\n"
        "    maxconn 20000\n"
        "defaults\n"
        "    mode http\n"
        "    timeout connect 5s\n"
        "    timeout client 60s\n"
        "    timeout server 60s\n"
        "frontend rgw_front\n"
        "    bind *:{0}\n"
        "    default_backend rgw_back\n"
        "backend rgw_back\n"
        "    balance roundrobin\n"
        "{1}"
    ).format(port, servers)


def _deploy_haproxy(ceph_cluster, installer, scale, timings, orch) -> List[Dict[str, Any]]:
    """Plain haproxy per zone (role ``haproxy`` nodes), fronting that zone's
    rgw daemons on the rgw port.

    Deliberately NOT cephadm's ingress service: its keepalived VIP relies on
    VRRP/gARP, which does not work between IBM VPC instances. TC-B3 clients
    point at the haproxy node directly (see rgw_endpoint_for_zone). Returns
    [] when the conf carries no haproxy nodes (direct-daemon endpoints).
    """
    lb_nodes = nodes_with_role(ceph_cluster, "haproxy")
    if not lb_nodes:
        return []
    port = int(scale["rgw_port"])
    rgw_by_zone: Dict[str, List[str]] = {}
    for daemon in running_daemons(installer, "rgw", orch):
        node = get_node_for_host(ceph_cluster, daemon.get("hostname", ""))
        if node is not None:
            rgw_by_zone.setdefault(zone_of(node) or "", []).append(node.ip_address)

    deployed = []
    rec = TimingRecord(name="tcB2_haproxy_deploy", started_at=utc_now())
    t0 = time.time()
    for lb in sorted(lb_nodes, key=lambda n: n.hostname):
        zone = zone_of(lb) or ""
        backends = rgw_by_zone.get(zone) or sorted(
            ip for ips in rgw_by_zone.values() for ip in ips
        )
        if not backends:
            raise AssertionError(
                "no running rgw daemons to front for haproxy {0} (zone {1})".format(
                    lb.hostname, zone
                )
            )
        lb.exec_command(
            sudo=True,
            cmd="dnf install -y haproxy >/dev/null 2>&1 || true",
            timeout=900,
            check_ec=False,
        )
        write_remote_file(lb, "/etc/haproxy/haproxy.cfg", _haproxy_cfg(backends, port))
        lb.exec_command(
            sudo=True,
            cmd="systemctl restart haproxy && systemctl enable haproxy",
            timeout=300,
        )
        deployed.append(
            {
                "host": lb.hostname,
                "zone": zone,
                "endpoint": "http://{0}:{1}".format(lb.ip_address, port),
                "backends": backends,
            }
        )
    rec.finish(t0, balancers=len(deployed))

    # gate: every frontend must accept connections before TC-B3 points
    # clients at it (same TCP-probe helper the NFS serving gate uses).
    gate_rec = TimingRecord(name="tcB2_haproxy_serving_gate", started_at=utc_now())
    t_gate = time.time()
    probes = [(lb, "127.0.0.1", port) for lb in lb_nodes]
    elapsed = wait_for_nfs_serving(
        probes, timeout=int(scale["service_timeout"]), poll=15
    )
    gate_rec.finish(t_gate, elapsed_sec=round(elapsed, 1), balancers=len(probes))
    timings.append(rec)
    timings.append(gate_rec)
    return deployed


def execute_tc_b2(ceph_cluster, installer, scale, timings, monitor, orch, agent_stats):
    log.info("=== TC-B2: protocol services on burst cluster ===")
    _deploy_cephfs_mds(ceph_cluster, installer, scale, timings, orch)
    _deploy_rgw_fastec(ceph_cluster, installer, scale, timings, orch)
    haproxy = _deploy_haproxy(ceph_cluster, installer, scale, timings, orch)
    nfs_clusters = _deploy_nfs_clusters(ceph_cluster, installer, scale, timings, orch)

    # agent-stats after the service wave: daemon config delivery must have
    # reached every host's agent (ack_fanout.config_push_* counts hosts).
    try:
        stats = agent_stats.snapshot_once()
        fanout = stats.get("ack_fanout") or {}
        reports = stats.get("reports") or {}
        log.info(
            "agent-stats after services: config_push_events={0} "
            "config_push_hosts_total={1} (hosts reporting={2})".format(
                fanout.get("config_push_events"),
                fanout.get("config_push_hosts_total"),
                reports.get("unique_hosts"),
            )
        )
    except Exception as exc:
        log.warning("agent-stats snapshot after services failed: {0}".format(exc))
    log.info(
        "PASS TC-B2: mds={0} (max_mds={1}) rgw={2} nfs_clusters={3} "
        "haproxy={4}".format(
            scale["mds_count"],
            scale["mds_max_active"],
            scale["rgw_count"],
            len(nfs_clusters),
            len(haproxy),
        )
    )
    return {
        "mds_count": int(scale["mds_count"]),
        "mds_max_active": int(scale["mds_max_active"]),
        "rgw_count": int(scale["rgw_count"]),
        "rgw_data_pool": scale["rgw_data_pool"],
        "nfs_clusters": nfs_clusters,
        "haproxy": haproxy,
    }


def run(ceph_cluster, **kw):
    """CephCI entry: TC-B2 protocol services (abort-on-fail in suite)."""
    return run_burst_case(
        ceph_cluster,
        kw,
        case_id="tcB2",
        execute=execute_tc_b2,
        watch_health=True,
        check_agent_down=False,
    )
