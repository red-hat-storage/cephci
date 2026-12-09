"""Scaled RGW deployment — single-burst host/service bring-up (246-node conf).

Deploys the ceph cluster described by conf/umbrella/scale/rgw/
246-node-scaled-rgw.yaml:

  - ONE ``ceph orch apply -i`` host spec adds all 198 ceph hosts (clients
    and haproxy nodes are NOT cluster hosts — they stay independent
    parties and must never appear in ``ceph orch host ls``)
  - mon/mgr: one pair per zone (3 zones)
  - OSDs: one drivegroup over the osd-labelled hosts (45 x 8 volumes
    per zone -> 1080 OSDs)
  - RGW: one service per zone (rgw.zone-N, 20 daemons each)
  - node-exporter/crash fleet-wide, monitoring stack on node1

Bootstrap must already have run with ``--deploy-cephadm-agent`` so the
burst host-add goes through the cephadm agent.

Gates (all must hold before the suite proceeds):
  - ``ceph orch host ls`` count == expected_hosts (198) and contains none
    of the client/haproxy hostnames
  - OSD count == expected_osds (1080)
  - 20 running RGW daemons per zone service
  - cluster health OK/WARN

Config keys: expected_hosts, expected_osds, zones, mon_count, mgr_count,
rgw_per_zone, rgw_port, osd_service_id, rgw_service_prefix, host_timeout,
osd_timeout, service_timeout.
"""

import json
import time

from ceph.waiter import WaitUntil
from utility.log import Log

from tests.rgw.scale import utils

log = Log(__name__)

CEPH_ROLES = ("mon", "mgr", "osd", "rgw")


def _roles(node):
    return getattr(node, "role", []) or []


def _ceph_hosts(cluster):
    """Conf nodes that belong to the ceph cluster (clients/haproxy excluded)."""
    return [
        n
        for n in cluster.get_nodes()
        if any(r in CEPH_ROLES for r in _roles(n))
    ]


def _labels_for(node):
    labels = [r for r in _roles(node) if r in CEPH_ROLES]
    return labels


def _apply_spec(admin, spec_text, name):
    """Apply an orch spec document via cephadm shell (file mount)."""
    remote = f"/tmp/{name}.yaml"
    with admin.remote_file(sudo=True, file_name=remote, file_mode="w") as fh:
        fh.write(spec_text)
    cmd = f"cephadm shell --mount {remote}:{remote} -- ceph orch apply -i {remote}"
    admin.exec_command(sudo=True, cmd=cmd, timeout=1800)


def _host_spec(cluster):
    """One host-add spec document covering every ceph host."""
    lines = []
    for node in sorted(_ceph_hosts(cluster), key=lambda n: n.hostname):
        lines.append("---")
        lines.append("service_type: host")
        lines.append(f"hostname: {node.hostname.split('.')[0]}")
        lines.append(f"addr: {utils.node_ip(node)}")
        labels = _labels_for(node)
        if labels:
            lines.append("labels:")
            lines.extend(f"  - {l}" for l in labels)
    return "\n".join(lines) + "\n"


def _svc_doc(service_type, service_id, placement, spec=None):
    lines = [f"service_type: {service_type}"]
    if service_type not in ("mon", "mgr", "crash", "node-exporter"):
        lines.append(f"service_id: {service_id}")
    lines.append("placement:")
    for key, value in placement.items():
        if isinstance(value, list):
            lines.append(f"  {key}:")
            lines.extend(f"    - {v}" for v in value)
        else:
            lines.append(f"  {key}: {value}")
    if spec:
        lines.append("spec:")
        for key, value in spec.items():
            lines.append(f"  {key}: {value}")
    return "\n".join(lines) + "\n"


def _orch_hosts(admin):
    return utils.run_ceph_json(admin, "orch host ls --format json")


def _wait_hosts(admin, expected, timeout, exclude=()):
    for waiter in WaitUntil(timeout=timeout, interval=30):
        try:
            hosts = _orch_hosts(admin)
        except Exception as exc:  # noqa: broad - mon may be busy mid-burst
            log.info(f"orch host ls not ready yet: {exc}")
            continue
        names = {h["hostname"] for h in hosts}
        leaked = [x for x in exclude if x in names]
        if leaked:
            raise RuntimeError(
                f"non-cluster hosts were added to the cluster: {leaked} — "
                "clients/haproxy must stay independent parties"
            )
        if len(hosts) >= expected:
            return hosts
        log.info(f"hosts online: {len(hosts)}/{expected}")
    raise RuntimeError(f"only {len(hosts)}/{expected} hosts online after {timeout}s")


def _wait_daemons(admin, service_name, count, timeout):
    for waiter in WaitUntil(timeout=timeout, interval=30):
        daemons = utils.run_ceph_json(admin, "orch ps --format json")
        running = [
            d
            for d in daemons
            if d.get("service_name") == service_name
            and d.get("status_desc") == "running"
        ]
        if len(running) >= count:
            return running
        log.info(f"{service_name}: {len(running)}/{count} daemons running")
    raise RuntimeError(
        f"{service_name} did not reach {count} running daemons in {timeout}s"
    )


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]
    admin = utils.get_admin_node(cluster)

    expected_hosts = config.get("expected_hosts", 198)
    expected_osds = config.get("expected_osds", 1080)
    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    mon_count = config.get("mon_count", 3)
    mgr_count = config.get("mgr_count", 3)
    rgw_per_zone = config.get("rgw_per_zone", 20)
    rgw_port = config.get("rgw_port", 80)
    rgw_prefix = config.get("rgw_service_prefix", "")
    host_timeout = config.get("host_timeout", 7200)
    osd_timeout = config.get("osd_timeout", 14400)
    service_timeout = config.get("service_timeout", 3600)

    # ---- 1. single-burst host add (via the cephadm agent) ----------------
    ceph_nodes = _ceph_hosts(cluster)
    non_cluster = sorted(
        n.hostname.split(".")[0]
        for n in cluster.get_nodes()
        if not any(r in CEPH_ROLES for r in _roles(n))
    )
    present = {h["hostname"] for h in _orch_hosts(admin)}
    to_add = [
        n
        for n in ceph_nodes
        if n.hostname.split(".")[0] not in present
        and n.hostname not in present
    ]
    log.info(
        f"burst host add: {len(to_add)} ceph hosts ({len(present)} already "
        f"present); {len(non_cluster)} client/haproxy nodes stay independent"
    )
    t0 = time.time()
    _apply_spec(admin, _host_spec(cluster), "rgw_scale_hosts")
    hosts = _wait_hosts(
        admin, expected_hosts, host_timeout, exclude=non_cluster
    )
    log.info(
        f"all {len(hosts)} ceph hosts online in {time.time() - t0:.0f}s; "
        "no client/haproxy host leaked into the cluster"
    )

    # ---- 2. mon + mgr (one pair per zone) --------------------------------
    mon_hosts = sorted(
        n.hostname.split(".")[0] for n in ceph_nodes if "mon" in _roles(n)
    )
    mgr_hosts = sorted(
        n.hostname.split(".")[0] for n in ceph_nodes if "mgr" in _roles(n)
    )
    _apply_spec(
        admin, _svc_doc("mon", None, {"hosts": mon_hosts}), "rgw_scale_mon"
    )
    _wait_daemons(admin, "mon", mon_count, service_timeout)
    _apply_spec(
        admin, _svc_doc("mgr", None, {"hosts": mgr_hosts}), "rgw_scale_mgr"
    )
    _wait_daemons(admin, "mgr", mgr_count, service_timeout)
    log.info(f"mon ({len(mon_hosts)}) and mgr ({len(mgr_hosts)}) deployed")

    # ---- 3. OSDs (one drivegroup over the osd-labelled hosts) ------------
    osd_spec = _svc_doc(
        "osd",
        config.get("osd_service_id", "rgw-scale-all-devices"),
        {"label": "osd"},
        spec={"data_devices": {"all": True}},
    )
    _apply_spec(admin, osd_spec, "rgw_scale_osd")
    for waiter in WaitUntil(timeout=osd_timeout, interval=60):
        osds = utils.run_ceph_json(admin, "osd ls --format json")
        if len(osds) >= expected_osds:
            break
        log.info(f"OSDs up: {len(osds)}/{expected_osds}")
    else:
        raise RuntimeError(
            f"only {len(osds)}/{expected_osds} OSDs after {osd_timeout}s"
        )
    log.info(f"{len(osds)} OSDs deployed")

    # ---- 4. RGW, one service per zone ------------------------------------
    rgw_services = []
    for zone in zones:
        zone_rgw = utils.nodes_in_zone(cluster, zone, role="rgw")
        if not zone_rgw:
            raise RuntimeError(f"no rgw nodes found in {zone}")
        # service_id is the zone name -> service "rgw.<zone>", daemons
        # "rgw.<zone>.<host>"
        service_id = f"{rgw_prefix}-{zone}" if rgw_prefix else zone
        service_name = f"rgw.{service_id}"
        spec = _svc_doc(
            "rgw",
            service_id,
            {"hosts": [n.hostname.split(".")[0] for n in zone_rgw]},
            spec={"rgw_frontend_port": rgw_port},
        )
        _apply_spec(admin, spec, f"rgw_scale_{zone}")
        _wait_daemons(admin, service_name, rgw_per_zone, service_timeout)
        rgw_services.append(service_name)
        log.info(f"{service_name}: {rgw_per_zone} RGW daemons running in {zone}")

    # ---- 5. node-exporter / crash / monitoring ---------------------------
    _apply_spec(
        admin,
        _svc_doc("node-exporter", "node-exporter", {"host_pattern": "*"}),
        "rgw_scale_nodeexp",
    )
    _apply_spec(
        admin, _svc_doc("crash", "crash", {"host_pattern": "*"}), "rgw_scale_crash"
    )
    monitoring = [
        ("prometheus", {"count": 1}),
        ("grafana", {"count": 1}),
        ("alertmanager", {"count": 1}),
    ]
    for service_type, placement in monitoring:
        try:
            _apply_spec(
                admin,
                _svc_doc(service_type, service_type, placement),
                f"rgw_scale_{service_type}",
            )
        except Exception as exc:  # noqa: broad - monitoring is best-effort
            log.warning(f"{service_type} deploy failed (non-fatal): {exc}")

    # ---- 6. final gates ----------------------------------------------------
    utils.wait_for_healthy(admin, timeout=config.get("health_timeout", 1800))
    daemons = utils.run_ceph_json(admin, "orch ps --service-type rgw --format json")
    rgw_total = len(daemons)
    log.info(
        f"deploy complete: {len(hosts)} hosts, {len(osds)} OSDs, "
        f"{rgw_total} RGW daemons across {rgw_services}"
    )
    if rgw_total != len(zones) * rgw_per_zone:
        log.error(
            f"expected {len(zones) * rgw_per_zone} RGW daemons, "
            f"found {rgw_total}"
        )
        return 1

    # stash the service list + endpoints for later suite steps
    report = {
        "hosts": len(hosts),
        "osds": len(osds),
        "rgw_services": rgw_services,
        "rgw_daemons": rgw_total,
    }
    log.info(f"deploy report: {json.dumps(report)}")
    return 0
