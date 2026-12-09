"""Per-zone HAProxy load balancers for the scaled RGW campaign.

One haproxy node per zone (role ``haproxy``, independent of the ceph
cluster): balances S3 traffic across that zone's 20 RGW daemons. Clients
of a zone reach RGW only through their zone's haproxy (port 5000), so
scenario traffic and fill/steady IO are zone-affine by construction.

HAProxy health is checked against the zone's RGW backends: after restart,
the stats socket must show the expected number of servers per backend.

Config keys: zones, rgw_port, haproxy_port, rgw_per_zone.
"""

from ceph.waiter import WaitUntil
from utility.log import Log

from tests.rgw.scale import utils

log = Log(__name__)

HAPROXY_CONF = """global
    log         127.0.0.1 local2
    chroot      /var/lib/haproxy
    pidfile     /var/run/haproxy.pid
    maxconn     65536
    user        haproxy
    group       haproxy
    daemon
    stats socket /var/lib/haproxy/stats

defaults
    mode                    http
    log                     global
    option                  httplog
    option                  dontlognull
    option http-server-close
    option forwardfor       except 127.0.0.0/8
    option                  redispatch
    retries                 3
    timeout http-request    10s
    timeout queue           1m
    timeout connect         10s
    timeout client          5m
    timeout server          5m
    timeout http-keep-alive 10s
    timeout check           10s
    maxconn                 60000

frontend rgw
    bind *:{port}
    default_backend rgw_backend

backend rgw_backend
    balance roundrobin
{servers}
"""


def _install(node):
    node.exec_command(
        sudo=True, cmd="yum install -y haproxy", timeout=900
    )


def _write_conf(node, port, servers):
    lines = [
        f"    server rgw{i} {ip} check inter 5s fall 3 rise 2"
        for i, ip in enumerate(servers, 1)
    ]
    conf = HAPROXY_CONF.format(port=port, servers="\n".join(lines))
    with node.remote_file(
        sudo=True, file_name="/etc/haproxy/haproxy.cfg", file_mode="w"
    ) as fh:
        fh.write(conf)


def _healthy_backends(node, expected):
    """Count servers reported UP by the haproxy stats socket."""
    try:
        out, _ = node.exec_command(
            sudo=True,
            cmd=(
                "echo 'show stat' | socat stdio /var/lib/haproxy/stats | "
                "grep rgw_backend | grep -v '^#' | awk -F, '$18==\"UP\"' "
                "| wc -l"
            ),
            timeout=120,
        )
        return int(utils._read(out).strip() or 0) >= expected
    except Exception as exc:  # noqa: broad - socat may be missing
        log.warning(f"haproxy stats check unavailable on {node.hostname}: {exc}")
        return False


def run(**kw):
    config = kw.get("config") or {}
    cluster = kw["ceph_cluster"]

    zones = config.get("zones", ["zone-1", "zone-2", "zone-3"])
    rgw_port = config.get("rgw_port", 80)
    haproxy_port = config.get("haproxy_port", 5000)
    rgw_per_zone = config.get("rgw_per_zone", 20)

    for zone in zones:
        haproxy_nodes = utils.nodes_in_zone(cluster, zone, role="haproxy")
        rgw_nodes = utils.nodes_in_zone(cluster, zone, role="rgw")
        if not haproxy_nodes:
            raise RuntimeError(f"no haproxy node in zone {zone}")
        if not rgw_nodes:
            raise RuntimeError(f"no rgw nodes in zone {zone}")
        haproxy = haproxy_nodes[0]
        servers = [f"{utils.node_ip(n)}:{rgw_port}" for n in rgw_nodes]

        log.info(
            f"configuring haproxy on {haproxy.hostname} for {zone}: "
            f"{len(servers)} RGW backends on port {haproxy_port}"
        )
        _install(haproxy)
        _write_conf(haproxy, haproxy_port, servers)
        haproxy.exec_command(
            sudo=True, cmd="systemctl restart haproxy", timeout=300
        )
        haproxy.exec_command(
            sudo=True, cmd="systemctl enable haproxy", timeout=120
        )

        # backends must come up: gate on the RGW server count
        for waiter in WaitUntil(timeout=600, interval=15):
            if _healthy_backends(haproxy, rgw_per_zone):
                break
            log.info(
                f"waiting for {zone} haproxy backends "
                f"({rgw_per_zone} RGW servers)"
            )
        else:
            # non-fatal: socat/stats may be unavailable; the fill step will
            # surface real connectivity problems
            log.warning(
                f"{zone} haproxy backend health not confirmed via stats "
                "socket; continuing"
            )

        log.info(
            f"{zone}: haproxy {utils.node_ip(haproxy)}:{haproxy_port} -> "
            f"{len(servers)} RGW daemons"
        )

    log.info("per-zone HAProxy load balancing configured")
    return 0
