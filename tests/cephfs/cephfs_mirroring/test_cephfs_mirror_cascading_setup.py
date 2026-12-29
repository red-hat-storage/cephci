"""
TC-CS-001 / IBMCEPH-19218 — Cascading CephFS mirroring (Site A → Site B → Site C).

Topology 2:
  Site A (ceph1) — origin; creates snapshots only
  Site B (ceph2) — dual role; receives snaps from A, mirrors onward to C
  Site C (ceph3) — sink

Snaps are created only on A for Phases A–D. A→B copies them to B; B→C then
propagates the same snap names to C (no operator-created local snaps on B).

Phase E (optional, DESTRUCTIVE / topology-changing): peer_remove A→B and
treat Site B as origin for B→C. Disabled by default via
``enable_phase_e_failover``. When enabled, teardown must recreate the A→B
peer (``phase_e_teardown_mode=recreate_peer``) or require cluster
destroy/redeploy (``phase_e_teardown_mode=require_redeploy``). Default
cleanup must not silently leave a half-broken cascade.

Sync validation uses MGR ``ceph fs snapshot mirror status`` (not asok).
Phase C blocks Site C peer IPs (mons + all cluster nodes) from every Site B
cephfs-mirror host via nft (preferred) or iptables-nft/iptables, then restarts
cephfs-mirror on B so existing MDS sessions to C are dropped. Mon-only DROP is
not enough — live MDS connections keep syncing during the outage.
"""

import json
import random
import re
import string
import time
import traceback

from ceph.ceph import CommandFailed
from tests.cephadm.cephadm_agent.helpers import ensure_packet_filter_cli
from tests.cephfs.cephfs_mirroring.cephfs_mirroring_utils import CephfsMirroringUtils
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log
from utility.retry import retry

log = Log(__name__)

MD5SUM_SCRIPT = "tests/cephfs/cephfs_mirror_upgrade/md5sum_script.sh"
NFT_TABLE = "ceph_mirror_block"
IPTABLES_CHAIN = "CEPH_MIRROR_BLOCK"
# Phase D.2 mid-sync workload — fixed 10 GiB so B→C stays in state=syncing
# long enough to restart Site B mid-transfer (do not shrink).
PHASE_D_ACTIVE_SYNC_GIB = 10
PHASE_D_ACTIVE_SYNC_FILE_COUNT = 40
PHASE_D_ACTIVE_SYNC_BS = "4M"
PHASE_D_ACTIVE_SYNC_COUNT = 64  # 40 × 4 MiB × 64 = 10 GiB


def _upload_md5(clients):
    for client in clients:
        client.upload_file(sudo=True, src=MD5SUM_SCRIPT, dst="/root/md5sum_script.sh")


def _detect_firewall_backend(node):
    """Prefer nft; fall back to iptables / iptables-nft."""
    out, _ = node.exec_command(sudo=True, cmd="command -v nft || true", check_ec=False)
    nft = out.strip().splitlines()[0] if out.strip() else ""
    if nft:
        return "nft", nft
    iptables = ensure_packet_filter_cli(node)
    return "iptables", iptables


def _block_peer_ips_on_node(node, peer_ips):
    """Install Site-C peer DROP rules on one host (nft table or iptables chain)."""
    backend, binary = _detect_firewall_backend(node)
    hostname = getattr(node, "hostname", str(node))
    log.info(
        "[Site B] Applying peer block on %s via %s (%s) for IPs %s",
        hostname,
        backend,
        binary,
        peer_ips,
    )
    if backend == "nft":
        # Dedicated test table — cleanup deletes only this table.
        node.exec_command(
            sudo=True,
            cmd="nft delete table inet %s 2>/dev/null || true" % NFT_TABLE,
            check_ec=False,
        )
        node.exec_command(sudo=True, cmd="nft add table inet %s" % NFT_TABLE)
        node.exec_command(
            sudo=True,
            cmd=(
                "nft add chain inet %s output "
                "'{ type filter hook output priority 0; policy accept; }'" % NFT_TABLE
            ),
        )
        node.exec_command(
            sudo=True,
            cmd=(
                "nft add chain inet %s input "
                "'{ type filter hook input priority 0; policy accept; }'" % NFT_TABLE
            ),
        )
        for ip in peer_ips:
            node.exec_command(
                sudo=True,
                cmd="nft add rule inet %s output ip daddr %s drop" % (NFT_TABLE, ip),
            )
            node.exec_command(
                sudo=True,
                cmd="nft add rule inet %s input ip saddr %s drop" % (NFT_TABLE, ip),
            )
        return

    # iptables / iptables-nft: dedicated chain (do not flush whole filter table).
    node.exec_command(
        sudo=True,
        cmd="%s -N %s 2>/dev/null || %s -F %s"
        % (binary, IPTABLES_CHAIN, binary, IPTABLES_CHAIN),
        check_ec=False,
    )
    for hook in ("OUTPUT", "INPUT"):
        node.exec_command(
            sudo=True,
            cmd=(
                "%s -C %s -j %s 2>/dev/null || %s -I %s -j %s"
                % (binary, hook, IPTABLES_CHAIN, binary, hook, IPTABLES_CHAIN)
            ),
            check_ec=False,
        )
    for ip in peer_ips:
        node.exec_command(
            sudo=True,
            cmd="%s -A %s -d %s -j DROP" % (binary, IPTABLES_CHAIN, ip),
        )
        node.exec_command(
            sudo=True,
            cmd="%s -A %s -s %s -j DROP" % (binary, IPTABLES_CHAIN, ip),
        )


def _unblock_peer_ips_on_node(node):
    """Remove only the dedicated nft table / iptables chain on one host."""
    backend, binary = _detect_firewall_backend(node)
    hostname = getattr(node, "hostname", str(node))
    log.info(
        "[Site B] Removing peer block on %s via %s (%s)", hostname, backend, binary
    )
    if backend == "nft":
        node.exec_command(
            sudo=True,
            cmd="nft delete table inet %s" % NFT_TABLE,
            check_ec=False,
        )
        return
    for hook in ("OUTPUT", "INPUT"):
        node.exec_command(
            sudo=True,
            cmd="%s -D %s -j %s" % (binary, hook, IPTABLES_CHAIN),
            check_ec=False,
        )
    node.exec_command(
        sudo=True, cmd="%s -F %s" % (binary, IPTABLES_CHAIN), check_ec=False
    )
    node.exec_command(
        sudo=True, cmd="%s -X %s" % (binary, IPTABLES_CHAIN), check_ec=False
    )


def _probe_mon_reachability(node, mon_ip):
    """Return True if mon_ip looks reachable from node (TCP 3300/6789 or ping)."""
    cmd = (
        "timeout 2 bash -c 'echo >/dev/tcp/%(ip)s/3300' 2>/dev/null || "
        "timeout 2 bash -c 'echo >/dev/tcp/%(ip)s/6789' 2>/dev/null || "
        "ping -c 1 -W 2 %(ip)s >/dev/null 2>&1"
    ) % {"ip": mon_ip}
    node.exec_command(sudo=True, cmd=cmd, check_ec=False)
    # exec_command returns (stdout, stderr); exit code is on node.exit_status
    exit_status = getattr(node, "exit_status", None)
    if exit_status is None and hasattr(node, "node"):
        exit_status = getattr(node.node, "exit_status", 1)
    return exit_status == 0


def _verify_mon_connectivity(nodes, mon_ips, expect_reachable, site_label="Site B"):
    """Assert reachability to Site C mons from each mirror host."""
    for node in nodes:
        hostname = getattr(node, "hostname", str(node))
        for ip in mon_ips:
            reachable = _probe_mon_reachability(node, ip)
            log.info(
                "[%s] Connectivity %s → Site C mon %s: reachable=%s "
                "(expect_reachable=%s)",
                site_label,
                hostname,
                ip,
                reachable,
                expect_reachable,
            )
            if expect_reachable and not reachable:
                raise CommandFailed(
                    "[%s] Expected %s to reach Site C mon %s after unblock"
                    % (site_label, hostname, ip)
                )
            if not expect_reachable and reachable:
                raise CommandFailed(
                    "[%s] Site C mon %s still reachable from %s after block"
                    % (site_label, ip, hostname)
                )


def _discover_mirror_daemon_hosts(client, ceph_cluster, fallback_objs, site_label):
    """Resolve hosts running cephfs-mirror via ``ceph orch ps``."""
    hosts = []
    try:
        out, _ = client.exec_command(
            sudo=True,
            cmd="ceph orch ps --daemon_type cephfs-mirror -f json",
        )
        for daemon in json.loads(out):
            hostname = daemon.get("hostname")
            if not hostname:
                continue
            node = ceph_cluster.get_node_by_hostname(hostname)
            if node and node not in hosts:
                hosts.append(node)
        log.info(
            "[%s] Discovered cephfs-mirror hosts via orch ps: %s",
            site_label,
            [h.hostname for h in hosts],
        )
    except Exception as exc:
        log.warning(
            "[%s] orch ps mirror discovery failed (%s); using role fallback",
            site_label,
            exc,
        )

    if hosts:
        return hosts

    for obj in fallback_objs or []:
        node = obj.node if hasattr(obj, "node") else obj
        if node not in hosts:
            hosts.append(node)
    if not hosts:
        raise CommandFailed(
            "[%s] No cephfs-mirror hosts discovered via orch or role list" % site_label
        )
    log.info(
        "[%s] Using fallback cephfs-mirror hosts: %s",
        site_label,
        [getattr(h, "hostname", str(h)) for h in hosts],
    )
    return hosts


def _discover_mon_ips(client, fs_util, site_label):
    """Dynamically collect monitor IPs from mon dump + cluster role list."""
    role_ips = sorted(set(fs_util.get_mon_node_ips()))
    dump_ips = set()
    try:
        out, _ = client.exec_command(sudo=True, cmd="ceph mon dump -f json")
        dump = json.loads(out)
        for mon in dump.get("mons", []):
            for addr in (
                mon.get("addr"),
                mon.get("public_addr"),
            ):
                if addr:
                    dump_ips.update(re.findall(r"\d+\.\d+\.\d+\.\d+", str(addr)))
            addrvec = (mon.get("public_addrs") or {}).get("addrvec") or []
            for entry in addrvec:
                dump_ips.update(
                    re.findall(r"\d+\.\d+\.\d+\.\d+", str(entry.get("addr", "")))
                )
    except Exception as exc:
        log.warning("[%s] ceph mon dump parse failed: %s", site_label, exc)

    mon_ips = sorted(dump_ips) if dump_ips else role_ips
    if not mon_ips:
        raise CommandFailed("[%s] No monitor IPs discovered" % site_label)
    log.info(
        "[%s] Discovered mon IPs: dump=%s role=%s using=%s",
        site_label,
        sorted(dump_ips),
        role_ips,
        mon_ips,
    )
    return mon_ips


def _discover_cluster_node_ips(ceph_cluster, site_label):
    """All node IPs in a cluster (covers MDS/OSD paths beyond mons)."""
    ips = sorted(
        {
            node.ip_address
            for node in ceph_cluster.get_nodes()
            if getattr(node, "ip_address", None)
        }
    )
    if not ips:
        raise CommandFailed("[%s] No cluster node IPs discovered" % site_label)
    log.info("[%s] Discovered cluster node IPs: %s", site_label, ips)
    return ips


def _discover_peer_block_ips(client, fs_util, ceph_cluster, site_label):
    """IPs to DROP for a peer outage: mons + every cluster node.

    Mon-only DROP leaves live MDS sessions able to keep syncing. Include all
    Site C node IPs so B→C data path is cut as well as mon map refresh.
    """
    mon_ips = _discover_mon_ips(client, fs_util, site_label)
    node_ips = _discover_cluster_node_ips(ceph_cluster, site_label)
    peer_ips = sorted(set(mon_ips) | set(node_ips))
    log.info(
        "[%s] Peer block IP set (mons+nodes): %s",
        site_label,
        peer_ips,
    )
    return peer_ips, mon_ips


def _block_site_c_from_b_mirrors(mirror_hosts, peer_ips, mon_ips):
    """Block Site C peer IPs on every Site B cephfs-mirror host; verify mons."""
    log.info(
        "[Site B] Blocking hop B→C on %s mirror host(s) toward Site C peers %s "
        "(verify via mons %s; A→B must stay up)",
        len(mirror_hosts),
        peer_ips,
        mon_ips,
    )
    log.info("[Site B] Pre-block baseline: Site C mons should be reachable")
    _verify_mon_connectivity(
        mirror_hosts, mon_ips, expect_reachable=True, site_label="Site B"
    )
    for node in mirror_hosts:
        _block_peer_ips_on_node(node, peer_ips)
    log.info("[Site B] Post-block check: Site C mons must NOT be reachable")
    _verify_mon_connectivity(
        mirror_hosts, mon_ips, expect_reachable=False, site_label="Site B"
    )


def _unblock_site_c_from_b_mirrors(mirror_hosts, mon_ips=None):
    """Remove dedicated firewall rules on Site B mirror hosts."""
    log.info("[Site B] Restoring hop B→C on %s mirror host(s)", len(mirror_hosts or []))
    for node in mirror_hosts or []:
        _unblock_peer_ips_on_node(node)
    if mon_ips:
        log.info("[Site B] Post-unblock check: Site C mons should be reachable again")
        _verify_mon_connectivity(
            mirror_hosts, mon_ips, expect_reachable=True, site_label="Site B"
        )


def _restart_mirror_daemon(client, mirror_nodes, ceph_cluster, site_label="Site B"):
    """Restart cephfs-mirror via orch and wait until the daemon is running."""
    log.info(
        "[%s] Restarting cephfs-mirror daemon (dual-role hop A→B inbound / B→C outbound)",
        site_label,
    )
    client.exec_command(sudo=True, cmd="ceph orch restart cephfs-mirror")
    CephfsMirroringUtils.wait_for_daemon_running(
        client, mirror_nodes, ceph_cluster=ceph_cluster
    )
    log.info("[%s] cephfs-mirror daemon is running again", site_label)


def _join_fs_path(*parts):
    """Join mount/fs path segments without introducing double slashes."""
    if not parts:
        return "/"
    joined = "/" + "/".join(str(p).strip("/") for p in parts if p is not None)
    return joined.rstrip("/") or "/"


def _create_snap(client, mount_dir, mirror_path, snap_name, site_label="Site A"):
    snap_dir = _join_fs_path(mount_dir, mirror_path, ".snap", snap_name)
    log.info("[%s] Creating snapshot %s under %s", site_label, snap_name, snap_dir)
    client.exec_command(sudo=True, cmd="mkdir %s" % snap_dir)


def _write_payload(
    client,
    mount_dir,
    mirror_path,
    label,
    site_label="Site A",
    file_count=5,
    bs="4K",
    count=1,
):
    """Write a unique payload so each snap has a delta.

    Prefer plain dd/touch over smallfile — fuse mounts often trip smallfile's
    starting-gate timeout ("only 0 threads reached starting gate within 3 sec").
    """
    top = _join_fs_path(mount_dir, mirror_path, label)
    log.info(
        "[%s] Writing payload under %s (label=%s files=%s bs=%s count=%s)",
        site_label,
        top,
        label,
        file_count,
        bs,
        count,
    )
    client.exec_command(sudo=True, cmd="mkdir -p %s" % top)
    client.exec_command(
        sudo=True,
        cmd=(
            "for i in $(seq 1 %s); do "
            "dd if=/dev/urandom of=%s/file_$i bs=%s count=%s status=none; "
            "done" % (file_count, top, bs, count)
        ),
    )


def _write_payload_for_active_sync(
    client, mount_dir, mirror_path, label, site_label="Site A", scale=1
):
    """Fixed 10 GiB payload so Phase D.2 B→C mid-sync window stays open.

    Size is intentionally fixed at ``PHASE_D_ACTIVE_SYNC_GIB`` (10 GiB) on
    every attempt — retries must not shrink the workload. ``scale`` is kept
    only for caller API compatibility and is ignored.
    """
    _ = scale  # retries keep the same 10 GiB size — do not scale down
    total_mib = (
        PHASE_D_ACTIVE_SYNC_FILE_COUNT
        * int(PHASE_D_ACTIVE_SYNC_BS.rstrip("Mm"))
        * PHASE_D_ACTIVE_SYNC_COUNT
    )
    log.info(
        "[%s] Phase D mid-sync workload: fixed %s GiB "
        "(%s files × %s × %s = %s MiB) so B→C sync takes time",
        site_label,
        PHASE_D_ACTIVE_SYNC_GIB,
        PHASE_D_ACTIVE_SYNC_FILE_COUNT,
        PHASE_D_ACTIVE_SYNC_BS,
        PHASE_D_ACTIVE_SYNC_COUNT,
        total_mib,
    )
    if total_mib != PHASE_D_ACTIVE_SYNC_GIB * 1024:
        raise CommandFailed(
            "Phase D active-sync payload math drifted from %s GiB (got %s MiB)"
            % (PHASE_D_ACTIVE_SYNC_GIB, total_mib)
        )
    _write_payload(
        client,
        mount_dir,
        mirror_path,
        label,
        site_label=site_label,
        file_count=PHASE_D_ACTIVE_SYNC_FILE_COUNT,
        bs=PHASE_D_ACTIVE_SYNC_BS,
        count=PHASE_D_ACTIVE_SYNC_COUNT,
    )


def _mgr_peer_stats(utils, source_client, fs_name, mirror_path):
    """Return first peer stats dict for mirror_path from MGR status."""
    status = utils.get_mgr_mirror_status(source_client, fs_name)
    metrics = status.get("metrics") or {}
    path_key = mirror_path.rstrip("/")
    path_data = metrics.get(path_key) or metrics.get(mirror_path) or {}
    peers = list((path_data.get("peer") or {}).values())
    return peers[0] if peers else {}, status


def _wait_snap_synced(
    utils,
    source_client,
    fs_name,
    mirror_path,
    snap_name,
    hop_label="",
    timeout=900,
    interval=15,
):
    """Wait until MGR ``snapshot mirror status`` shows idle + last_synced snap."""
    log.info(
        "[%s] Validating via MGR 'ceph fs snapshot mirror status %s' "
        "path=%s last_synced_snap == %s (no asok)",
        hop_label,
        fs_name,
        mirror_path,
        snap_name,
    )
    deadline = time.time() + timeout
    last_status = {}
    while time.time() < deadline:
        try:
            peer_stats, raw = _mgr_peer_stats(
                utils, source_client, fs_name, mirror_path
            )
            last_status = raw
            state = peer_stats.get("state", "unknown")
            last_snap = (peer_stats.get("last_synced_snap") or {}).get("name")
            log.info(
                "[%s] MGR status path=%s state=%s last_synced=%s (want %s)",
                hop_label,
                mirror_path.rstrip("/"),
                state,
                last_snap,
                snap_name,
            )
            if state == "idle" and last_snap == snap_name:
                log.info(
                    "[%s] MGR sync OK for %s (state=idle, last_synced=%s)",
                    hop_label,
                    snap_name,
                    last_snap,
                )
                return peer_stats
        except (CommandFailed, json.JSONDecodeError, KeyError, TypeError) as exc:
            log.warning("[%s] MGR status poll error (will retry): %s", hop_label, exc)
        time.sleep(interval)

    raise CommandFailed(
        "[%s] Timed out waiting for MGR last_synced_snap=%s on %s; last_status=%s"
        % (hop_label, snap_name, mirror_path, last_status)
    )


def _log_mgr_status(utils, source_client, fs_name, mirror_path, hop_label):
    peer_stats, raw = _mgr_peer_stats(utils, source_client, fs_name, mirror_path)
    log.info(
        "[%s] MGR snapshot mirror status path=%s peer_stats=%s raw_metrics_keys=%s",
        hop_label,
        mirror_path.rstrip("/"),
        peer_stats,
        list((raw.get("metrics") or {}).keys()),
    )
    return peer_stats


def _mgr_current_syncing_name(peer_stats):
    cur = peer_stats.get("current_syncing_snap") or {}
    if isinstance(cur, dict):
        return cur.get("name")
    return None


def _wait_mgr_idle(
    utils, source_client, fs_name, mirror_path, hop_label="", timeout=300
):
    """Poll MGR until path peer state is idle (routine/idle restart prerequisite)."""
    log.info("[%s] Waiting for MGR state=idle on %s", hop_label, mirror_path)
    deadline = time.time() + timeout
    while time.time() < deadline:
        peer_stats, _ = _mgr_peer_stats(utils, source_client, fs_name, mirror_path)
        state = peer_stats.get("state", "unknown")
        last_snap = (peer_stats.get("last_synced_snap") or {}).get("name")
        log.info(
            "[%s] MGR idle-wait: state=%s last_synced=%s", hop_label, state, last_snap
        )
        if state == "idle":
            return peer_stats
        time.sleep(5)
    raise CommandFailed(
        "[%s] Timed out waiting for MGR idle on %s" % (hop_label, mirror_path)
    )


def _mgr_is_active_sync(peer_stats, expected_snap=None):
    """True if MGR peer stats show mid-sync (state=syncing or current_syncing_snap)."""
    state = peer_stats.get("state", "unknown")
    cur_name = _mgr_current_syncing_name(peer_stats)
    if expected_snap and cur_name and cur_name != expected_snap:
        return False
    return state == "syncing" or bool(cur_name)


def _mgr_idle_with_snap(peer_stats, expected_snap):
    """True if idle with last_synced_snap already at expected_snap (window missed)."""
    state = peer_stats.get("state", "unknown")
    cur_name = _mgr_current_syncing_name(peer_stats)
    last_snap = (peer_stats.get("last_synced_snap") or {}).get("name")
    return state == "idle" and last_snap == expected_snap and not cur_name


def _catch_bc_active_sync_before_restart(
    mirror_bc,
    client_b,
    fs_name,
    mirror_path,
    expected_snap,
    timeout=900,
    interval=1,
):
    """After A→B has completed, poll Hop B→C until mid-sync is observed.

    Phase D.2: let A→B finish, then restart Site B as soon as B→C shows
    state=syncing or current_syncing_snap. If B→C is already idle with
    ``expected_snap``, the window was missed — caller retries.
    """
    log.info(
        "[Phase D.2] A→B complete — catching B→C mid-sync for %s "
        "(interval=%ss); restart Site B once B→C starts syncing",
        expected_snap,
        interval,
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        bc_stats, _ = _mgr_peer_stats(mirror_bc, client_b, fs_name, mirror_path)
        bc_state = bc_stats.get("state", "unknown")
        bc_cur = _mgr_current_syncing_name(bc_stats)
        bc_last = (bc_stats.get("last_synced_snap") or {}).get("name")
        log.info(
            "[Phase D.2] mid-sync poll B→C: state=%s current_syncing_snap=%s "
            "last_synced=%s (restart when syncing starts)",
            bc_state,
            bc_cur,
            bc_last,
        )
        if _mgr_is_active_sync(bc_stats, expected_snap=expected_snap):
            log.info(
                "[Phase D.2] ACTIVE sync on Hop B→C: state=%s "
                "current_syncing_snap=%s last_synced=%s — restart Site B now",
                bc_state,
                bc_cur,
                bc_last,
            )
            return "Hop B→C", bc_stats
        if _mgr_idle_with_snap(bc_stats, expected_snap):
            raise CommandFailed(
                "[Phase D.2] Missed B→C active-sync window for %s: already idle "
                "with last_synced=%s" % (expected_snap, expected_snap)
            )
        time.sleep(interval)

    raise CommandFailed(
        "[Phase D.2] Timed out waiting for B→C to start syncing %s" % expected_snap
    )


def _verify_checksum(
    utils,
    target_client,
    source_client,
    source_mount,
    path,
    target_fs,
    source_site="Site A",
    target_site="Site B",
):
    log.info(
        "[%s → %s] Validating md5 checksum of path %s (source mount %s)",
        source_site,
        target_site,
        path,
        source_mount,
    )
    ok, msg = utils.list_and_verify_remote_snapshots_and_data_checksum(
        target_client,
        "client.admin",
        path,
        source_client,
        source_mount,
        target_fs,
    )
    if not ok:
        raise CommandFailed(
            "[%s → %s] Checksum mismatch for %s: %s"
            % (source_site, target_site, path, msg)
        )
    log.info("[%s → %s] Checksum OK: %s", source_site, target_site, msg)


def _list_snaps_on_mount(client, mount_dir, mirror_path):
    """Return snapshot names listed under path/.snap on a mount."""
    snap_root = _join_fs_path(mount_dir, mirror_path, ".snap")
    out, _ = client.exec_command(sudo=True, cmd="ls %s" % snap_root, check_ec=False)
    return [s for s in out.strip().split() if s]


@retry(CommandFailed, tries=20, delay=30, backoff=1)
def _wait_snap_on_mount(client, mount_dir, mirror_path, snap_name, site_label="Site B"):
    """Poll .snap listing on a mounted path until snap_name appears."""
    snap_root = _join_fs_path(mount_dir, mirror_path, ".snap")
    log.info(
        "[%s] Validating snapshot %s is present under %s",
        site_label,
        snap_name,
        snap_root,
    )
    snaps = _list_snaps_on_mount(client, mount_dir, mirror_path)
    log.info("[%s] Snapshots currently listed: %s", site_label, snaps)
    if snap_name not in snaps:
        raise CommandFailed(
            "[%s] Snapshot %s not yet on mount %s" % (site_label, snap_name, snap_root)
        )
    log.info("[%s] Snapshot %s confirmed on mount", site_label, snap_name)
    return snaps


def _assert_snap_absent_on_mount(
    client, mount_dir, mirror_path, snap_name, site_label="Site C"
):
    """Fail if snap_name already exists on the mount (used during B→C outage)."""
    snaps = _list_snaps_on_mount(client, mount_dir, mirror_path)
    log.info(
        "[%s] Asserting snapshot %s is ABSENT during outage; listed=%s",
        site_label,
        snap_name,
        snaps,
    )
    if snap_name in snaps:
        raise CommandFailed(
            "[%s] Snapshot %s leaked to sink during B→C outage; listed=%s"
            % (site_label, snap_name, snaps)
        )


def _assert_mgr_last_synced_not(
    utils, source_client, fs_name, mirror_path, forbidden_snaps, hop_label=""
):
    """Fail if MGR last_synced_snap is one of the outage snaps (B→C must stall)."""
    peer_stats, _ = _mgr_peer_stats(utils, source_client, fs_name, mirror_path)
    last_snap = (peer_stats.get("last_synced_snap") or {}).get("name")
    state = peer_stats.get("state", "unknown")
    log.info(
        "[%s] Outage check via MGR: state=%s last_synced=%s forbidden=%s",
        hop_label,
        state,
        last_snap,
        sorted(forbidden_snaps),
    )
    if last_snap in forbidden_snaps:
        raise CommandFailed(
            "[%s] MGR last_synced_snap=%s advanced into outage set %s — "
            "B→C block did not hold" % (hop_label, last_snap, sorted(forbidden_snaps))
        )


def _recreate_ab_peer(
    mirror_ab,
    client_a,
    client_b,
    fs_name,
    target_user="mirror_remote_b",
    target_site_name="site_b",
):
    """Recreate hop A→B after Phase E peer_remove (topology restore)."""
    log.warning(
        "[DESTRUCTIVE teardown] Recreating hop A→B peer after Phase E peer_remove "
        "(user=%s site=%s)",
        target_user,
        target_site_name,
    )
    check = mirror_ab.is_mirroring_configured(client_a, fs_name)
    if check.get("configured") and check.get("peer_uuid"):
        log.info(
            "[Hop A→B] Peer already present after Phase E (uuid=%s); skip recreate",
            check.get("peer_uuid"),
        )
        return check.get("peer_uuid")

    token = mirror_ab.create_peer_bootstrap(
        fs_name, target_user, target_site_name, client_b
    )
    mirror_ab.import_peer_bootstrap(fs_name, token, client_a)
    if (
        mirror_ab.validate_peer_connection(
            client_a, fs_name, target_site_name, target_user, fs_name
        )
        != 0
    ):
        raise CommandFailed("[Hop A→B] Peer recreate validation failed after Phase E")
    peer_uuid = mirror_ab.get_peer_uuid_by_name(client_a, fs_name)
    log.info("[Hop A→B] Peer recreated successfully (uuid=%s)", peer_uuid)
    return peer_uuid


def run(ceph_cluster, **kw):
    """TC-CS-001 — 3-hop cascading pipeline endurance."""
    config = kw.get("config") or {}
    if CephfsMirroringUtils.skip_if_rhcs_below(config, min_version="10.0"):
        log.info("Skipping: requires RHCS >= 10.0 (rhbuild=%s)", config.get("rhbuild"))
        return -1

    ceph_cluster_dict = kw.get("ceph_cluster_dict")
    test_data = kw.get("test_data")
    if not ceph_cluster_dict or not all(
        k in ceph_cluster_dict for k in ("ceph1", "ceph2", "ceph3")
    ):
        log.error("Requires ceph1 (A), ceph2 (B), and ceph3 (C) clusters")
        return 1

    site_a = ceph_cluster_dict["ceph1"]
    site_b = ceph_cluster_dict["ceph2"]
    site_c = ceph_cluster_dict["ceph3"]

    fs_util_a = FsUtils(site_a, test_data=test_data)
    fs_util_b = FsUtils(site_b, test_data=test_data)
    fs_util_c = FsUtils(site_c, test_data=test_data)
    mirror_ab = CephfsMirroringUtils(site_a, site_b)
    mirror_bc = CephfsMirroringUtils(site_b, site_c)

    build = config.get("build", config.get("rhbuild"))
    rapid_interval = int(config.get("rapid_snap_interval", 20))
    rapid_count = int(config.get("rapid_snap_count", 5))
    # Fixed count of post-block snaps — no wall-clock outage loop.
    phase_c_snap_count = int(config.get("phase_c_snap_count", 3))
    # Phase E is optional and topology-changing (peer_remove A→B).
    enable_phase_e_failover = bool(config.get("enable_phase_e_failover", False))
    phase_e_teardown_mode = str(
        config.get("phase_e_teardown_mode", "recreate_peer")
    ).lower()
    if phase_e_teardown_mode not in ("recreate_peer", "require_redeploy"):
        log.error(
            "Invalid phase_e_teardown_mode=%s (use recreate_peer|require_redeploy)",
            phase_e_teardown_mode,
        )
        return 1

    clients_a = site_a.get_ceph_objects("client")
    clients_b = site_b.get_ceph_objects("client")
    clients_c = site_c.get_ceph_objects("client")
    mirrors_a = site_a.get_ceph_objects("cephfs-mirror")
    mirrors_b = site_b.get_ceph_objects("cephfs-mirror")

    fs_name = "cephfs"
    mount_a = mount_b = mount_c = None
    mirror_path = None
    peer_uuid_ab = None
    blocked_mirror_hosts = []
    mon_ips_c = []
    ab_peer_removed_by_phase_e = False
    require_cluster_redeploy = False

    try:
        if not clients_a or not clients_b or not clients_c:
            log.error("Need at least 1 client on ceph1, ceph2, and ceph3")
            return 1
        if not mirrors_a or not mirrors_b:
            log.error("Need cephfs-mirror on Site A (ceph1) and Site B (ceph2)")
            return 1

        client_a, client_b, client_c = clients_a[0], clients_b[0], clients_c[0]

        log.info(
            "Topology: Site A=ceph1 (origin), Site B=ceph2 (dual-role), "
            "Site C=ceph3 (sink)"
        )
        log.info("[Site A/B/C] Preparing clients and auth")
        fs_util_a.prepare_clients(clients_a, build)
        fs_util_b.prepare_clients(clients_b, build)
        fs_util_c.prepare_clients(clients_c, build)
        fs_util_a.auth_list(clients_a)
        fs_util_b.auth_list(clients_b)
        fs_util_c.auth_list(clients_c)

        for site_label, util, client in (
            ("Site A", fs_util_a, client_a),
            ("Site B", fs_util_b, client_b),
            ("Site C", fs_util_c, client_c),
        ):
            if not util.get_fs_info(client, fs_name):
                log.info("[%s] Creating filesystem %s", site_label, fs_name)
                util.create_fs(client, fs_name)
                util.wait_for_mds_process(client, fs_name)

        # ---- Cascade peer setup: A→B and B→C ----
        log.info("[Hop A→B] Deploying peer: Site A source → Site B target")
        mirror_ab.deploy_cephfs_mirroring(
            fs_name, client_a, fs_name, client_b, "mirror_remote_b", "site_b"
        )
        log.info("[Hop B→C] Deploying peer: Site B source → Site C target")
        mirror_bc.deploy_cephfs_mirroring(
            fs_name, client_b, fs_name, client_c, "mirror_remote_c", "site_c"
        )

        rand = "".join(
            random.choice(string.ascii_lowercase + string.digits) for _ in range(8)
        )
        # Trailing slash kept for mirror CLI path; host paths go through _join_fs_path.
        mirror_path = "/cascade_%s/" % rand
        mount_a = "/mnt/cephfs_a_%s" % rand
        mount_b = "/mnt/cephfs_b_%s" % rand
        mount_c = "/mnt/cephfs_c_%s" % rand

        log.info(
            "[Site A/B/C] Fuse-mounting fs=%s path=%s mounts A=%s B=%s C=%s",
            fs_name,
            mirror_path,
            mount_a,
            mount_b,
            mount_c,
        )
        fs_util_a.fuse_mount(
            [client_a], mount_a, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_b.fuse_mount(
            [client_b], mount_b, extra_params=" --client_fs %s" % fs_name
        )
        fs_util_c.fuse_mount(
            [client_c], mount_c, extra_params=" --client_fs %s" % fs_name
        )
        for site_label, client, mount in (
            ("Site A", client_a, mount_a),
            ("Site B", client_b, mount_b),
            ("Site C", client_c, mount_c),
        ):
            path_on_host = _join_fs_path(mount, mirror_path)
            log.info("[%s] Creating mirror directory %s", site_label, path_on_host)
            client.exec_command(sudo=True, cmd="mkdir -p %s" % path_on_host)

        log.info("[Hop A→B] Adding mirrored path %s on Site A", mirror_path)
        mirror_ab.add_path_for_mirroring(client_a, fs_name, mirror_path)
        log.info("[Hop B→C] Adding mirrored path %s on Site B", mirror_path)
        mirror_bc.add_path_for_mirroring(client_b, fs_name, mirror_path)
        log.info("[Site A/B/C] Uploading md5sum helper")
        _upload_md5([client_a, client_b, client_c])

        peer_uuid_ab = mirror_ab.get_peer_uuid_by_name(client_a, fs_name)
        log.info(
            "[Hop A→B] peer_uuid=%s (MGR status used for sync waits)", peer_uuid_ab
        )

        def snap_and_wait_both_hops(snap_name, payload_label):
            log.info(
                "----- Snap %s: write on Site A, then validate A→B and B→C -----",
                snap_name,
            )
            _write_payload(
                client_a, mount_a, mirror_path, payload_label, site_label="Site A"
            )
            _create_snap(client_a, mount_a, mirror_path, snap_name, site_label="Site A")
            _wait_snap_synced(
                mirror_ab,
                client_a,
                fs_name,
                mirror_path,
                snap_name,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap_name, site_label="Site B"
            )
            _wait_snap_synced(
                mirror_bc,
                client_b,
                fs_name,
                mirror_path,
                snap_name,
                hop_label="Hop B→C",
            )
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap_name, site_label="Site C"
            )
            log.info(
                "Snap %s validated end-to-end: Site A → Site B → Site C", snap_name
            )

        # ==================== Phase A — basic pipeline ====================
        log.info("=" * 60)
        log.info(
            "Phase A — basic pipeline on Sites A→B→C "
            "(create S_1..S_3 on Site A only)"
        )
        log.info("=" * 60)
        for i in (1, 2, 3):
            snap_and_wait_both_hops("S_%s" % i, "phase_a_%s" % i)

        _verify_checksum(
            mirror_ab,
            client_b,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site B",
        )
        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info("Phase A PASSED — checksums Site A↔B and Site A↔C OK")

        # ==================== Phase B — rapid ingestion ====================
        log.info("=" * 60)
        log.info(
            "Phase B — rapid snaps on Site A every %ss x %s "
            "(validate drain on Site B then Site C)",
            rapid_interval,
            rapid_count,
        )
        log.info("=" * 60)
        rapid_snaps = []
        for i in range(1, rapid_count + 1):
            snap = "S_rapid_%s" % i
            rapid_snaps.append(snap)
            _write_payload(
                client_a,
                mount_a,
                mirror_path,
                "phase_b_%s" % i,
                site_label="Site A",
            )
            _create_snap(client_a, mount_a, mirror_path, snap, site_label="Site A")
            log.info(
                "[Site A] Created rapid snap %s; sleeping %ss before next",
                snap,
                rapid_interval,
            )
            if i < rapid_count:
                time.sleep(rapid_interval)

        # After a rapid burst wait for newest snap via MGR last_synced, then
        # confirm every snap name on the destination mounts.
        latest_rapid = rapid_snaps[-1]
        log.info(
            "[Hop A→B] Drain: wait MGR last_synced=%s on Site A, then list snaps on Site B",
            latest_rapid,
        )
        _log_mgr_status(mirror_ab, client_a, fs_name, mirror_path, "Hop A→B")
        _wait_snap_synced(
            mirror_ab,
            client_a,
            fs_name,
            mirror_path,
            latest_rapid,
            hop_label="Hop A→B",
        )
        for snap in rapid_snaps:
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )

        log.info(
            "[Hop B→C] Drain: wait MGR last_synced=%s on Site B, then list snaps on Site C",
            latest_rapid,
        )
        _log_mgr_status(mirror_bc, client_b, fs_name, mirror_path, "Hop B→C")
        _wait_snap_synced(
            mirror_bc,
            client_b,
            fs_name,
            mirror_path,
            latest_rapid,
            hop_label="Hop B→C",
        )
        for snap in rapid_snaps:
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase B PASSED — rapid snaps present on Site B and Site C; "
            "checksum Site A↔C OK"
        )

        # ==================== Phase C — downstream disconnect ====================
        log.info("=" * 60)
        log.info(
            "Phase C — block hop B→C (Site C peer IPs) on Site B mirror hosts, "
            "restart B mirror to drop live MDS sessions, create "
            "S_phaseC_1..%s on Site A, assert B has them / C does not, "
            "remove test firewall only, then MGR-polled catch-up + checksum",
            phase_c_snap_count,
        )
        log.info("=" * 60)
        peer_ips_c, mon_ips_c = _discover_peer_block_ips(
            client_c, fs_util_c, site_c, "Site C"
        )
        # Keep this list until finally so a mid-phase failure still cleans up.
        blocked_mirror_hosts = _discover_mirror_daemon_hosts(
            client_b, site_b, mirrors_b, "Site B"
        )
        _block_site_c_from_b_mirrors(blocked_mirror_hosts, peer_ips_c, mon_ips_c)
        # Mon-only DROP is not enough: existing MDS sessions to C keep syncing.
        # Restart Site B cephfs-mirror under the block so B→C sockets die and
        # cannot re-form (A→B stays up — Site A's mirror pushes to B).
        log.info(
            "[Site B] Restarting cephfs-mirror under Site C peer block to drop "
            "live B→C MDS sessions before outage snaps"
        )
        _restart_mirror_daemon(
            client_b,
            mirrors_b,
            site_b,
            site_label="Site B (Phase C outage arm)",
        )
        # Do not require MGR idle here — under peer block the daemon may sit in
        # a non-idle error/retry state. Daemon-up + mon DROP is the arming gate.
        _log_mgr_status(
            mirror_bc, client_b, fs_name, mirror_path, "Hop B→C post-block armed"
        )

        phase_c_snaps = []
        for i in range(1, phase_c_snap_count + 1):
            snap = "S_phaseC_%s" % i
            phase_c_snaps.append(snap)
            log.info(
                "[Site A] Creating outage snap %s after B→C peer block is armed "
                "(mons unreachable + mirror restarted)",
                snap,
            )
            _write_payload(
                client_a,
                mount_a,
                mirror_path,
                "phase_c_%s" % i,
                site_label="Site A",
            )
            _create_snap(client_a, mount_a, mirror_path, snap, site_label="Site A")
            # 2) Appear on B (MGR + mount) — poll status, no wall-clock sleep.
            _wait_snap_synced(
                mirror_ab,
                client_a,
                fs_name,
                mirror_path,
                snap,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )
            # 3) Must NOT appear on C while outage is active.
            _assert_snap_absent_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )
            _assert_mgr_last_synced_not(
                mirror_bc,
                client_b,
                fs_name,
                mirror_path,
                set(phase_c_snaps),
                hop_label="Hop B→C",
            )

        log.info(
            "[Site C] Final outage assertion: none of %s present on sink mount",
            phase_c_snaps,
        )
        for snap in phase_c_snaps:
            _assert_snap_absent_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        # 4) Remove only the dedicated test firewall table/chain.
        log.info(
            "[Site B] Removing test firewall (%s / %s) only — then catch-up",
            NFT_TABLE,
            IPTABLES_CHAIN,
        )
        _unblock_site_c_from_b_mirrors(blocked_mirror_hosts, mon_ips=mon_ips_c)

        # 5) C catches up automatically — poll MGR status (no fixed sleep).
        latest_phase_c = phase_c_snaps[-1]
        log.info(
            "[Hop B→C] Post-restore catch-up: poll MGR until last_synced=%s "
            "(%s outage snaps)",
            latest_phase_c,
            len(phase_c_snaps),
        )
        _wait_snap_synced(
            mirror_bc,
            client_b,
            fs_name,
            mirror_path,
            latest_phase_c,
            hop_label="Hop B→C",
        )
        for snap in phase_c_snaps:
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        # 6) Source vs target checksum manifests.
        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase C PASSED — Site C caught up without re-bootstrap (%s snaps); "
            "checksum Site A↔C OK",
            len(phase_c_snaps),
        )
        # Firewall already removed; finally remains an idempotent safety net.

        # ==================== Phase D — dual-role restart on B ====================
        # Distinguish routine idle restart vs restart during active sync.
        log.info("=" * 60)
        log.info(
            "Phase D — Site B cephfs-mirror restart: "
            "D.1 idle sanity, D.2 mid-sync (state=syncing / current_syncing_snap)"
        )
        log.info("=" * 60)

        # ----- D.1 Routine restart while idle (sanity only) -----
        log.info(
            "[Phase D.1] IDLE restart sanity — prove restart when MGR is idle "
            "(not mid-sync)"
        )
        _wait_mgr_idle(mirror_ab, client_a, fs_name, mirror_path, hop_label="Hop A→B")
        _wait_mgr_idle(mirror_bc, client_b, fs_name, mirror_path, hop_label="Hop B→C")
        _log_mgr_status(
            mirror_ab, client_a, fs_name, mirror_path, "Hop A→B pre-idle-restart"
        )
        _log_mgr_status(
            mirror_bc, client_b, fs_name, mirror_path, "Hop B→C pre-idle-restart"
        )
        _restart_mirror_daemon(
            client_b, mirrors_b, site_b, site_label="Site B (D.1 idle)"
        )
        _wait_mgr_idle(mirror_ab, client_a, fs_name, mirror_path, hop_label="Hop A→B")
        _wait_mgr_idle(mirror_bc, client_b, fs_name, mirror_path, hop_label="Hop B→C")
        log.info("[Phase D.1] PASSED — idle restart recovered to MGR idle on both hops")

        # ----- D.2 Restart during active sync (primary proof) -----
        # 1) Let A→B complete. 2) When B→C starts syncing, restart Site B.
        log.info(
            "[Phase D.2] ACTIVE-SYNC restart — let A→B complete, then restart "
            "Site B once Hop B→C shows state=syncing / current_syncing_snap"
        )
        active_snap = None
        active_hop = None
        for attempt in range(1, 5):
            active_snap = "S_d_active_%s" % attempt
            _write_payload_for_active_sync(
                client_a,
                mount_a,
                mirror_path,
                "phase_d_active_%s" % attempt,
                site_label="Site A",
                scale=attempt,
            )
            _create_snap(
                client_a, mount_a, mirror_path, active_snap, site_label="Site A"
            )
            # Step 1: A→B must finish so B has the snap / data for B→C.
            log.info(
                "[Phase D.2] Attempt %s — waiting for A→B to complete for %s",
                attempt,
                active_snap,
            )
            _wait_snap_synced(
                mirror_ab,
                client_a,
                fs_name,
                mirror_path,
                active_snap,
                hop_label="Hop A→B",
            )
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, active_snap, site_label="Site B"
            )
            # Step 2: as soon as B→C starts syncing, restart Site B.
            try:
                active_hop, _ = _catch_bc_active_sync_before_restart(
                    mirror_bc,
                    client_b,
                    fs_name,
                    mirror_path,
                    active_snap,
                    timeout=900,
                    interval=1,
                )
                break
            except CommandFailed as exc:
                log.warning(
                    "[Phase D.2] Attempt %s: A→B completed but missed B→C "
                    "mid-sync window (%s); retrying with another 10 GiB snap",
                    attempt,
                    exc,
                )
                active_snap = None
                active_hop = None
        if not active_snap or not active_hop:
            raise CommandFailed(
                "[Phase D.2] Could not observe MGR active sync on Hop B→C "
                "after A→B complete — test would only prove idle restart"
            )

        _log_mgr_status(
            mirror_bc, client_b, fs_name, mirror_path, "Hop B→C pre-active-restart"
        )
        log.info(
            "[Phase D.2] A→B complete; Restarting Site B WHILE %s is actively "
            "syncing %s (mid-sync proof, not idle restart)",
            active_hop,
            active_snap,
        )
        _restart_mirror_daemon(
            client_b, mirrors_b, site_b, site_label="Site B (D.2 active-sync)"
        )

        # Post-restart: B→C must finish the interrupted mid-sync snap.
        _wait_snap_synced(
            mirror_bc,
            client_b,
            fs_name,
            mirror_path,
            active_snap,
            hop_label="Hop B→C",
        )
        _wait_snap_on_mount(
            client_c, mount_c, mirror_path, active_snap, site_label="Site C"
        )

        _write_payload(
            client_a, mount_a, mirror_path, "phase_d_post", site_label="Site A"
        )
        _create_snap(client_a, mount_a, mirror_path, "S_d_post", site_label="Site A")
        log.info(
            "[Phase D.2] Drain: wait MGR last_synced=S_d_post on both hops, "
            "then list snaps %s and S_d_post on mounts (do not exact-match "
            "older last_synced names)",
            active_snap,
        )
        _wait_snap_synced(
            mirror_ab,
            client_a,
            fs_name,
            mirror_path,
            "S_d_post",
            hop_label="Hop A→B",
        )
        for snap in (active_snap, "S_d_post"):
            _wait_snap_on_mount(
                client_b, mount_b, mirror_path, snap, site_label="Site B"
            )
        _wait_snap_synced(
            mirror_bc,
            client_b,
            fs_name,
            mirror_path,
            "S_d_post",
            hop_label="Hop B→C",
        )
        for snap in (active_snap, "S_d_post"):
            _wait_snap_on_mount(
                client_c, mount_c, mirror_path, snap, site_label="Site C"
            )

        _verify_checksum(
            mirror_ab,
            client_c,
            client_a,
            mount_a,
            mirror_path,
            fs_name,
            source_site="Site A",
            target_site="Site C",
        )
        log.info(
            "Phase D PASSED — D.1 idle restart sanity + D.2 mid-sync restart "
            "on %s (observed syncing/current_syncing_snap) recovered; "
            "checksum Site A↔C OK",
            active_hop,
        )

        # ==================== Phase E — OPTIONAL / DESTRUCTIVE ====================
        if not enable_phase_e_failover:
            log.info("=" * 60)
            log.info(
                "Phase E SKIPPED — enable_phase_e_failover=false "
                "(peer_remove A→B is topology-changing / destructive)"
            )
            log.info("=" * 60)
        else:
            log.info("=" * 60)
            log.warning(
                "Phase E ENABLED — DESTRUCTIVE / topology-changing: "
                "peer_remove hop A→B; Site B becomes origin for B→C. "
                "teardown_mode=%s",
                phase_e_teardown_mode,
            )
            log.info("=" * 60)
            log.info(
                "[Hop A→B] Removing peer uuid=%s on Site A (Site B becomes new origin)",
                peer_uuid_ab,
            )
            if not mirror_ab.remove_snapshot_mirror_peer(
                client_a, fs_name, peer_uuid_ab
            ):
                raise CommandFailed(
                    "[Hop A→B] Failed to peer_remove on Site A (uuid=%s)" % peer_uuid_ab
                )
            ab_peer_removed_by_phase_e = True
            peer_uuid_ab = None
            if phase_e_teardown_mode == "require_redeploy":
                require_cluster_redeploy = True
            log.info("[Hop A→B] Peer removed; validating Site B → Site C only")

            for i in (1, 2):
                snap = "S_failover_%s" % i
                log.info(
                    "[Site B] Failover snap %s (new origin); validate hop B→C to Site C",
                    snap,
                )
                _write_payload(
                    client_b,
                    mount_b,
                    mirror_path,
                    "phase_e_%s" % i,
                    site_label="Site B",
                )
                _create_snap(client_b, mount_b, mirror_path, snap, site_label="Site B")
                _wait_snap_synced(
                    mirror_bc,
                    client_b,
                    fs_name,
                    mirror_path,
                    snap,
                    hop_label="Hop B→C",
                )
                _wait_snap_on_mount(
                    client_c, mount_c, mirror_path, snap, site_label="Site C"
                )

            _verify_checksum(
                mirror_bc,
                client_c,
                client_b,
                mount_b,
                mirror_path,
                fs_name,
                source_site="Site B",
                target_site="Site C",
            )
            log.info(
                "Phase E PASSED — Site B→Site C continues after A peer_remove; "
                "checksum Site B↔C OK"
            )

        log.info(
            "TC-CS-001 cascading setup ALL PHASES PASSED "
            "(Sites A=ceph1, B=ceph2, C=ceph3; phase_e=%s)",
            enable_phase_e_failover,
        )
        return 0

    except Exception as e:
        log.error("Cascading setup test failed: %s\n%s", e, traceback.format_exc())
        return 1

    finally:
        log.info("[Cleanup] Starting cascading setup teardown on Sites A/B/C")
        # Always remove the dedicated test firewall first, even if assertions failed.
        # Skip connectivity verify here so cleanup cannot itself leave the block in place.
        try:
            if blocked_mirror_hosts:
                log.info(
                    "[Cleanup] Removing test firewall on Site B mirror hosts %s",
                    [getattr(h, "hostname", str(h)) for h in blocked_mirror_hosts],
                )
                _unblock_site_c_from_b_mirrors(blocked_mirror_hosts, mon_ips=None)
        except Exception as e:
            log.warning("[Site B] firewall cleanup failed: %s", e)

        # Phase E topology restore / redeploy gate — never leave a silent half-cascade.
        try:
            if ab_peer_removed_by_phase_e:
                if phase_e_teardown_mode == "recreate_peer" and clients_a and clients_b:
                    peer_uuid_ab = _recreate_ab_peer(
                        mirror_ab,
                        clients_a[0],
                        clients_b[0],
                        fs_name,
                    )
                elif phase_e_teardown_mode == "require_redeploy":
                    require_cluster_redeploy = True
                    log.error(
                        "[DESTRUCTIVE teardown] Phase E removed A→B peer and "
                        "phase_e_teardown_mode=require_redeploy — do NOT reuse this "
                        "cascade. Destroy and redeploy the test clusters before the "
                        "next suite/run. Skipping silent peer recreate."
                    )
        except Exception as e:
            log.error(
                "[DESTRUCTIVE teardown] Failed to restore A→B after Phase E: %s — "
                "clusters may be left with a broken cascade; redeploy recommended",
                e,
            )
            require_cluster_redeploy = True

        for site_label, client, mount in (
            ("Site A", clients_a[0] if clients_a else None, mount_a),
            ("Site B", clients_b[0] if clients_b else None, mount_b),
            ("Site C", clients_c[0] if clients_c else None, mount_c),
        ):
            if not client or not mount:
                continue
            try:
                log.info("[%s] Unmounting %s", site_label, mount)
                client.exec_command(sudo=True, cmd="umount %s" % mount, check_ec=False)
                client.exec_command(sudo=True, cmd="rm -rf %s" % mount, check_ec=False)
            except Exception as e:
                log.warning("[%s] Mount cleanup failed on %s: %s", site_label, mount, e)

        if require_cluster_redeploy:
            log.error(
                "[Cleanup] require_redeploy after Phase E — removing mirrored paths "
                "but NOT pretending the cascade is healthy. Redeploy clusters."
            )

        try:
            if mirror_path and clients_a and clients_b:
                log.info("[Hop A→B] Removing mirrored path %s on Site A", mirror_path)
                mirror_ab.remove_path_from_mirroring(clients_a[0], fs_name, mirror_path)
                log.info("[Hop B→C] Removing mirrored path %s on Site B", mirror_path)
                mirror_bc.remove_path_from_mirroring(clients_b[0], fs_name, mirror_path)
        except Exception as e:
            log.warning("[Cleanup] Path remove failed: %s", e)

        try:
            # After recreate_peer, peer_uuid_ab is restored so both hops tear down symmetrically.
            if peer_uuid_ab and clients_a:
                log.info("[Hop A→B] Removing peer uuid=%s", peer_uuid_ab)
                mirror_ab.remove_snapshot_mirror_peer(
                    clients_a[0], fs_name, peer_uuid_ab
                )
            elif ab_peer_removed_by_phase_e and not peer_uuid_ab:
                log.warning(
                    "[Hop A→B] No peer uuid to remove after Phase E "
                    "(recreate skipped or failed) — cascade may be incomplete"
                )
        except Exception as e:
            log.warning("[Hop A→B] Peer cleanup failed: %s", e)

        try:
            if clients_b:
                peer_bc = mirror_bc.get_peer_uuid_by_name(clients_b[0], fs_name)
                if peer_bc:
                    log.info("[Hop B→C] Removing peer uuid=%s on Site B", peer_bc)
                    mirror_bc.remove_snapshot_mirror_peer(
                        clients_b[0], fs_name, peer_bc
                    )
        except Exception as e:
            log.warning("[Hop B→C] Peer cleanup failed: %s", e)
