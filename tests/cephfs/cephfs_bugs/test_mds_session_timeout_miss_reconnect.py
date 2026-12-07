"""
CEPH-83633563 — IBMCEPH-21914 / tracker #83081

A libcephfs client with a session timeout (NFS-Ganesha) that misses MDS
reconnect holds the rank in up:clientreplay until session_autoclose.

Oracle (product fix present):
  rank leaves clientreplay well before session_autoclose.
Oracle (unfixed build):
  stall is about session_autoclose (~300s). Return failure unless
  config allow_unfixed is true (baseline documentation only).
"""

import json
import time
import traceback

from utility.log import Log

log = Log(__name__)

TC = "CEPH-83633563"


def _exec(node, cmd, timeout=120, check_ec=True):
    out, err = node.exec_command(
        sudo=True, cmd=cmd, timeout=timeout, check_ec=check_ec
    )
    text = out if isinstance(out, str) else (out or b"").decode(errors="replace")
    return (text or "").strip(), err


def _ganesha_pid(nfs_node):
    for cmd in ("pgrep -x ganesha.nfsd", "pgrep -n ganesha"):
        out, _ = _exec(nfs_node, cmd, check_ec=False)
        pid = (out.splitlines() or [""])[0].strip()
        if pid.isdigit():
            return pid
    return ""


def _active_mds(client, fs_name):
    out, _ = _exec(client, f"ceph fs status {fs_name} -f json", check_ec=False)
    try:
        data = json.loads(out)
    except json.JSONDecodeError:
        data = {}
    for mds in data.get("mdsmap") or []:
        state = str(mds.get("state") or "")
        if state.startswith("active"):
            return mds.get("name") or mds.get("rank")
    # Fallback: first rank name from plain status is handled by caller
    return None


def run(ceph_cluster, **kw):
    """Stall Ganesha across MDS reconnect and measure clientreplay duration."""
    config = kw.get("config") or {}
    fs_name = config.get("fs_name", "cephfs")
    stall_secs = int(config.get("stall_secs", 55))
    allow_unfixed = bool(config.get("allow_unfixed", False))
    nfs_node = None
    pid = ""
    client = None
    try:
        log.info("Running %s (IBMCEPH-21914 / tracker 83081)", TC)
        nfs_nodes = ceph_cluster.get_ceph_objects("nfs")
        clients = ceph_cluster.get_ceph_objects("client")
        if not nfs_nodes or not clients:
            log.error("Need at least one nfs node and one client")
            return 1
        nfs_node = nfs_nodes[0]
        client = clients[0]
        pid = _ganesha_pid(nfs_node)
        if not pid:
            log.error("nfs-ganesha is not running on %s", nfs_node.node.hostname)
            return 1

        autoclose_txt, _ = _exec(client, "ceph config get mds session_autoclose")
        try:
            autoclose = int(float(autoclose_txt or "300"))
        except ValueError:
            autoclose = 300
        log.info("session_autoclose=%s stall_secs=%s", autoclose, stall_secs)

        mds_name = _active_mds(client, fs_name)
        if not mds_name:
            log.error("Could not resolve an active MDS for fs %s", fs_name)
            return 1

        log.info("SIGSTOP ganesha pid %s on %s", pid, nfs_node.node.hostname)
        _exec(nfs_node, f"kill -STOP {pid}")
        time.sleep(stall_secs)
        log.info("Failing MDS %s", mds_name)
        _exec(client, f"ceph mds fail {mds_name}")
        log.info("SIGCONT ganesha pid %s", pid)
        _exec(nfs_node, f"kill -CONT {pid}", check_ec=False)
        pid = ""

        deadline = time.time() + autoclose + 90
        start = time.time()
        last = ""
        while time.time() < deadline:
            last, _ = _exec(
                client, f"ceph fs status {fs_name}", timeout=60, check_ec=False
            )
            if "clientreplay" not in last:
                elapsed = int(time.time() - start)
                log.info("Rank left clientreplay after %ss", elapsed)
                limit = int(autoclose * 0.75)
                if elapsed >= limit:
                    msg = (
                        f"clientreplay lasted {elapsed}s "
                        f"(>= 75% of session_autoclose {autoclose}). "
                        "Matches unfixed #83081."
                    )
                    if allow_unfixed:
                        log.warning(msg + " allow_unfixed=true, treating as baseline.")
                        return 0
                    log.error(msg)
                    return 1
                return 0
            time.sleep(10)

        log.error("Still in clientreplay after timeout. Last status:\n%s", last)
        return 1
    except Exception:
        log.error(traceback.format_exc())
        return 1
    finally:
        if nfs_node and pid:
            _exec(nfs_node, f"kill -CONT {pid}", check_ec=False)
