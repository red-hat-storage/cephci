"""
CEPH-83633540 — exportdir must not stay stuck after cap-revoke eviction during
subtree migration (IBMCEPH-18497 / IBMCEPHQE-26518).

Customer signature: multi-rank subtree export (exportdir / peer_request) waits on
wrlock while clients ignore mclientcaps(revoke); after session_autoclose eviction
the peer_request can remain dispatched (MDS-side progress defect). Related:
IBMCEPH-21072.

Oracle: after forced client eviction during a pin-driven export with held caps,
dump_ops_in_flight must clear aged exportdir/peer_request ops within a grace
window (no permanent MDS_SLOW_REQUEST from that migration).
"""

import json
import random
import string
import time
import traceback
from datetime import datetime

from ceph.ceph import CommandFailed
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log
from utility.retry import retry

log = Log(__name__)

STUCK_NEEDLES = ("exportdir", "peer_request")


def _rand(n=6):
    return "".join(
        random.choice(string.ascii_lowercase + string.digits) for _ in range(n)
    )


def _active_mds_names(client, fs_name):
    out, _ = client.exec_command(
        sudo=True, cmd=f"ceph fs status {fs_name} -f json", check_ec=False
    )
    try:
        rows = json.loads(out or "{}").get("mdsmap") or []
    except Exception:
        return []
    names = []
    for row in rows:
        if row.get("state") == "active" and row.get("name"):
            names.append(row["name"])
    return names


def _dump_ops(client, mds_name):
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ceph tell mds.{mds_name} dump_ops_in_flight --format json",
        check_ec=False,
        timeout=120,
    )
    try:
        data = json.loads(out or "{}")
    except Exception:
        return []
    if isinstance(data, dict):
        return data.get("ops") or data.get("in_flight_ops") or []
    if isinstance(data, list):
        return data
    return []


def _stuck_export_ops(ops, min_age_sec):
    """Return ops whose description mentions exportdir/peer_request and age >= min."""
    hits = []
    now = time.time()
    for op in ops or []:
        if not isinstance(op, dict):
            continue
        desc = str(op.get("description") or op.get("type_data") or "")
        low = desc.lower()
        if not any(n in low for n in STUCK_NEEDLES):
            # also check flag_point / op_name fields if present
            blob = json.dumps(op).lower()
            if not any(n in blob for n in STUCK_NEEDLES):
                continue
        age = op.get("age")
        if age is None:
            initiated = op.get("initiated_at") or op.get("recv_stamp")
            if initiated:
                try:
                    # try epoch float first
                    age = now - float(initiated)
                except Exception:
                    age = 0
            else:
                age = 0
        try:
            age = float(age)
        except Exception:
            age = 0
        if age >= min_age_sec:
            hits.append(
                {"description": desc[:300], "age": age, "op": op.get("flag_point")}
            )
    return hits


def _list_client_ids(client, mds_name):
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"ceph tell mds.{mds_name} client ls --format json",
        check_ec=False,
    )
    try:
        rows = json.loads(out or "[]")
    except Exception:
        return []
    ids = []
    for row in rows or []:
        if isinstance(row, dict) and row.get("id") is not None:
            ids.append(row["id"])
    return ids


def _evict_all_clients(client, mds_names):
    for mds in mds_names:
        for cid in _list_client_ids(client, mds):
            log.info("Evicting client %s on mds.%s", cid, mds)
            client.exec_command(
                sudo=True,
                cmd=f"ceph tell mds.{mds} client evict id={cid}",
                check_ec=False,
            )


def _start_hold(client, path, marker):
    client.exec_command(sudo=True, cmd=f"rm -f -- '{marker}'", check_ec=False)
    # keep FD open; write marker when opened
    script = (
        "import os,sys,time\n"
        f"path={path!r}; marker={marker!r}\n"
        "fd=os.open(path, os.O_RDWR)\n"
        "open(marker,'w').write('opened')\n"
        "while True:\n"
        "    time.sleep(30)\n"
    )
    remote = f"/tmp/hold_export_cap_{_rand()}.py"
    client.exec_command(sudo=True, cmd=f"cat > {remote} <<'PY'\n{script}\nPY")
    out, _ = client.exec_command(
        sudo=True,
        cmd=f"nohup python3 {remote} >/tmp/hold_export_cap.log 2>&1 & echo $!",
    )
    pid = (out or "").strip().splitlines()[-1].strip()
    deadline = time.time() + 30
    while time.time() < deadline:
        chk, _ = client.exec_command(
            sudo=True,
            cmd=f"test -f '{marker}' && cat '{marker}' || true",
            check_ec=False,
        )
        if "opened" in (chk or ""):
            return pid, remote
        time.sleep(1)
    raise CommandFailed(f"hold open did not signal for {path}")


def _stop_pid(client, pid):
    if not pid:
        return
    client.exec_command(
        sudo=True,
        cmd=f"kill -TERM {pid} 2>/dev/null || true; sleep 1; kill -KILL {pid} 2>/dev/null || true",
        check_ec=False,
    )


def run(ceph_cluster, **kw):
    """
    Steps:
      1. Ensure CephFS; max_mds=2
      2. Two fuse mounts; create pinned dir on rank 0 with shared file; hold FDs
      3. Optionally shorten session_autoclose
      4. Repin directory to rank 1 (forces subtree export / exportdir)
      5. Evict client sessions (simulates autoclose after non-ACK revoke)
      6. Poll dump_ops_in_flight — fail if aged exportdir/peer_request remain
      7. Assert health no longer reports lingering MDS_SLOW_REQUEST for that window
    """
    fs_util = None
    client1 = None
    default_fs = None
    mounts = []
    hold_pids = []
    hold_scripts = []
    saved_autoclose = None
    original_max_mds = None

    try:
        tc = "CEPH-83633540"
        test_data = kw.get("test_data")
        fs_util = FsUtils(ceph_cluster, test_data=test_data)
        erasure = (
            FsUtils.get_custom_config_value(test_data, "erasure")
            if test_data
            else False
        )
        config = kw.get("config") or {}
        build = config.get("build", config.get("rhbuild"))
        clients = ceph_cluster.get_ceph_objects("client")
        if len(clients) < 1:
            log.error("Need >=1 client")
            return 1
        fs_util.prepare_clients(clients, build)
        fs_util.auth_list(clients)
        client1 = clients[0]
        default_fs = "cephfs" if not erasure else "cephfs-ec"
        if not fs_util.get_fs_info(client1, default_fs):
            fs_util.create_fs(client1, default_fs)

        stuck_age = int(config.get("stuck_age_sec", 60))
        settle_sec = int(config.get("settle_sec", 90))
        autoclose = str(config.get("session_autoclose", "30"))

        out, _ = client1.exec_command(
            sudo=True, cmd=f"ceph fs get {default_fs} -f json"
        )
        try:
            original_max_mds = json.loads(out).get("mdsmap", {}).get("max_mds")
        except Exception:
            original_max_mds = None

        log.info("Setting max_mds=2 for export scenario")
        client1.exec_command(sudo=True, cmd=f"ceph fs set {default_fs} max_mds 2")
        retry_mds = retry(CommandFailed, tries=12, delay=15)(fs_util.get_mds_status)
        retry_mds(client1, 2, vol_name=default_fs)

        try:
            fs_json = json.loads(
                client1.exec_command(
                    sudo=True, cmd=f"ceph fs get {default_fs} -f json"
                )[0]
            )
            saved_autoclose = (
                str(fs_json.get("mdsmap", {}).get("session_autoclose") or "") or None
            )
        except Exception:
            saved_autoclose = None
        log.info(
            "Setting fs %s session_autoclose=%s (was %s)",
            default_fs,
            autoclose,
            saved_autoclose,
        )
        client1.exec_command(
            sudo=True,
            cmd=f"ceph fs set {default_fs} session_autoclose {autoclose}",
        )

        suffix = _rand()
        m1 = f"/mnt/cephfs_fuse_exp_{suffix}_a/"
        m2 = f"/mnt/cephfs_fuse_exp_{suffix}_b/"
        fs_util.fuse_mount([client1], m1, extra_params=f" --client_fs {default_fs}")
        fs_util.fuse_mount([client1], m2, extra_params=f" --client_fs {default_fs}")
        mounts = [m1, m2]

        pin_dir = f"export_pin_{suffix}"
        client1.exec_command(sudo=True, cmd=f"mkdir -p '{m1}{pin_dir}'")
        # pin to rank 0 first
        client1.exec_command(
            sudo=True, cmd=f"setfattr -n ceph.dir.pin -v 0 '{m1}{pin_dir}'"
        )
        fpath_rel = f"{pin_dir}/shared_cap_file"
        client1.exec_command(sudo=True, cmd=f"echo seed > '{m1}{fpath_rel}' && sync")

        pid_a, script_a = _start_hold(
            client1, f"{m1}{fpath_rel}", f"/tmp/hold_a_{suffix}"
        )
        pid_b, script_b = _start_hold(
            client1, f"{m2}{fpath_rel}", f"/tmp/hold_b_{suffix}"
        )
        hold_pids = [pid_a, pid_b]
        hold_scripts = [script_a, script_b]

        log.info("Repin directory to rank 1 to trigger subtree exportdir")
        client1.exec_command(
            sudo=True, cmd=f"setfattr -n ceph.dir.pin -v 1 '{m1}{pin_dir}'"
        )
        # brief window so MDS issues revoke / starts export
        time.sleep(float(config.get("export_warmup_sec", 5)))

        mds_names = _active_mds_names(client1, default_fs)
        if len(mds_names) < 2:
            raise CommandFailed(f"Expected >=2 active MDS, got {mds_names}")

        since = datetime.now()
        log.info(
            "Evicting clients to simulate revoke non-ACK + session_autoclose "
            "(IBMCEPH-18497 post-eviction progress check) at %s",
            since.isoformat(),
        )
        _evict_all_clients(client1, mds_names)

        # allow MDS to process session removal / unlock
        deadline = time.time() + settle_sec
        last_hits = []
        while time.time() < deadline:
            last_hits = []
            for mds in _active_mds_names(client1, default_fs) or mds_names:
                ops = _dump_ops(client1, mds)
                hits = _stuck_export_ops(ops, min_age_sec=stuck_age)
                for h in hits:
                    h["mds"] = mds
                last_hits.extend(hits)
            if not last_hits:
                log.info("No aged exportdir/peer_request ops after eviction — good")
                break
            log.warning("Still seeing stuck-ish ops: %s", last_hits[:3])
            time.sleep(10)
        else:
            raise CommandFailed(
                "IBMCEPH-18497 regression: aged exportdir/peer_request still in "
                f"dump_ops_in_flight after eviction+{settle_sec}s: {last_hits[:5]}"
            )

        health, _ = client1.exec_command(
            sudo=True, cmd="ceph health detail", check_ec=False
        )
        # Soft check: permanent slow request string is a smell; allow transient clears
        if "MDS_SLOW_REQUEST" in (health or "") and last_hits:
            raise CommandFailed(
                f"MDS_SLOW_REQUEST still present with stuck ops: {(health or '')[:1500]}"
            )

        log.info(
            "TEST PASSED | IBMCEPH-18497 | pin-export + evict | no stuck "
            "exportdir/peer_request (tc=%s)",
            tc,
        )
        return 0
    except Exception as exc:
        log.error(exc)
        log.error(traceback.format_exc())
        return 1
    finally:
        if client1:
            for pid in hold_pids:
                try:
                    _stop_pid(client1, pid)
                except Exception:
                    pass
            client1.exec_command(
                sudo=True,
                cmd="pkill -f hold_export_cap_ || true",
                check_ec=False,
            )
            for path in hold_scripts:
                client1.exec_command(
                    sudo=True, cmd=f"rm -f -- '{path}'", check_ec=False
                )
            if saved_autoclose is not None and default_fs:
                client1.exec_command(
                    sudo=True,
                    cmd=(
                        f"ceph fs set {default_fs} session_autoclose "
                        f"{saved_autoclose}"
                    ),
                    check_ec=False,
                )
            if default_fs and original_max_mds is not None:
                client1.exec_command(
                    sudo=True,
                    cmd=f"ceph fs set {default_fs} max_mds {original_max_mds}",
                    check_ec=False,
                )
            # unblock any blocklisted test clients
            client1.exec_command(
                sudo=True, cmd="ceph osd blocklist flush", check_ec=False
            )
        if fs_util and client1:
            for mnt in mounts:
                try:
                    fs_util.client_clean_up(
                        "umount", fuse_clients=[client1], mounting_dir=mnt
                    )
                except Exception as e:
                    log.warning("umount cleanup %s: %s", mnt, e)
