"""
CEPH-83633539 - MDS exportdir/peer_request must clear after cap-revoke stall + eviction.

Customer: IBMCEPH-18497 / IBMCEPHQE-26518 (related IBMCEPH-21072).
During multi-rank subtree migration, clients may stall on mclientcaps(revoke).
After eviction/blocklist, MDS must not leave exportdir/peer_request stuck
indefinitely (customer: peer still dispatched long after session removal).
"""

import json
import random
import string
import time
import traceback

from ceph.ceph import CommandFailed
from ceph.waiter import WaitUntil
from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log

log = Log(__name__)

STUCK_NEEDLES = (
    "exportdir",
    "peer_request",
    "failed to wrlock",
)


def _rand(n=6):
    alphabet = string.ascii_lowercase + string.digits
    return "".join(random.choice(alphabet) for _ in range(n))


def _ceph(client, cmd, check_ec=True, timeout=120):
    return client.exec_command(sudo=True, cmd=cmd, check_ec=check_ec, timeout=timeout)


def _active_by_rank(client, fs_name):
    out, _ = _ceph(client, f"ceph fs status {fs_name} -f json")
    rows = json.loads(out or "{}").get("mdsmap") or []
    by_rank = {}
    for row in rows:
        if row.get("state") == "active" and row.get("rank") is not None:
            by_rank[int(row["rank"])] = row.get("name")
    return by_rank


def _client_ids(client, mds_name):
    out, _ = _ceph(
        client, f"ceph tell mds.{mds_name} client ls --format json", check_ec=False
    )
    try:
        rows = json.loads(out or "[]")
    except Exception:
        return []
    ids = []
    for row in rows or []:
        cid = row.get("id")
        if cid is not None:
            ids.append(int(cid))
    return ids


def _ops_blob(client, mds_names):
    blobs = []
    for name in mds_names:
        out, _ = _ceph(
            client,
            f"ceph tell mds.{name} dump_ops_in_flight --format json",
            check_ec=False,
            timeout=60,
        )
        blobs.append((name, out or ""))
        out2, _ = _ceph(
            client,
            f"ceph tell mds.{name} dump_ops_in_flight",
            check_ec=False,
            timeout=60,
        )
        if out2:
            blobs.append((name + ":text", out2))
    return blobs


def _stuck_export_ops(client, mds_names):
    hits = []
    for name, blob in _ops_blob(client, mds_names):
        low = blob.lower()
        if any(n in low for n in STUCK_NEEDLES):
            hits.append((name, blob[:2500]))
    return hits


def _health_has_slow_export(client):
    out, _ = _ceph(client, "ceph health detail", check_ec=False)
    text = out or ""
    if "MDS_SLOW_REQUEST" not in text:
        return False
    low = text.lower()
    return any(n in low for n in ("exportdir", "peer_request", "wrlock"))


def run(ceph_cluster, **kw):
    """
    CEPH-83633539 — exportdir/peer_request clears after revoke stall + eviction.

    Steps:
      1. Archive crashes; ensure FS; max_mds=2
      2. Fuse-mount; create pin dir; open FD / write load; pin to rank 1
      3. Shorten session_autoclose; SIGSTOP client processes holding caps
      4. Evict MDS client session(s)
      5. SIGCONT leftover; wait until dump_ops_in_flight has no exportdir/peer_request
      6. Assert health has no stuck export slow-request; remount/IO OK
    """
    fs_util = None
    client1 = None
    mount = None
    default_fs = None
    original_max_mds = None
    saved_autoclose = None
    hold_pid = None
    stopped = False

    try:
        tc = "CEPH-83633539"
        log.info("Running %s mds exportdir cap-revoke + eviction", tc)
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
            log.error("Need ≥1 client")
            return 1
        fs_util.prepare_clients(clients, build)
        fs_util.auth_list(clients)
        client1 = clients[0]
        default_fs = "cephfs" if not erasure else "cephfs-ec"
        if not fs_util.get_fs_info(client1, default_fs):
            fs_util.create_fs(client1, default_fs)

        clear_deadline = int(config.get("clear_deadline_sec", 180))
        autoclose = str(config.get("session_autoclose", "30"))
        pin_settle = int(config.get("pin_settle_sec", 20))

        _ceph(client1, "ceph crash archive-all", check_ec=False)

        out, _ = _ceph(client1, f"ceph fs get {default_fs} -f json")
        try:
            original_max_mds = json.loads(out).get("mdsmap", {}).get("max_mds")
        except Exception:
            original_max_mds = None
        _ceph(client1, f"ceph fs set {default_fs} max_mds 2")
        for _ in WaitUntil(timeout=120, interval=5):
            ranks = _active_by_rank(client1, default_fs)
            if 0 in ranks and 1 in ranks:
                break
        else:
            raise CommandFailed("Did not get two active MDS ranks")

        try:
            fs_json = json.loads(
                _ceph(client1, f"ceph fs get {default_fs} -f json")[0] or "{}"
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
        _ceph(
            client1,
            f"ceph fs set {default_fs} session_autoclose {autoclose}",
        )

        mounting_dir = _rand()
        mount = f"/mnt/cephfs_fuse_{mounting_dir}_export/"
        pin_dir = f"export_pin_{_rand()}"
        fs_util.fuse_mount([client1], mount, extra_params=f" --client_fs {default_fs}")
        pin_path = f"{mount.rstrip('/')}/{pin_dir}"
        _ceph(client1, f"mkdir -p '{pin_path}'")
        # seed files + open hold so caps stay issued across export
        _ceph(
            client1,
            f"dd if=/dev/urandom of='{pin_path}/blob' bs=1M count=8 status=none",
        )
        out, _ = _ceph(
            client1,
            (
                f'nohup python3 -c "import time; '
                f"f=open('{pin_path}/blob','rb'); f.read(1); "
                f"open('/tmp/export_hold.ready','w').write('opened'); "
                f'time.sleep(3600)" >/tmp/export_hold.log 2>&1 & echo $!'
            ),
        )
        hold_pid = (out or "").strip().splitlines()[-1].strip()
        for _ in WaitUntil(timeout=30, interval=1):
            ready, _ = _ceph(
                client1,
                "test -f /tmp/export_hold.ready && echo ok || true",
                check_ec=False,
            )
            if "ok" in (ready or ""):
                break
        else:
            raise CommandFailed("Hold-open did not become ready")

        log.info("Pinning %s to rank 1 to drive exportdir", pin_path)
        _ceph(client1, f"setfattr -n ceph.dir.pin -v 1 '{pin_path}'")
        time.sleep(pin_settle)
        # extra metadata churn while pin migrates
        _ceph(
            client1,
            f"bash -c 'for i in $(seq 1 50); do echo $i > {pin_path}/f_$i; done'",
            check_ec=False,
        )

        ranks = _active_by_rank(client1, default_fs)
        mds_names = [n for n in ranks.values() if n]
        log.info("Active ranks=%s", ranks)

        # Stall client response to revoke by SIGSTOP fuse/python holders
        log.info("SIGSTOP hold pid=%s to stall cap revoke acks", hold_pid)
        _ceph(client1, f"kill -STOP {hold_pid}", check_ec=False)
        stopped = True
        time.sleep(5)

        # Evict all sessions on both ranks (customer path: unresponsive clients)
        for mds in mds_names:
            for cid in _client_ids(client1, mds):
                log.info("Evicting client.%s via mds.%s", cid, mds)
                _ceph(
                    client1,
                    f"ceph tell mds.{mds} client evict id={cid}",
                    check_ec=False,
                )

        # Allow autoclose window + MDS cleanup
        time.sleep(max(5, int(float(autoclose) / 2)))

        # Resume local process so remount/cleanup can proceed later
        if hold_pid:
            _ceph(client1, f"kill -CONT {hold_pid}", check_ec=False)
            stopped = False
            _ceph(client1, f"kill -TERM {hold_pid}", check_ec=False)
            hold_pid = None

        log.info(
            "Waiting up to %ss for exportdir/peer_request ops to clear after eviction",
            clear_deadline,
        )
        deadline = time.time() + clear_deadline
        last_hits = []
        while time.time() < deadline:
            last_hits = _stuck_export_ops(client1, mds_names)
            if not last_hits:
                log.info("No stuck exportdir/peer_request in dump_ops_in_flight")
                break
            log.warning(
                "Still seeing export/peer ops on %s (sample):\n%s",
                last_hits[0][0],
                last_hits[0][1][:500],
            )
            time.sleep(10)
        else:
            raise CommandFailed(
                f"exportdir/peer_request still in-flight {clear_deadline}s after "
                f"client eviction (IBMCEPH-18497 MDS-side gap):\n{last_hits[0][1][:1500]}"
            )

        if _health_has_slow_export(client1):
            detail, _ = _ceph(client1, "ceph health detail", check_ec=False)
            raise CommandFailed(
                "MDS_SLOW_REQUEST still references export/peer after eviction:\n"
                + (detail or "")[:1500]
            )

        # Remount and prove FS usable
        _ceph(
            client1,
            f"fusermount -u '{mount.rstrip('/')}' || umount '{mount}'",
            check_ec=False,
        )
        time.sleep(2)
        fs_util.fuse_mount([client1], mount, extra_params=f" --client_fs {default_fs}")
        probe = f"{mount.rstrip('/')}/post_export_probe"
        _ceph(client1, f"echo ok > '{probe}' && cat '{probe}' && rm -f '{probe}'")

        crashes = fs_util.get_crash_ls_new(client1)
        if crashes:
            raise CommandFailed(f"Unexpected crashes after export/evict: {crashes}")

        log.info("TEST PASSED | %s | export ops cleared after eviction", tc)
        return 0
    except Exception as exc:
        log.error("%s", exc)
        log.error(traceback.format_exc())
        return 1
    finally:
        if client1 and stopped and hold_pid:
            _ceph(client1, f"kill -CONT {hold_pid}", check_ec=False)
        if client1 and hold_pid:
            _ceph(client1, f"kill -TERM {hold_pid}", check_ec=False)
        if client1:
            _ceph(
                client1,
                "rm -f /tmp/export_hold.ready /tmp/export_hold.log",
                check_ec=False,
            )
            _ceph(
                client1,
                "pkill -f '/tmp/export_hold|export_pin_' || true",
                check_ec=False,
            )
        if client1 and saved_autoclose is not None and default_fs:
            _ceph(
                client1,
                f"ceph fs set {default_fs} session_autoclose {saved_autoclose}",
                check_ec=False,
            )
        if client1 and default_fs and original_max_mds is not None:
            _ceph(
                client1,
                f"ceph fs set {default_fs} max_mds {original_max_mds}",
                check_ec=False,
            )
        if fs_util and client1 and mount:
            try:
                fs_util.client_clean_up(
                    "umount", fuse_clients=[client1], mounting_dir=mount
                )
            except Exception as cleanup_exc:
                log.warning("cleanup umount: %s", cleanup_exc)
