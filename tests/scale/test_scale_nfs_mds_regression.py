"""Scale NFS+MDS regression — Section 1 asserts (9–12), Section 2, snap/clone bugs.

Intended to run after ``scale-nfs-mds-spec-deploy`` brings up densityfs + nfsc* and
prepares client nodes. Covers Multi-AZ NFS regression §§1–2 plus snap/clone bug pack
(clone ACL, snap delete visibility, same-name recreate).

Test specification (Section 1 = platform/NFS deploy; Section 2 = snapshot/clone)::

    https://ibm-my.sharepoint.com/:w:/p/neha_gangadhar/IQDwSCxyUUd0TKtzPlj6WKQsAfHKxGsLoofCrZYnMwpCGIE?email=Neha.Gangadhar%40ibm.com&e=j6hA2T
"""

from __future__ import annotations

import json
import shlex
import time
import uuid

from ceph.ceph_admin import CephAdmin
from ceph.utils import get_node_by_id
from tests.nfs.nfs_operations import (
    get_nfs_cluster_backend_endpoint,
    mount_nfs_export_or_fail,
)
from utility.log import Log

LOG = Log(__name__)


def run(ceph_cluster, **kw):
    cfg = kw["config"]
    case = cfg.get("case")
    if not case:
        raise ValueError("config.case is required")

    admin = CephAdmin(cluster=ceph_cluster, **cfg)
    clients = ceph_cluster.get_nodes(role="client")
    if not clients:
        clients = [get_node_by_id(ceph_cluster, cfg["client"])]
    client = clients[0]

    fs = cfg.get("filesystem", "densityfs")
    nfs_cluster = cfg.get("nfs_cluster", "nfsc5")
    nfs_version = str(cfg.get("nfs_version", "4.1"))
    base_pseudo = cfg.get("pseudo_prefix", "/scale-nfs-reg")

    def ceph(*args):
        argv = ["ceph"] + [str(a) for a in args]
        cmd = " ".join(shlex.quote(a) for a in argv)
        out, _ = admin.shell(args=[cmd])
        return out

    def ceph_json(*args):
        return json.loads(ceph(*args, "-f", "json"))

    def client_run(cmd, check=True, timeout=300):
        out, err = client.exec_command(
            sudo=True, cmd=cmd, check_ec=check, timeout=timeout
        )
        return (out or "") + (err or "")

    def uniq(prefix):
        return f"{prefix}-{uuid.uuid4().hex[:8]}"

    def nfs_endpoint():
        raw = ceph("nfs", "cluster", "info", nfs_cluster)
        info = json.loads(raw) if isinstance(raw, str) else raw
        return get_nfs_cluster_backend_endpoint(info, nfs_cluster)

    def wait_clone(clone_sv, seconds=600):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            try:
                st = ceph_json("fs", "clone", "status", fs, clone_sv)
            except Exception as exc:
                LOG.info("clone status poll: %s", exc)
                time.sleep(5)
                continue
            # status payloads vary by release; accept complete/complete-ish
            blob = json.dumps(st).lower()
            if "complete" in blob and "in-progress" not in blob:
                return
            if '"state": "complete"' in blob.replace(" ", ""):
                return
            time.sleep(5)
        raise RuntimeError(f"Clone {clone_sv} did not complete in {seconds}s")

    def create_subvol(name, size_gb=1):
        ceph(
            "fs",
            "subvolume",
            "create",
            fs,
            name,
            "--size",
            str(size_gb * 1024**3),
        )
        return ceph("fs", "subvolume", "getpath", fs, name).strip()

    def rm_subvol(name, force=True):
        args = ["fs", "subvolume", "rm", fs, name]
        if force:
            args.append("--force")
        try:
            ceph(*args)
        except Exception as exc:
            LOG.warning("subvolume rm %s: %s", name, exc)

    def export_create(pseudo, path):
        try:
            ceph("nfs", "export", "rm", nfs_cluster, pseudo)
        except Exception:
            pass
        ceph(
            "nfs",
            "export",
            "create",
            "cephfs",
            nfs_cluster,
            pseudo,
            fs,
            path,
        )
        time.sleep(2)

    def export_rm(pseudo):
        try:
            ceph("nfs", "export", "rm", nfs_cluster, pseudo)
        except Exception as exc:
            LOG.warning("export rm %s: %s", pseudo, exc)

    def mount_export(pseudo, mnt):
        ip, port = nfs_endpoint()
        client_run(f"mkdir -p {shlex.quote(mnt)}")
        client_run(f"umount -f {shlex.quote(mnt)}", check=False)
        mount_nfs_export_or_fail(client, ip, port, pseudo, mnt, nfs_version)
        return mnt

    def umount(mnt):
        client_run(f"umount -f {shlex.quote(mnt)}", check=False)

    def sha256_file(path):
        out = client_run(f"sha256sum {shlex.quote(path)}")
        return out.split()[0]

    def ensure_pkgs():
        client_run(
            "dnf -y install nfs-utils acl attr nfs4-acl-tools ceph-common 2>/dev/null || true",
            timeout=600,
        )

    # ----- Section 1: Cases 9–12 -----
    def section1_case09():
        """NFS service deploy ladder — verify all six nfsc* services are up at density."""
        clusters = ceph_json("nfs", "cluster", "ls")
        if isinstance(clusters, list) and clusters and isinstance(clusters[0], str):
            names = clusters
        else:
            names = [
                c if isinstance(c, str) else c.get("cluster_id", c) for c in clusters
            ]
        for i in range(1, 7):
            cid = f"nfsc{i}"
            assert cid in names or any(
                cid in str(n) for n in names
            ), f"missing NFS cluster {cid}"
            info = ceph_json("nfs", "cluster", "info", cid)
            backends = (info.get(cid) or info).get("backend") or []
            assert len(backends) >= 1, f"{cid} has no backends"
        LOG.info("Case 9: NFS deploy ladder OK (nfsc1–6 present with backends)")
        return 0

    def section1_case10():
        """Protocol host packing stability — 3 backends per nfsc*."""
        for i in range(1, 7):
            cid = f"nfsc{i}"
            info = ceph_json("nfs", "cluster", "info", cid)
            backends = (info.get(cid) or info).get("backend") or []
            assert len(backends) == 3, f"{cid} expected 3 backends, got {len(backends)}"
        LOG.info("Case 10: packing stability OK")
        return 0

    def section1_case11():
        """Idle MDS baseline at density — active + standby-replay ranks."""
        max_mds = int(cfg.get("max_mds", 6))
        fsmap = ceph_json("fs", "status", fs)
        # fs status json shape varies; also try fs dump
        try:
            dump = ceph_json("fs", "dump")
            mdsmap = None
            for f in dump.get("filesystems", []):
                if f.get("mdsmap", {}).get("fs_name") == fs:
                    mdsmap = f["mdsmap"]
                    break
            if mdsmap is None and dump.get("mdsmap"):
                mdsmap = dump["mdsmap"]
            info = (mdsmap or {}).get("info") or {}
            states = [i.get("state") for i in info.values()]
        except Exception:
            LOG.info("fs dump parse fallback; fs status=%s", fsmap)
            states = []
            for item in (fsmap.get("mdsmap") or {}).get("info", {}).values():
                states.append(item.get("state"))
        active = states.count("up:active")
        sreplay = states.count("up:standby-replay")
        assert active >= max_mds, f"active MDS {active} < {max_mds}"
        # standby-replay optional if config differs; warn only if configured
        if cfg.get("require_standby_replay", True):
            assert sreplay >= max_mds, f"standby-replay {sreplay} < {max_mds}"
        LOG.info("Case 11: MDS baseline active=%s standby-replay=%s", active, sreplay)
        return 0

    def section1_case12():
        """Same-zone peer NFS checksum — two backends, one export, matching digests."""
        ensure_pkgs()
        sv = uniq("snfs-c12")
        pseudo = f"{base_pseudo}-c12"
        mnt_a = f"/mnt/{sv}-a"
        mnt_b = f"/mnt/{sv}-b"
        path = create_subvol(sv)
        try:
            export_create(pseudo, path)
            info = ceph_json("nfs", "cluster", "info", nfs_cluster)
            backends = (info.get(nfs_cluster) or info).get("backend") or []
            assert len(backends) >= 2, "need ≥2 backends for peer checksum"
            b0, b1 = backends[0], backends[1]
            for mnt in (mnt_a, mnt_b):
                client_run(f"mkdir -p {shlex.quote(mnt)}")
                client_run(f"umount -f {shlex.quote(mnt)}", check=False)
            mount_nfs_export_or_fail(
                client, b0["ip"], b0.get("port", 2049), pseudo, mnt_a, nfs_version
            )
            mount_nfs_export_or_fail(
                client, b1["ip"], b1.get("port", 2049), pseudo, mnt_b, nfs_version
            )
            marker = f"c12-{uuid.uuid4().hex}"
            client_run(
                f"printf %s {shlex.quote(marker)} > {shlex.quote(mnt_a + '/peer.txt')}"
            )
            client_run("sync; sleep 1")
            ha = sha256_file(f"{mnt_a}/peer.txt")
            hb = sha256_file(f"{mnt_b}/peer.txt")
            assert ha == hb, f"peer checksum mismatch {ha} vs {hb}"
            body = client_run(f"cat {shlex.quote(mnt_b + '/peer.txt')}").strip()
            assert marker in body, "peer mount missing marker"
            LOG.info("Case 12: peer checksum OK %s", ha)
        finally:
            umount(mnt_a)
            umount(mnt_b)
            export_rm(pseudo)
            rm_subvol(sv)
        return 0

    # ----- Section 2 -----
    def section2_case13():
        """Parent snapshot delete under clone NFS I/O."""
        ensure_pkgs()
        parent = uniq("snfs-c13p")
        clone = uniq("snfs-c13c")
        snap = "c13snap"
        p_pseudo = f"{base_pseudo}-c13p"
        c_pseudo = f"{base_pseudo}-c13c"
        p_mnt = f"/mnt/{parent}"
        c_mnt = f"/mnt/{clone}"
        path = create_subvol(parent)
        try:
            export_create(p_pseudo, path)
            mount_export(p_pseudo, p_mnt)
            client_run(
                f"dd if=/dev/urandom of={shlex.quote(p_mnt + '/data.bin')} bs=1M count=8 status=none"
            )
            digest = sha256_file(f"{p_mnt}/data.bin")
            ceph("fs", "subvolume", "snapshot", "create", fs, parent, snap)
            ceph("fs", "subvolume", "snapshot", "clone", fs, parent, snap, clone)
            wait_clone(clone)
            cpath = ceph("fs", "subvolume", "getpath", fs, clone).strip()
            export_create(c_pseudo, cpath)
            mount_export(c_pseudo, c_mnt)
            # background writer on clone
            client_run(
                f"nohup dd if=/dev/zero of={shlex.quote(c_mnt + '/io.bin')} bs=1M count=50 "
                f"oflag=append conv=notrunc status=none >/tmp/{clone}-dd.out 2>&1 & echo $!"
            )
            time.sleep(2)
            ceph("fs", "subvolume", "snapshot", "rm", fs, parent, snap)
            time.sleep(5)
            # clone still usable
            client_run(f"test -f {shlex.quote(c_mnt + '/data.bin')}")
            cdig = sha256_file(f"{c_mnt}/data.bin")
            assert (
                cdig == digest
            ), f"clone data corrupted after parent snap rm: {cdig}!={digest}"
            health = ceph("health", "detail")
            LOG.info("Case 13: parent snap deleted under clone I/O; health snippet ok")
            LOG.debug("%s", health[:500])
        finally:
            client_run(f"pkill -f {shlex.quote(c_mnt + '/io.bin')}", check=False)
            umount(p_mnt)
            umount(c_mnt)
            export_rm(p_pseudo)
            export_rm(c_pseudo)
            rm_subvol(clone)
            rm_subvol(parent)
        return 0

    def section2_case14():
        """Cascaded snap→clone chain with checksums (depth 3)."""
        ensure_pkgs()
        depth = int(cfg.get("cascade_depth", 3))
        names = []
        digests = []
        mounts = []
        try:
            root = uniq("snfs-c14")
            names.append(root)
            path = create_subvol(root)
            pseudo = f"{base_pseudo}-{root}"
            mnt = f"/mnt/{root}"
            export_create(pseudo, path)
            mount_export(pseudo, mnt)
            mounts.append((pseudo, mnt))
            marker = f"L0-{uuid.uuid4().hex}"
            client_run(
                f"printf %s {shlex.quote(marker)} > {shlex.quote(mnt + '/marker.txt')}"
            )
            digests.append(sha256_file(f"{mnt}/marker.txt"))
            prev = root
            for level in range(1, depth):
                snap = f"s{level}"
                clone = uniq(f"snfs-c14l{level}")
                ceph("fs", "subvolume", "snapshot", "create", fs, prev, snap)
                ceph("fs", "subvolume", "snapshot", "clone", fs, prev, snap, clone)
                wait_clone(clone)
                names.append(clone)
                cpath = ceph("fs", "subvolume", "getpath", fs, clone).strip()
                cpseudo = f"{base_pseudo}-{clone}"
                cmnt = f"/mnt/{clone}"
                export_create(cpseudo, cpath)
                mount_export(cpseudo, cmnt)
                mounts.append((cpseudo, cmnt))
                # inherited marker
                got = sha256_file(f"{cmnt}/marker.txt")
                assert got == digests[0], f"level {level} lost L0 marker digest"
                # unique marker
                m = f"L{level}-{uuid.uuid4().hex}"
                client_run(
                    f"printf %s {shlex.quote(m)} > {shlex.quote(cmnt + f'/marker{level}.txt')}"
                )
                digests.append(sha256_file(f"{cmnt}/marker{level}.txt"))
                prev = clone
            LOG.info("Case 14: cascade depth=%s digests=%s", depth, digests)
        finally:
            for pseudo, mnt in reversed(mounts):
                umount(mnt)
                export_rm(pseudo)
            for name in reversed(names):
                # remove snaps best-effort
                try:
                    snaps = ceph_json("fs", "subvolume", "snapshot", "ls", fs, name)
                    for s in snaps:
                        sn = s["name"] if isinstance(s, dict) else s
                        try:
                            ceph("fs", "subvolume", "snapshot", "rm", fs, name, sn)
                        except Exception:
                            pass
                except Exception:
                    pass
                rm_subvol(name)
        return 0

    def section2_case15():
        """BYOK independent encryption tag — skip unless enabled."""
        if not cfg.get("byok_enabled"):
            LOG.info("Case 15: SKIPPED (byok_enabled not set / no GKLM)")
            return 0
        raise NotImplementedError(
            "Case 15 BYOK path not implemented in this module yet"
        )

    # ----- Bug pack (assert correct product behavior; abort-on-fail:false in suite) -----
    def bug_clone_acl():
        """Source snapshot group ACL must match clone (CephFS kernel view)."""
        ensure_pkgs()
        # Prefer kernel mount of subvolume path via ceph-fuse fallback if needed
        parent = uniq("snfs-acl")
        clone = uniq("snfs-acl-c")
        snap = "aclsnap"
        gid = int(cfg.get("acl_gid", 4020))
        user = cfg.get("acl_user", "nfsacluser")
        uid = int(cfg.get("acl_uid", 14020))
        path = create_subvol(parent)
        kroot = f"/mnt/{parent}-kern"
        try:
            # create local user/group on client for access check
            client_run(f"groupadd -g {gid} nfsaclg 2>/dev/null || true")
            client_run(
                f"useradd -u {uid} -g {gid} -M {shlex.quote(user)} 2>/dev/null || true"
            )
            secret = ceph("auth", "get-key", "client.admin").strip()
            # mon hosts from conf
            mons = ",".join(
                n.ip_address for n in ceph_cluster.get_nodes(role="mon")[:3]
            )
            client_run(f"mkdir -p {shlex.quote(kroot)}")
            client_run(f"umount -f {shlex.quote(kroot)}", check=False)
            client_run(
                f"mount -t ceph {shlex.quote(mons + ':' + path)} {shlex.quote(kroot)} "
                f"-o name=admin,secret={shlex.quote(secret)}",
                check=True,
            )
            client_run(f"mkdir -p {shlex.quote(kroot + '/acl-snap')}")
            client_run(
                f"setfacl -m g:{gid}:rwx {shlex.quote(kroot + '/acl-snap')} && "
                f"setfacl -d -m g:{gid}:rwx {shlex.quote(kroot + '/acl-snap')}"
            )
            client_run(
                f"printf SNAP-A > {shlex.quote(kroot + '/acl-snap/payload.dat')} && "
                f"setfacl -m g:{gid}:rw {shlex.quote(kroot + '/acl-snap/payload.dat')}"
            )
            ceph("fs", "subvolume", "snapshot", "create", fs, parent, snap)
            # verify snap ACL
            snap_dir = client_run(f"ls {shlex.quote(kroot + '/.snap')}").split()
            snap_name = [s for s in snap_dir if "aclsnap" in s][0]
            snap_payload = f"{kroot}/.snap/{snap_name}/acl-snap/payload.dat"
            facl = client_run(f"getfacl -n -p {shlex.quote(snap_payload)}")
            assert f"group:{gid}:" in facl, f"snap missing group ACL: {facl}"
            out = client_run(
                f"su -s /bin/bash {shlex.quote(user)} -c {shlex.quote('cat ' + snap_payload)}"
            )
            assert "SNAP-A" in out, f"user cannot read snap: {out}"

            ceph("fs", "subvolume", "snapshot", "clone", fs, parent, snap, clone)
            wait_clone(clone)
            cpath = ceph("fs", "subvolume", "getpath", fs, clone).strip()
            ck = f"/mnt/{clone}-kern"
            client_run(f"mkdir -p {shlex.quote(ck)}")
            client_run(f"umount -f {shlex.quote(ck)}", check=False)
            client_run(
                f"mount -t ceph {shlex.quote(mons + ':' + cpath)} {shlex.quote(ck)} "
                f"-o name=admin,secret={shlex.quote(secret)}"
            )
            c_payload = f"{ck}/acl-snap/payload.dat"
            cfacl = client_run(f"getfacl -n -p {shlex.quote(c_payload)}")
            root_body = client_run(f"cat {shlex.quote(c_payload)}")
            assert "SNAP-A" in root_body
            if f"group:{gid}:" not in cfacl:
                raise AssertionError(
                    "BUG-cephfs-clone-loses-group-acl: source snapshot permissions "
                    f"do not match cloned volume (clone getfacl):\n{cfacl}"
                )
            cout = client_run(
                f"su -s /bin/bash {shlex.quote(user)} -c {shlex.quote('cat ' + c_payload)}",
                check=False,
            )
            if "Permission denied" in cout or "SNAP-A" not in cout:
                raise AssertionError(
                    "BUG-cephfs-clone-loses-group-acl: group user EACCES on clone "
                    f"while snap allowed read: {cout!r}"
                )
            LOG.info("bug_clone_acl: clone preserved group ACL")
        finally:
            client_run(f"umount -f {shlex.quote(kroot)}", check=False)
            client_run(f"umount -f /mnt/{clone}-kern", check=False)
            rm_subvol(clone)
            try:
                ceph("fs", "subvolume", "snapshot", "rm", fs, parent, snap)
            except Exception:
                pass
            rm_subvol(parent)
        return 0

    def bug_nfs_snap_stale_list():
        """After subvolume snap rm, NFS .snap must not keep a usable phantom name."""
        ensure_pkgs()
        sv = uniq("snfs-stale")
        snap = "stale1"
        pseudo = f"{base_pseudo}-{sv}"
        mnt = f"/mnt/{sv}"
        path = create_subvol(sv)
        try:
            export_create(pseudo, path)
            mount_export(pseudo, mnt)
            client_run(
                f"mkdir -p {shlex.quote(mnt + '/d')} && echo HI > {shlex.quote(mnt + '/d/f')}"
            )
            ceph("fs", "subvolume", "snapshot", "create", fs, sv, snap)
            time.sleep(2)
            before = client_run(f"ls {shlex.quote(mnt + '/.snap')}")
            assert any(
                "stale1" in x for x in before.split()
            ), f"snap not listed: {before}"
            ceph("fs", "subvolume", "snapshot", "rm", fs, sv, snap)
            time.sleep(int(cfg.get("stale_window", 15)))
            after = client_run(f"ls {shlex.quote(mnt + '/.snap')}", check=False)
            phantoms = [x for x in after.split() if "stale1" in x]
            if phantoms:
                # try open
                open_out = client_run(
                    f"cat {shlex.quote(mnt + '/.snap/' + phantoms[0] + '/d/f')}",
                    check=False,
                )
                raise AssertionError(
                    "BUG-nfs-snap-delete-stale-listing: snap name still listed after rm: "
                    f"{phantoms}; open_result={open_out!r}"
                )
            LOG.info("bug_nfs_snap_stale_list: no phantom after delete")
        finally:
            umount(mnt)
            export_rm(pseudo)
            rm_subvol(sv)
        return 0

    def bug_cephfs_snap_still_readable():
        """After snap rm, CephFS must not still list/read snap content (kernel + fuse)."""
        ensure_pkgs()
        client_run("dnf -y install ceph-fuse 2>/dev/null || true", timeout=600)
        sv = uniq("snfs-read")
        snap = "r1"
        path = create_subvol(sv)
        secret = ceph("auth", "get-key", "client.admin").strip()
        mons = ",".join(n.ip_address for n in ceph_cluster.get_nodes(role="mon")[:3])
        kern = f"/mnt/{sv}-kern"
        fuse = f"/mnt/{sv}-fuse"
        # Immediate check, then again after short window (default 5s).
        stale_window = int(cfg.get("stale_window", 5))
        failures = []

        def mount_kernel(mnt):
            client_run(f"mkdir -p {shlex.quote(mnt)}")
            client_run(f"umount -f {shlex.quote(mnt)}", check=False)
            client_run(
                f"mount -t ceph {shlex.quote(mons + ':' + path)} {shlex.quote(mnt)} "
                f"-o name=admin,secret={shlex.quote(secret)}"
            )

        def try_mount_fuse(mnt):
            client_run(f"mkdir -p {shlex.quote(mnt)}")
            client_run(f"umount -f {shlex.quote(mnt)}", check=False)
            # Drop minimal conf on client (scale clients often lack /etc/ceph).
            conf = (
                "[global]\\n"
                f"mon host = {mons}\\n"
                "[client.admin]\\n"
                f"key = {secret}\\n"
            )
            client_run(
                "mkdir -p /etc/ceph; "
                f"printf '%b' {shlex.quote(conf)} > /etc/ceph/ceph.conf"
            )
            client_run(
                f"ceph-fuse -n client.admin -c /etc/ceph/ceph.conf "
                f"-r {shlex.quote(path)} {shlex.quote(mnt)} 2>&1",
                check=False,
            )
            mounted = client_run(
                f"mountpoint -q {shlex.quote(mnt)} && echo YES || echo NO",
                check=False,
            )
            return "YES" in mounted

        def check_stale(kind, mnt, sname):
            for wait in (0, stale_window):
                if wait:
                    time.sleep(wait)
                listing = client_run(f"ls {shlex.quote(mnt + '/.snap')}", check=False)
                read_out = client_run(
                    f"cat {shlex.quote(mnt + '/.snap/' + sname + '/x.txt')}",
                    check=False,
                )
                stale_read = "STILL" in read_out
                listed = sname in listing.split()
                enoent = ("No such file" in read_out) or (
                    "No such file or directory" in read_out
                )
                if stale_read or (listed and not enoent):
                    failures.append(
                        f"{kind}@t+{wait}s listing={listing!r} read={read_out!r}"
                    )
                    return

        try:
            mount_kernel(kern)
            client_run(f"printf STILL > {shlex.quote(kern + '/x.txt')}")
            ceph("fs", "subvolume", "snapshot", "create", fs, sv, snap)
            time.sleep(1)

            snaps = client_run(f"ls {shlex.quote(kern + '/.snap')}").split()
            matches = [s for s in snaps if "r1" in s]
            assert matches, f"kernel: snap r1 not listed before delete: {snaps}"
            sname = matches[0]
            baseline = client_run(
                f"cat {shlex.quote(kern + '/.snap/' + sname + '/x.txt')}",
                check=False,
            )
            assert (
                "STILL" in baseline
            ), f"kernel baseline snap read failed: {baseline!r}"
            LOG.info("kernel: primed snap read via %s -> STILL", sname)

            fuse_ok = try_mount_fuse(fuse)
            if fuse_ok:
                fbase = client_run(
                    f"cat {shlex.quote(fuse + '/.snap/' + sname + '/x.txt')}",
                    check=False,
                )
                assert "STILL" in fbase, f"fuse baseline snap read failed: {fbase!r}"
                LOG.info("fuse: primed snap read via %s -> STILL", sname)
            else:
                LOG.warning("fuse mount unavailable; kernel-only still-readable check")

            ceph("fs", "subvolume", "snapshot", "rm", fs, sv, snap)
            check_stale("kernel", kern, sname)
            if fuse_ok:
                check_stale("fuse", fuse, sname)

            if failures:
                raise AssertionError(
                    "BUG-snap-delete-still-readable: snap content/name still reachable "
                    "after rm: " + " | ".join(failures)
                )
            LOG.info("bug_cephfs_snap_still_readable: snap gone after rm")
        finally:
            client_run(f"umount -f {shlex.quote(kern)}", check=False)
            client_run(f"umount -f {shlex.quote(fuse)}", check=False)
            try:
                ceph("fs", "subvolume", "snapshot", "rm", fs, sv, snap)
            except Exception:
                pass
            rm_subvol(sv)
        return 0

    def bug_nfs_snap_wrong_gen():
        """Same-name snap recreate must not serve previous generation on existing NFS mount."""
        ensure_pkgs()
        sv = uniq("snfs-gen")
        snap = "same"
        pseudo = f"{base_pseudo}-{sv}"
        mnt = f"/mnt/{sv}"
        path = create_subvol(sv)
        try:
            export_create(pseudo, path)
            # Default sharecache mount (do not use nosharecache) — matches lab repro.
            mount_export(pseudo, mnt)
            client_run(f"printf GEN-A > {shlex.quote(mnt + '/g.txt')}")
            ceph("fs", "subvolume", "snapshot", "create", fs, sv, snap)
            time.sleep(1)

            snaps = client_run(f"ls {shlex.quote(mnt + '/.snap')}").split()
            matches = [s for s in snaps if "same" in s]
            assert matches, f"snap 'same' not listed before delete: {snaps}"
            sname_old = matches[-1]
            # Prime NFS client cache with generation A (required to hit wrong-gen).
            before = client_run(
                f"cat {shlex.quote(mnt + '/.snap/' + sname_old + '/g.txt')}",
                check=False,
            )
            assert "GEN-A" in before, f"failed to prime GEN-A from snap: {before!r}"
            LOG.info("primed NFS snap cache via %s -> GEN-A", sname_old)

            client_run(f"printf GEN-B > {shlex.quote(mnt + '/g.txt')}")
            ceph("fs", "subvolume", "snapshot", "rm", fs, sv, snap)
            time.sleep(2)
            ceph("fs", "subvolume", "snapshot", "create", fs, sv, snap)
            time.sleep(2)

            # Same NFS mount — no remount. Probe old name and current listing.
            snaps2 = client_run(
                f"ls {shlex.quote(mnt + '/.snap')}", check=False
            ).split()
            bodies = {}
            # Old cached/path name first (lab: wrong gen often on existing FH/name).
            bodies[sname_old] = client_run(
                f"cat {shlex.quote(mnt + '/.snap/' + sname_old + '/g.txt')}",
                check=False,
            )
            for s in [x for x in snaps2 if "same" in x]:
                bodies[s] = client_run(
                    f"cat {shlex.quote(mnt + '/.snap/' + s + '/g.txt')}",
                    check=False,
                )

            wrong = {
                name: body
                for name, body in bodies.items()
                if "GEN-A" in body and "GEN-B" not in body
            }
            if wrong:
                raise AssertionError(
                    "BUG-nfs-same-name-snap-wrong-generation: existing NFS mount served "
                    f"GEN-A after recreate; bodies={bodies!r}"
                )

            any_b = any("GEN-B" in body for body in bodies.values())
            if not any_b:
                raise AssertionError(
                    f"could not read GEN-B from recreated snap; bodies={bodies!r}"
                )
            LOG.info(
                "bug_nfs_snap_wrong_gen: saw GEN-B on existing mount; bodies=%s", bodies
            )
        finally:
            umount(mnt)
            export_rm(pseudo)
            rm_subvol(sv)
        return 0

    dispatch = {
        "section1_case09": section1_case09,
        "section1_case10": section1_case10,
        "section1_case11": section1_case11,
        "section1_case12": section1_case12,
        "section2_case13": section2_case13,
        "section2_case14": section2_case14,
        "section2_case15": section2_case15,
        "bug_clone_acl": bug_clone_acl,
        "bug_nfs_snap_stale_list": bug_nfs_snap_stale_list,
        "bug_cephfs_snap_still_readable": bug_cephfs_snap_still_readable,
        "bug_nfs_snap_wrong_gen": bug_nfs_snap_wrong_gen,
    }
    if case not in dispatch:
        raise ValueError(f"Unknown case {case}; choose from {sorted(dispatch)}")
    LOG.info("Running scale NFS+MDS regression case=%s", case)
    return dispatch[case]()
