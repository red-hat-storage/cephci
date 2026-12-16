"""Crimson OSD deployment cases for a single cephadm cluster.

The suite brings the cluster up first. This module then enables io_uring on
the OSD hosts and runs TC-01 through TC-08 and the orch apply CLI matrix.
Every ceph command runs in the installer cephadm shell. The client node has
no ceph CLI. The io_uring sysctl stays in this module so the shared Crimson
pre-req, used by the RGW suites, does not change the host.

Device paths come from ``ceph orch device ls``. A spare is an available disk
of at least 5G. ``/dev/vdb`` is the 1 MB cloud-init disk and is ignored.

TC-03 metadata and the invalid CLI validation text assert the test-plan
result. On the current build those two steps fail:

* IBMCEPH-23137: SeaStore metadata omits ``osd_objectstore``
* IBMCEPH-23085: invalid ``ceph orch apply osd --all-available-devices``
  raises TypeError instead of the validation message
"""

import json
import re
import time
from copy import deepcopy

from ceph.ceph_admin.helper import GenerateServiceSpec
from ceph.ceph_admin.orch import Orch
from tests.cephadm.crimson_io_uring import enable_io_uring_on_osd_hosts
from utility.log import Log

log = Log(__name__)

MIN_DEVICE_BYTES = 5 * 1024**3
POOL = "test_pool"
BLUESTORE_LVM = "crimson_bluestore_lvm"
BLUESTORE_LVM_SERVICE = f"osd.{BLUESTORE_LVM}"
ALL_AVAILABLE = "osd.all-available-devices"


def _text(value):
    """Return command output as text."""
    if value is None:
        return ""
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return str(value)


def _running(daemon):
    """Return True when an orch ps daemon is running."""
    desc = str(daemon.get("status_desc") or "")
    if desc.startswith("running"):
        return True
    return daemon.get("status") == 1 and "stopped" not in desc


def devices_for_host(payload, hostname):
    """Return the device list for one host from ``ceph orch device ls`` JSON."""
    hosts = payload
    if isinstance(payload, dict):
        if hostname in payload and isinstance(payload[hostname], list):
            return payload[hostname]
        hosts = payload.get("nodes") or payload.get("hosts") or []
    if not isinstance(hosts, list):
        return []
    for host in hosts:
        if not isinstance(host, dict):
            continue
        host_name = host.get("hostname") or host.get("name")
        if host_name == hostname:
            return host.get("devices") or []
    return []


def device_records(devices):
    """Keep data disks of at least 5G. Drop the 1 MB cloud-init disk."""
    records = []
    for dev in devices or []:
        if not isinstance(dev, dict):
            continue
        path = dev.get("path")
        raw_size = (dev.get("sys_api") or {}).get("size") or 0
        try:
            size = int(float(raw_size))
        except (TypeError, ValueError):
            size = 0
        if not path or size < MIN_DEVICE_BYTES:
            continue
        records.append(
            {"path": path, "available": bool(dev.get("available")), "size": size}
        )
    return records


def hostname_for_key(hostnames, node_key):
    """Match a conf node key such as node4 to the cephadm hostname."""
    suffix = f"-{node_key}"
    matches = [
        hostname
        for hostname in hostnames
        if hostname == node_key or hostname.endswith(suffix) or f"{suffix}-" in hostname
    ]
    if len(matches) != 1:
        raise AssertionError(f"expected one host for {node_key}, found {matches}")
    return matches[0]


def bluestore_lvm_spec():
    """TC-01 spec. ``size: 5G:`` must stay a quoted YAML string."""
    return {
        "service_type": "osd",
        "service_id": BLUESTORE_LVM,
        "placement": {"label": "osd"},
        "spec": {
            "data_devices": {"size": "5G:", "limit": 1},
            "osd_type": "crimson",
            "objectstore": "bluestore",
            "method": "lvm",
        },
    }


def path_spec(service_id, hostname, path, objectstore, method=None):
    """OSD spec pinned to one host and one device."""
    body = {
        "data_devices": {"paths": [path]},
        "osd_type": "crimson",
        "objectstore": objectstore,
    }
    if method:
        body["method"] = method
    return {
        "service_type": "osd",
        "service_id": service_id,
        "placement": {"host_pattern": hostname},
        "spec": body,
    }


class CrimsonOsdTest:
    """One Crimson test-plan step, executed through the installer shell."""

    def __init__(self, cluster, config):
        self.cluster = cluster
        self.config = config
        self.admin = Orch(cluster=cluster, **config)
        self.osd_host_count = len(cluster.get_nodes(role="osd"))

    def execute(self, step):
        """Run the named step."""
        steps = {
            "enable-io-uring": self.enable_io_uring,
            "tc01": self.tc01,
            "tc08": self.tc08,
            "tc05": self.tc05,
            "tc04": self.tc04,
            "tc06": self.tc06,
            "tc02": self.tc02,
            "tc03": self.tc03,
            "tc03-metadata": self.tc03_metadata,
            "tc07": self.tc07,
            "cli-usage": self.cli_usage,
            "cli-negative": self.cli_negative,
            "cli-positive": self.cli_positive,
        }
        if step not in steps:
            raise AssertionError(f"unknown Crimson step {step!r}")
        log.info("Running Crimson step %s", step)
        steps[step]()

    def enable_io_uring(self):
        """Enable io_uring on this cluster's OSD hosts before OSD deploy."""
        enable_io_uring_on_osd_hosts(self.cluster.get_nodes(role="osd"))

    def json_cmd(self, args, timeout=300):
        """Run a ceph command and parse its JSON stdout."""
        out, err = self.sh(list(args) + ["-f", "json"], timeout=timeout)
        try:
            return json.loads(out)
        except json.JSONDecodeError as exc:
            raise AssertionError(
                f"JSON parse failed for {' '.join(args)}: {exc}\n{out}\n{err}"
            ) from exc

    def wait_until(self, desc, predicate, timeout=600, interval=15):
        """Poll until predicate returns true or the timeout expires."""
        log.info("Waiting up to %ss for %s", timeout, desc)
        deadline = time.time() + timeout
        last_error = None
        while True:
            try:
                if predicate():
                    log.info("Reached %s", desc)
                    return
                last_error = None
            except Exception as exc:
                last_error = exc
                log.warning("Check for %s failed: %s", desc, exc)
            if time.time() >= deadline:
                if last_error:
                    raise TimeoutError(
                        f"Timed out waiting for {desc}: {last_error}"
                    ) from last_error
                raise TimeoutError(f"Timed out waiting for {desc}")
            time.sleep(interval)

    def osd_counts(self):
        """Return (total, up, in) from ``ceph osd stat``."""
        stat = self.json_cmd(["ceph", "osd", "stat"])
        return (
            int(stat["num_osds"]),
            int(stat["num_up_osds"]),
            int(stat["num_in_osds"]),
        )

    def wait_osd_count(self, count, timeout=600):
        """Wait until that many OSDs exist, are up, and are in."""

        def ready():
            total, up, in_osd = self.osd_counts()
            log.info("osd stat total=%s up=%s in=%s want=%s", total, up, in_osd, count)
            return total == count and up == count and in_osd == count

        self.wait_until(f"{count} OSDs up and in", ready, timeout=timeout)

    def up_osd_ids(self):
        """Return the set of OSD ids whose tree status is up."""
        tree = self.json_cmd(["ceph", "osd", "tree"])
        ids = set()
        for node in tree.get("nodes") or []:
            if node.get("type") == "osd" and node.get("status") == "up":
                ids.add(int(node["id"]))
        return ids

    def osd_metadata(self, osd_id):
        """Return metadata for one OSD."""
        meta = self.json_cmd(["ceph", "osd", "metadata", str(osd_id)])
        if isinstance(meta, list):
            return meta[0]
        return meta

    def assert_metadata(self, osd_id, objectstore):
        """Require osd_type crimson and the given osd_objectstore."""
        meta = self.osd_metadata(osd_id)
        actual_type = meta.get("osd_type")
        actual_store = meta.get("osd_objectstore")
        log.info(
            "osd.%s osd_type=%s osd_objectstore=%s",
            osd_id,
            actual_type,
            actual_store,
        )
        if actual_type != "crimson":
            raise AssertionError(f"osd.{osd_id} osd_type={actual_type!r}")
        if actual_store != objectstore:
            raise AssertionError(
                f"osd.{osd_id} osd_objectstore={actual_store!r} "
                f"expected {objectstore!r}"
            )
        return meta

    def orch_hostnames(self):
        """Return hostnames known to cephadm."""
        hosts = self.json_cmd(["ceph", "orch", "host", "ls"])
        return [host["hostname"] for host in hosts]

    def hostname_for(self, node_key):
        """Resolve a conf node key to the live cephadm hostname."""
        return hostname_for_key(self.orch_hostnames(), node_key)

    def vm_for_hostname(self, hostname):
        """Return the cluster node whose hostname cephadm is using."""
        for node in self.cluster.get_nodes():
            names = (
                getattr(node, "hostname", None),
                getattr(node, "shortname", None),
                getattr(node, "vmname", None),
            )
            if hostname in names:
                return node
        raise AssertionError(f"no cluster node matches {hostname}")

    def host_devices(self, hostname, refresh=False):
        """Return data-disk records for one host."""
        args = ["ceph", "orch", "device", "ls"]
        if refresh:
            args.append("--refresh")
        payload = self.json_cmd(args, timeout=300)
        return device_records(devices_for_host(payload, hostname))

    def spare_path(self, hostname):
        """Return one available data disk on the host."""
        records = [
            rec for rec in self.host_devices(hostname, refresh=True) if rec["available"]
        ]
        if not records:
            raise AssertionError(f"no available data disk on {hostname}")
        log.info("Spare disk on %s is %s", hostname, records[0]["path"])
        return records[0]["path"]

    def used_path(self, hostname):
        """Return one data disk that cephadm is already using."""
        records = [
            rec
            for rec in self.host_devices(hostname, refresh=True)
            if not rec["available"]
        ]
        if not records:
            raise AssertionError(f"no used data disk on {hostname}")
        log.info("Used disk on %s is %s", hostname, records[0]["path"])
        return records[0]["path"]

    def device_available(self, hostname, path):
        """Return True when that path is available again."""
        for rec in self.host_devices(hostname, refresh=True):
            if rec["path"] == path:
                return rec["available"]
        return False

    def pv_names(self, hostname):
        """Return ``pvs`` output from the OSD host."""
        node = self.vm_for_hostname(hostname)
        out, err = node.exec_command(
            sudo=True, cmd="pvs --noheadings -o pv_name", timeout=120
        )
        return _text(out) + _text(err)

    def ceph_volume_list(self, hostname, osd_id=None):
        """Run ``ceph-volume lvm list`` on the host that owns the disk."""
        node = self.vm_for_hostname(hostname)
        cmd = "cephadm shell -- ceph-volume lvm list"
        if osd_id is not None:
            cmd = f"{cmd} {osd_id}"
        out, err = node.exec_command(sudo=True, cmd=cmd, timeout=300)
        text = _text(out) + "\n" + _text(err)
        log.info("ceph-volume on %s:\n%s", hostname, text)
        return text

    def osd_daemons(self, refresh=False):
        """Return ``ceph orch ps --daemon_type osd`` as a list."""
        args = ["ceph", "orch", "ps", "--daemon_type", "osd"]
        if refresh:
            args.append("--refresh")
        payload = self.json_cmd(args)
        if isinstance(payload, dict):
            payload = payload.get("daemons") or []
        return payload or []

    def daemons_for(self, hostname, service_name):
        """Return OSD daemons for one host and service."""
        return [
            daemon
            for daemon in self.osd_daemons()
            if daemon.get("hostname") == hostname
            and daemon.get("service_name") == service_name
        ]

    def running_osd_ids(self, refresh=False):
        """Return OSD ids whose daemon status is running."""
        ids = set()
        for daemon in self.osd_daemons(refresh=refresh):
            if _running(daemon):
                ids.add(int(daemon["daemon_id"]))
        return ids

    def osd_daemon_ids(self, refresh=False):
        """Return every OSD daemon id, including daemons in error state."""
        ids = set()
        for daemon in self.osd_daemons(refresh=refresh):
            daemon_id = daemon.get("daemon_id")
            if daemon_id is None:
                continue
            ids.add(int(daemon_id))
        return ids

    def all_osd_ids(self):
        """Return every OSD id in the crush tree, up or down."""
        tree = self.json_cmd(["ceph", "osd", "tree"])
        ids = set()
        for node in tree.get("nodes") or []:
            if node.get("type") == "osd":
                ids.add(int(node["id"]))
        return ids

    def available_data_disks(self):
        """Return ``(hostname, path)`` for every available data disk."""
        payload = self.json_cmd(
            ["ceph", "orch", "device", "ls", "--refresh"], timeout=300
        )
        found = set()
        for hostname in self.orch_hostnames():
            for rec in device_records(devices_for_host(payload, hostname)):
                if rec["available"]:
                    found.add((hostname, rec["path"]))
        log.info("Available data disks: %s", sorted(found))
        return found

    def services(self):
        """Return ``ceph orch ls`` as a list."""
        payload = self.json_cmd(["ceph", "orch", "ls"])
        if isinstance(payload, dict):
            payload = payload.get("services") or []
        return payload or []

    def service(self, service_name):
        """Return one service record, or None."""
        for svc in self.services():
            if svc.get("service_name") == service_name:
                return svc
        return None

    def apply_rendered(self, spec):
        """Render the spec with the OSD jinja template and apply it."""
        spec_cls = GenerateServiceSpec(
            node=self.admin.installer,
            cluster=self.cluster,
            specs=[deepcopy(spec)],
        )
        filename = spec_cls.create_spec_file()
        return self.sh(
            ["ceph", "orch", "apply", "-i", filename],
            base_cmd_args={"mount": "/tmp:/tmp"},
            check_status=False,
            timeout=300,
        )

    def sh(self, args, check_status=True, timeout=600, base_cmd_args=None):
        """Run a command in the installer cephadm shell."""
        log.info("cephadm shell: %s", " ".join(args))
        result = self.admin.shell(
            args=args,
            base_cmd_args=base_cmd_args,
            check_status=check_status,
            timeout=timeout,
        )
        if not isinstance(result, tuple):
            raise AssertionError(f"unexpected shell result {result!r}")
        out = _text(result[0])
        err = _text(result[1]) if len(result) > 1 else ""
        return out, err

    def apply_ok(self, spec):
        """Apply a spec and require cephadm to schedule it."""
        out, err = self.apply_rendered(spec)
        text = f"{out}\n{err}"
        log.info("apply output:\n%s", text)
        if "Scheduled" not in text:
            raise AssertionError(f"OSD spec was not scheduled:\n{text}")
        return text

    def apply_rejected(self, spec, expect):
        """Apply a spec that must fail validation without changing OSDs."""
        before = self.up_osd_ids()
        out, err = self.apply_rendered(spec)
        text = f"{out}\n{err}"
        log.info("rejected spec output:\n%s", text)
        if expect not in text:
            raise AssertionError(f"expected {expect!r} in:\n{text}")
        if "Scheduled" in text:
            raise AssertionError(f"rejected spec was scheduled:\n{text}")
        after = self.up_osd_ids()
        if after != before:
            raise AssertionError(f"OSD set changed from {before} to {after}")

    def delete_test_pool(self):
        """Delete test_pool when it exists."""
        self.sh(["ceph", "config", "set", "mon", "mon_allow_pool_delete", "true"])
        names = self.json_cmd(["ceph", "osd", "pool", "ls"])
        if isinstance(names, dict):
            names = names.get("pools") or []
        if POOL not in names:
            return
        self.sh(
            [
                "ceph",
                "osd",
                "pool",
                "delete",
                POOL,
                POOL,
                "--yes-i-really-really-mean-it",
            ]
        )

    def assert_crimson_pool(self):
        """Require the bench pool to carry the crimson flag."""
        detail = self.json_cmd(["ceph", "osd", "pool", "ls", "detail"])
        if isinstance(detail, dict):
            detail = detail.get("pools") or [detail]
        for pool in detail:
            if pool.get("pool_name") != POOL:
                continue
            blob = json.dumps(pool)
            if "crimson" not in blob:
                raise AssertionError(f"{POOL} is not a crimson pool: {blob}")
            return
        raise AssertionError(f"{POOL} is missing from pool ls detail")

    def wait_health_ok(self):
        """Wait until ``ceph health`` is HEALTH_OK."""

        def ready():
            health = self.json_cmd(["ceph", "health"])
            status = health.get("status") if isinstance(health, dict) else str(health)
            log.info("health %s", status)
            return status == "HEALTH_OK"

        self.wait_until("HEALTH_OK", ready, timeout=180, interval=10)

    def io_check(self):
        """Write, read, and delete a 32-PG crimson pool."""
        self.delete_test_pool()
        self.sh(["ceph", "osd", "pool", "create", POOL, "32"])
        self.assert_crimson_pool()
        try:
            self.sh(
                ["rados", "bench", "-p", POOL, "30", "write", "--no-cleanup"],
                timeout=180,
            )
            self.sh(["rados", "bench", "-p", POOL, "30", "seq"], timeout=180)
            self.sh(["rados", "-p", POOL, "cleanup"], timeout=300)
        finally:
            self.delete_test_pool()
        self.wait_health_ok()

    def deploy_on_spare(self, node_key, service_id, objectstore, method):
        """Deploy one OSD on the host's free data disk. Return host, path, id."""
        hostname = self.hostname_for(node_key)
        before = self.up_osd_ids()
        path = self.spare_path(hostname)
        self.apply_ok(path_spec(service_id, hostname, path, objectstore, method))
        self.wait_osd_count(len(before) + 1)
        added = self.up_osd_ids() - before
        if len(added) != 1:
            raise AssertionError(
                f"expected one new OSD, before={before} after={self.up_osd_ids()}"
            )
        osd_id = added.pop()
        service_name = f"osd.{service_id}"
        daemons = [
            daemon
            for daemon in self.daemons_for(hostname, service_name)
            if str(daemon.get("daemon_id")) == str(osd_id) and _running(daemon)
        ]
        if not daemons:
            raise AssertionError(
                f"osd.{osd_id} for {service_name} is not running on {hostname}"
            )
        return hostname, path, osd_id

    def assert_all_bluestore(self):
        """Require every OSD to report crimson and bluestore."""
        metas = self.json_cmd(["ceph", "osd", "metadata"])
        if isinstance(metas, dict):
            metas = [metas]
        if len(metas) != self.osd_host_count:
            raise AssertionError(
                f"metadata count {len(metas)} expected {self.osd_host_count}"
            )
        for meta in metas:
            self.assert_metadata(meta.get("id"), "bluestore")

    def tc01(self):
        """Deploy one BlueStore LVM OSD per host, then run I/O."""
        self.apply_ok(bluestore_lvm_spec())
        self.wait_osd_count(self.osd_host_count)
        self.assert_all_bluestore()
        text = self.ceph_volume_list(self.hostname_for("node1"))
        if not re.search(r"objectstore\s+bluestore", text):
            raise AssertionError(f"ceph-volume did not report bluestore:\n{text}")
        self.io_check()

    def tc08(self):
        """Re-apply the TC-01 spec three times. OSD ids stay the same."""
        before = self.up_osd_ids()
        if len(before) != self.osd_host_count:
            raise AssertionError(
                f"expected {self.osd_host_count} OSDs before re-apply, found {before}"
            )
        for attempt in range(1, 4):
            log.info("Re-apply %s of 3", attempt)
            self.apply_ok(bluestore_lvm_spec())
            self.wait_osd_count(len(before), timeout=180)
            after = self.up_osd_ids()
            if after != before:
                raise AssertionError(f"OSD ids changed from {before} to {after}")

    def tc05(self):
        """An invalid objectstore is rejected and creates no OSD."""
        hostname = self.hostname_for(self.config.get("host", "node4"))
        path = self.spare_path(hostname)
        spec = path_spec("crimson_invalid_neg", hostname, path, "invalid_value")
        self.apply_rejected(spec, "invalid_value is not supported")

    def tc04(self):
        """SeaStore with method raw is rejected and creates no OSD."""
        hostname = self.hostname_for(self.config.get("host", "node4"))
        path = self.spare_path(hostname)
        spec = path_spec(
            "crimson_seastore_raw_neg", hostname, path, "seastore", method="raw"
        )
        self.apply_rejected(spec, "method raw only supports bluestore")

    def tc06(self):
        """Zap one BlueStore LVM OSD and let the same spec deploy it again."""
        hostname = self.hostname_for(self.config.get("host", "node4"))
        before = self.up_osd_ids()
        path = self.used_path(hostname)
        daemons = self.daemons_for(hostname, BLUESTORE_LVM_SERVICE)
        if len(daemons) != 1:
            raise AssertionError(
                f"expected one {BLUESTORE_LVM_SERVICE} daemon on {hostname}, "
                f"found {daemons}"
            )
        osd_id = str(daemons[0]["daemon_id"])
        self.sh(["ceph", "orch", "set-unmanaged", BLUESTORE_LVM_SERVICE])
        try:
            self.sh(
                ["ceph", "orch", "osd", "rm", osd_id, "--replace", "--zap"],
                timeout=600,
            )
            self.wait_until(
                f"{path} available",
                lambda: self.device_available(hostname, path),
                timeout=600,
            )
            self.sh(["ceph", "orch", "set-managed", BLUESTORE_LVM_SERVICE])
            self._wait_redeploy(hostname, osd_id, len(before))
        finally:
            self.sh(
                ["ceph", "orch", "set-managed", BLUESTORE_LVM_SERVICE],
                check_status=False,
            )
        self.assert_metadata(osd_id, "bluestore")
        self.io_check()

    def _wait_redeploy(self, hostname, osd_id, count):
        """Wait until the zapped OSD is up again. Start it if it stays stopped."""
        started = {"done": False}

        def ready():
            daemons = self.daemons_for(hostname, BLUESTORE_LVM_SERVICE)
            target = None
            for daemon in daemons:
                if str(daemon.get("daemon_id")) == str(osd_id):
                    target = daemon
                    break
            if target is None:
                return False
            if _running(target):
                total, up, in_osd = self.osd_counts()
                return total == count and up == count and in_osd == count
            desc = str(target.get("status_desc") or "")
            if "stopped" in desc and not started["done"]:
                self.sh(["ceph", "orch", "daemon", "start", f"osd.{osd_id}"])
                started["done"] = True
            return False

        self.wait_until(f"osd.{osd_id} redeployed", ready, timeout=600)

    def tc02(self):
        """Deploy BlueStore raw on node4's spare disk."""
        hostname, path, osd_id = self.deploy_on_spare(
            self.config.get("host", "node4"),
            "crimson_bluestore_raw",
            "bluestore",
            "raw",
        )
        if path in self.pv_names(hostname):
            raise AssertionError(f"{path} on {hostname} has an LVM PV")
        self.assert_metadata(osd_id, "bluestore")
        self.io_check()

    def tc03(self):
        """Deploy SeaStore LVM on node3's spare disk and run I/O."""
        hostname, path, osd_id = self.deploy_on_spare(
            self.config.get("host", "node3"),
            "crimson_seastore_lvm",
            "seastore",
            "lvm",
        )
        if path not in self.pv_names(hostname):
            raise AssertionError(f"{path} on {hostname} has no LVM PV")
        text = self.ceph_volume_list(hostname, osd_id)
        if not re.search(r"objectstore\s+seastore", text):
            raise AssertionError(f"ceph-volume did not report seastore:\n{text}")
        meta = self.osd_metadata(osd_id)
        if meta.get("osd_type") != "crimson":
            raise AssertionError(f"osd.{osd_id} osd_type={meta.get('osd_type')!r}")
        self.io_check()

    def tc03_metadata(self):
        """Require SeaStore metadata to name the object store.

        This fails on the current build. IBMCEPH-23137.
        """
        osd_id = None
        for daemon in self.osd_daemons():
            if daemon.get("service_name") == "osd.crimson_seastore_lvm" and _running(
                daemon
            ):
                osd_id = daemon["daemon_id"]
                break
        if osd_id is None:
            raise AssertionError("no running osd.crimson_seastore_lvm daemon")
        meta = self.osd_metadata(osd_id)
        actual = meta.get("osd_objectstore")
        if meta.get("osd_type") != "crimson" or actual != "seastore":
            raise AssertionError(
                f"osd.{osd_id} osd_type={meta.get('osd_type')!r} "
                f"osd_objectstore={actual!r}; expected osd_objectstore 'seastore' "
                "(IBMCEPH-23137)"
            )

    def tc07(self):
        """Add a second BlueStore LVM OSD on node2's spare disk."""
        hostname = self.hostname_for(self.config.get("host", "node2"))
        before_on_host = [
            daemon
            for daemon in self.osd_daemons()
            if daemon.get("hostname") == hostname and _running(daemon)
        ]
        if len(before_on_host) < 1:
            raise AssertionError(f"{hostname} has no running OSD to scale from")
        _, _, osd_id = self.deploy_on_spare(
            self.config.get("host", "node2"),
            "crimson_bluestore_lvm_scale",
            "bluestore",
            "lvm",
        )
        running = [
            daemon
            for daemon in self.osd_daemons()
            if daemon.get("hostname") == hostname and _running(daemon)
        ]
        if len(running) < 2:
            raise AssertionError(f"{hostname} has {len(running)} running OSDs")
        self.assert_metadata(osd_id, "bluestore")
        self.io_check()

    def cli(self, extra):
        """Run ``ceph orch apply osd`` and return stdout plus stderr."""
        out, err = self.sh(
            ["ceph", "orch", "apply", "osd", *extra],
            check_status=False,
            timeout=180,
        )
        text = f"{out}\n{err}"
        log.info("ceph orch apply osd %s\n%s", " ".join(extra), text)
        return text

    def cli_usage(self):
        """The OSD apply CLI requires --all-available-devices."""
        text = self.cli(
            ["--osd-type", "crimson", "--objectstore", "bluestore", "--method", "lvm"]
        )
        if "--all-available-devices is required" not in text:
            raise AssertionError(text)

    def remove_all_available(self):
        """Stop cephadm from managing the CLI OSD service.

        ``--force`` is required once that service has created an OSD.
        The service stays in ``ceph orch ls`` as unmanaged until that OSD
        is removed, so this wait accepts the unmanaged entry and the caller
        zaps the OSD next.
        """

        def stopped():
            self.sh(
                ["ceph", "orch", "rm", ALL_AVAILABLE, "--force"],
                check_status=False,
            )
            svc = self.service(ALL_AVAILABLE)
            if svc is None or svc.get("unmanaged"):
                log.info("%s is removed or unmanaged", ALL_AVAILABLE)
                return True
            log.info("%s is still managed", ALL_AVAILABLE)
            return False

        self.wait_until(f"{ALL_AVAILABLE} unmanaged", stopped, timeout=180, interval=5)

    def osd_removal_pending(self, osd_ids):
        """Return True while any of these OSDs is still in ``orch osd rm``."""
        wanted = {int(osd_id) for osd_id in osd_ids}
        out, err = self.sh(
            ["ceph", "orch", "osd", "rm", "status", "-f", "json"],
            check_status=False,
            timeout=180,
        )
        text = f"{out}\n{err}"
        if "No OSD remove/replace operations reported" in text:
            return False
        try:
            status = json.loads(out) if out.strip() else []
        except json.JSONDecodeError as exc:
            raise AssertionError(f"osd rm status was not JSON:\n{text}") from exc
        if isinstance(status, dict):
            status = status.get("osds") or status.get("status") or []
        if not status:
            return False
        pending = set()
        for entry in status:
            if isinstance(entry, dict) and entry.get("osd_id") is not None:
                pending.add(int(entry["osd_id"]))
        log.info("OSD removal still pending: %s", sorted(pending & wanted))
        return bool(pending & wanted)

    def assert_cli_osd(self, osd_id, objectstore):
        """Require a CLI-created OSD to be crimson with the requested store.

        SeaStore metadata omits ``osd_objectstore`` on this build
        (IBMCEPH-23137). That field is covered by tc03-metadata. This
        check only requires the SeaStore daemon to be crimson.
        """
        if objectstore == "seastore":
            meta = self.osd_metadata(osd_id)
            actual_type = meta.get("osd_type")
            log.info(
                "osd.%s osd_type=%s osd_objectstore=%s",
                osd_id,
                actual_type,
                meta.get("osd_objectstore"),
            )
            if actual_type != "crimson":
                raise AssertionError(f"osd.{osd_id} osd_type={actual_type!r}")
            return
        self.assert_metadata(osd_id, objectstore)

    def wait_for_new_running_osds(self, before_running, baseline):
        """Wait until this apply has a new running OSD and the old ones stay up."""
        found = []

        def ready():
            current = self.running_osd_ids(refresh=True)
            if not before_running <= current:
                log.info(
                    "baseline OSDs missing: %s",
                    sorted(before_running - current),
                )
                return False
            added = (current - before_running) - set(baseline)
            found[:] = sorted(added)
            log.info("new running OSDs: %s", found)
            return bool(found)

        self.wait_until(
            "new CLI OSD running",
            ready,
            timeout=600,
            interval=10,
        )
        return set(found)

    def release_cli_osds(self, keep_ids, spares):
        """Remove the CLI service, zap OSDs it created, and free the spare disk."""
        if self.service(ALL_AVAILABLE) is not None:
            self.remove_all_available()
        extra = sorted(
            (self.all_osd_ids() | self.osd_daemon_ids(refresh=True)) - set(keep_ids)
        )
        for osd_id in extra:
            log.info("Removing OSD %s created by %s", osd_id, ALL_AVAILABLE)
            self.sh(
                ["ceph", "orch", "osd", "rm", str(osd_id), "--zap"],
                timeout=600,
                check_status=False,
            )

        def released():
            if extra and self.osd_removal_pending(extra):
                return False
            present = self.all_osd_ids() | self.osd_daemon_ids(refresh=True)
            still = present & set(extra)
            if still:
                log.info("CLI OSDs still present: %s", sorted(still))
                return False
            svc = self.service(ALL_AVAILABLE)
            if svc is not None:
                log.info(
                    "%s still listed, unmanaged=%s",
                    ALL_AVAILABLE,
                    svc.get("unmanaged"),
                )
                return False
            missing = set(spares) - self.available_data_disks()
            if missing:
                log.info("Spare disks not available yet: %s", sorted(missing))
                return False
            return True

        self.wait_until(
            "CLI OSD removed and spare disk free",
            released,
            timeout=600,
            interval=10,
        )

    def cli_negative(self):
        """Invalid CLI combinations must return the spec validation text.

        This fails on the current build. IBMCEPH-23085. The OSD set must
        still be unchanged.
        """
        before = self.up_osd_ids()
        checks = [
            (
                [
                    "--all-available-devices",
                    "--osd-type",
                    "crimson",
                    "--objectstore",
                    "seastore",
                    "--method",
                    "raw",
                ],
                "method raw only supports bluestore",
            ),
            (
                [
                    "--all-available-devices",
                    "--osd-type",
                    "crimson",
                    "--objectstore",
                    "invalid_value",
                ],
                "invalid_value is not supported",
            ),
        ]
        try:
            for extra, expect in checks:
                text = self.cli(extra)
                if expect not in text:
                    raise AssertionError(
                        f"expected {expect!r} in:\n{text}\n(IBMCEPH-23085)"
                    )
                after = self.up_osd_ids()
                if after != before:
                    raise AssertionError(f"OSD set changed from {before} to {after}")
        finally:
            self.sh(["ceph", "orch", "rm", ALL_AVAILABLE], check_status=False)

    def cli_positive(self):
        """Deploy each valid CLI combination, then free the spare disk.

        ``--all-available-devices`` uses the remaining spare disk. The
        next combination starts only after the new OSD is running, the
        service is removed, that OSD is zapped, and the disk is available
        again. Removing the service as soon as the apply is scheduled
        leaves the disk busy for the next combination.
        """
        combos = [
            ("bluestore", "lvm"),
            ("bluestore", "raw"),
            ("seastore", "lvm"),
        ]
        baseline = self.all_osd_ids()
        spares = self.available_data_disks()
        if not spares:
            raise AssertionError("no spare data disk for --all-available-devices")
        try:
            for objectstore, method in combos:
                before_running = self.running_osd_ids(refresh=True)
                text = self.cli(
                    [
                        "--all-available-devices",
                        "--osd-type",
                        "crimson",
                        "--objectstore",
                        objectstore,
                        "--method",
                        method,
                    ]
                )
                if "Scheduled" not in text:
                    raise AssertionError(f"CLI apply was not scheduled:\n{text}")
                added = self.wait_for_new_running_osds(before_running, baseline)
                for osd_id in sorted(added):
                    self.assert_cli_osd(osd_id, objectstore)
                self.release_cli_osds(baseline, spares)
        finally:
            self.release_cli_osds(baseline, spares)


def run(ceph_cluster, **kw):
    """Dispatch one Crimson OSD step from the suite config.

    Args:
        ceph_cluster: cluster built by run.py
        kw: suite config. ``config.step`` selects the case.

    Returns:
        0 on success, 1 on failure
    """
    config = kw.get("config") or {}
    step = config.get("step")
    if not step:
        log.error("config.step is required")
        return 1
    try:
        CrimsonOsdTest(ceph_cluster, config).execute(step)
    except Exception as exc:
        log.exception("Crimson step %s failed: %s", step, exc)
        return 1
    log.info("Crimson step %s passed", step)
    return 0
