import json
import threading
from time import sleep

from ceph.ceph import CommandFailed
from ceph.nvmeof.initiators.linux import Initiator
from ceph.parallel import parallel
from ceph.utils import get_node_by_id
from tests.nvmeof.workflows.exceptions import NoDevicesFound
from tests.nvmeof.workflows.log_collect import (
    arm_initiator_connect_window,
    collect_initiator_fio_dmesg,
    collect_open_initiator_window,
    get_node_timestamp,
    safe_collect_open_initiator_windows,
)
from utility.log import Log
from utility.retry import retry
from utility.utils import config_dict_to_string, log_json_dump, run_fio

LOG = Log(__name__)
Initiators = {}


class NVMeInitiator(Initiator):
    def __init__(self, node, nqn=""):
        super().__init__(node)
        self.discovery_port = 8009
        self.subsys_key = None
        self.host_key = None
        # TODO: Need to cosume initiator nqn rather than getting from outside
        self.nqn = nqn
        self.auth_mode = ""
        self._fio_dmesg_since = None
        self._fio_dmesg_collected = False
        self._fio_dmesg_lock = threading.Lock()

    def fetch_lsblk_nvme_devices_dict(self):
        """Validate all devices at client side.

        Args:
            uuids: List of Namespace UUIDs
        Returns:
            boolean
        """
        out, _ = self.node.exec_command(
            cmd=" lsblk -I 8,259 -o name,wwn --json", sudo=True
        )
        out = json.loads(out)["blockdevices"]
        return out

    def fetch_anastate(self, device):
        """
        Fetch the ANA state of the given device for each gateway
        Args:
            device: NVMe device path
        Returns:
            ANA state of the device
        """
        out, _ = self.list_subsys(**{"device": device, "output-format": "json"})
        subsystems = json.loads(out)[0].get("Subsystems")
        paths = {"optimized": [], "inaccessible": []}
        for subsys in subsystems:
            for path in subsys.get("Paths"):
                if path.get("State") == "live" and path.get("ANAState") == "optimized":
                    paths["optimized"].extend(
                        [path.get("Address").split("traddr=")[1].split(",")[0]]
                    )
                else:
                    paths["inaccessible"].extend(
                        [path.get("Address").split("traddr=")[1].split(",")[0]]
                    )
        return paths

    def fetch_lsblk_nvme_devices(self):
        """Validate all devices at client side.

        Args:
            uuids: List of Namespace UUIDs
        Returns:
            boolean
        """
        out = self.fetch_lsblk_nvme_devices_dict()
        uuids = sorted(
            [
                i["wwn"].removeprefix("uuid.")
                for i in out
                if (i.get("wwn") or "").startswith("uuid.")
            ]
        )
        LOG.debug(f"[ {self.node.hostname} ] LSBLK UUIds : {log_json_dump(out)}")
        return uuids

    def connect_targets(self, gateway, config):
        if not config:
            config = self.config

        # Arm connect→disconnect dmesg/journalctl window (per connect cycle).
        arm_initiator_connect_window(self.node)

        # Discover the subsystem endpoints
        cmd_args = {
            "transport": "tcp",
            "traddr": gateway.node.ip_address,
        }
        json_format = {"output-format": "json"}

        discovery_port = {"trsvcid": self.discovery_port}
        _disc_cmd = {**cmd_args, **discovery_port, **json_format}

        nqns_discovered, _ = self.discover(**_disc_cmd)
        LOG.debug(nqns_discovered)

        # connect-all
        connect_all = {}
        if config["nqn"] == "connect-all":
            connect_all = {"ctrl-loss-tmo": 3600}
            # Add authentication parameters based on auth_mode
            if self.auth_mode == "bidirectional":
                if not self.host_key or not self.subsys_key:
                    raise Exception(
                        f"Bidirectional auth requires both host_key and subsys_key. "
                        f"host_key={'set' if self.host_key else 'missing'}, "
                        f"subsys_key={'set' if self.subsys_key else 'missing'}"
                    )
                # In nvme-cli connect-all doesn't accept dhchap-ctrl-secret for now
                cmd_args.update(
                    {
                        "dhchap-secret": self.host_key,
                        "dhchap-ctrl-secret": self.subsys_key,
                    }
                )
            elif self.auth_mode == "unidirectional":
                if not self.host_key:
                    raise Exception(
                        "Unidirectional auth requires host_key but it is not set. "
                        "Please ensure initiator is configured with authentication keys."
                    )
                cmd_args.update({"dhchap-secret": self.host_key})
            cmd = {**discovery_port, **cmd_args, **connect_all}
            self.connect_all(**cmd)
            self.list()
            return

        # Connect to individual targets of a subsystem
        listener_port = config.get("listener_port")
        subsystems = config.get("subsystems")
        subsystem = config["nqn"]
        if subsystem == "discover-all":
            if not subsystems:
                raise Exception("subsystems must be provided when nqn is discover-all")
            allowed_subsystems = set(subsystems)
        else:
            allowed_subsystems = {subsystem}
        sub_endpoints = []
        discovered_records = json.loads(nqns_discovered)["records"]

        # Log what was discovered for debugging
        LOG.debug(f"Looking for subsystem: {subsystem}, listener_port: {listener_port}")
        LOG.debug(f"Discovered records: {discovered_records}")

        # First, try to find exact match (both subnqn and trsvcid match)
        for nqn in discovered_records:
            if nqn["subnqn"] in allowed_subsystems and (
                listener_port is None or nqn["trsvcid"] == str(listener_port)
            ):
                sub_endpoints.append(nqn)

        # If no exact match, try matching by subnqn only (in case port differs)
        if not sub_endpoints:
            for nqn in discovered_records:
                if nqn["subnqn"] in allowed_subsystems:
                    LOG.warning(
                        f"Found subsystem {nqn['subnqn']} but with different port "
                        f"(discovered: {nqn['trsvcid']}, expected: {listener_port}). "
                        f"Using discovered port."
                    )
                    sub_endpoints.append(nqn)

        if not sub_endpoints:
            # Provide more detailed error message showing what was discovered
            discovered_subsystems = [r["subnqn"] for r in discovered_records]
            discovered_ports = [r["trsvcid"] for r in discovered_records]
            raise Exception(
                f"Subsystem {subsystem} not found. "
                f"Discovered subsystems: {discovered_subsystems}, "
                f"Discovered ports: {discovered_ports}, "
                f"Gateway: {gateway.node.ip_address}"
            )

        for sub_endpoint in sub_endpoints:
            # Fallback: If auth is required but not configured, try to find auth from another
            # initiator on the same node (safety net in case prepare_io_execution didn't handle it)
            if (self.auth_mode or config.get("inband_auth")) and not self.host_key:
                for (node_id, nqn), initiator in Initiators.items():
                    if node_id == self.node.id and initiator.host_key:
                        LOG.warning(
                            f"Auth required but missing. Copying from existing initiator "
                            f"(node={node_id}, nqn={nqn})"
                        )
                        self.host_key = initiator.host_key
                        self.subsys_key = initiator.subsys_key
                        if not self.auth_mode and initiator.auth_mode:
                            self.auth_mode = initiator.auth_mode
                        break

            conn_args = {
                "transport": "tcp",
                "traddr": sub_endpoint["traddr"],
                "trsvcid": sub_endpoint["trsvcid"],
                "nqn": sub_endpoint["subnqn"],
            }
            if self.auth_mode == "bidirectional":
                if not self.host_key or not self.subsys_key:
                    raise Exception(
                        f"Bidirectional auth requires both host_key and subsys_key. "
                        f"host_key={'set' if self.host_key else 'missing'}, "
                        f"subsys_key={'set' if self.subsys_key else 'missing'}"
                    )
                conn_args.update(
                    {
                        "dhchap-secret": self.host_key,
                        "dhchap-ctrl-secret": self.subsys_key,
                    }
                )
            elif self.auth_mode == "unidirectional":
                if not self.host_key:
                    raise Exception(
                        "Unidirectional auth requires host_key but it is not set. "
                        "Please ensure initiator is configured with authentication keys."
                    )
                conn_args.update({"dhchap-secret": self.host_key})

            LOG.debug(self.connect(**conn_args))
        self.list()

    def gen_dhchap_key(self, **kwargs):
        """Generates the TLS key.
        Example::
            kwargs:
                subsystem: NQN of subsystem
        """
        return self.execute(
            cmd=f"nvme gen-dhchap-key {config_dict_to_string(kwargs)}",
            sudo=True,
        )

    @retry((NoDevicesFound))
    def list_devices(self):
        """List NVMe targets."""
        targets = self.list_spdk_drives()
        if not targets:
            raise NoDevicesFound(f"NVMe Targets not found on {self.node.hostname}")
        LOG.debug(targets)
        return targets

    def _collect_fio_window_dmesg(self):
        """Dump initiator dmesg/journalctl -k for the active FIO window.

        Soft check: Cluster Logs always. Index Comments are owned by the
        connect→disconnect window when armed (FIO stays artifact-only then);
        otherwise FIO may publish Comments. HA reconnect noise suppressed from
        Comments. Thread-safe and idempotent so HA ``stop_fio`` + ``start_fio``
        finally cannot double-collect the same window.
        """
        with self._fio_dmesg_lock:
            if self._fio_dmesg_collected or not self._fio_dmesg_since:
                return
            since = self._fio_dmesg_since
            self._fio_dmesg_collected = True
            self._fio_dmesg_since = None
        try:
            collect_initiator_fio_dmesg(self.node, since=since)
        except Exception as exc:  # noqa: BLE001
            # Collector hard-failure only (content ERRORS are logged inside helper).
            LOG.error(
                "FIO-window dmesg collection failed on %s: %s",
                self.node.hostname,
                exc,
            )

    def _collect_connect_window_dmesg(self):
        """Collect connect→disconnect dmesg/journalctl just before disconnect."""
        try:
            collect_open_initiator_window(self.node)
        except Exception as exc:  # noqa: BLE001
            LOG.error(
                "Connect-window dmesg collection failed on %s: %s",
                self.node.hostname,
                exc,
            )

    def disconnect(self, **kwargs):
        """Disconnect subsystem; collect connect-window logs first."""
        self._collect_connect_window_dmesg()
        return super().disconnect(**kwargs)

    def disconnect_all(self):
        """Disconnect all controllers; collect connect-window logs first."""
        self._collect_connect_window_dmesg()
        return super().disconnect_all()

    def stop_fio(self):
        """Stop any running FIO processes on the client node.

        Sends SIGTERM first to allow fio to flush, then SIGKILL after 5 seconds
        if any processes remain. Collects FIO-window dmesg once after stop when
        this initiator started FIO via start_fio().
        """
        LOG.info(f"Stopping FIO on node {self.node.hostname}")
        try:
            self.node.exec_command(cmd="pkill -SIGTERM fio", sudo=True)
            sleep(5)
        except Exception:
            # pkill exits non-zero when no matching process is found; that is fine.
            pass
        try:
            self.node.exec_command(cmd="pkill -9 fio", sudo=True)
        except Exception:
            pass
        LOG.info(f"FIO stopped on node {self.node.hostname}")
        self._collect_fio_window_dmesg()

    def start_fio(
        self, io_size="100%", runtime=None, paths=None, serial=False, **kwargs
    ):
        """Start FIO on the all targets on client node.

        Args:
            io_size: Size of the IO to be performed
            runtime: FIO runtime in seconds. Sent with ``io_size`` as the
                working set. A time-based job with no size writes the whole
                device (``100%``) and can hit ENOSPC before ``--runtime`` ends.
            paths: List of paths to perform IO on
            serial (bool): When True, run fio on each path sequentially (one at
                a time).  When False (default), all paths are spawned in parallel
                via the thread pool.
            stop_io (bool): When True, stop any running FIO processes on this
                            node and return immediately without starting new IO.
            check_exit (bool): When True, raise CommandFailed if any FIO run exits
                nonzero. Failed I/O then cannot pass silently. Off by default.
            **kwargs: Additional arguments for FIO

        After FIO finishes (or is stopped), initiator kernel/dmesg for the FIO
        time window is archived under Cluster Logs; ERROR/Comments only for
        real err+ content (HA reconnect noise suppressed).
        """
        # Handle stop_io before any IO is set up.
        if kwargs.get("stop_io"):
            self.stop_fio()
            return []

        if not paths:
            LOG.info("No paths provided, fetching all devices")
            paths = self.list_devices()
            LOG.info(f"All devices found are {paths}")
        else:
            LOG.info(f"Paths provided are {paths}")

        if not paths:
            raise Exception("No paths found")

        results = []
        io_args = {}

        if io_size:
            io_args["size"] = io_size
        if runtime:
            io_args["run_time"] = runtime

        # Update io_args if test_name is provided
        if kwargs.get("test_name"):
            io_args.update({"test_name": kwargs.get("test_name")})

        # Update io_args if iodepth is provided
        if kwargs.get("iodepth"):
            io_args.update({"iodepth": kwargs.get("iodepth")})

        # Update io_args if time_based is provided
        if kwargs.get("time_based"):
            io_args.update({"time_based": kwargs.get("time_based")})

        # Update io_args if rwmixread is provided
        if kwargs.get("rwmixread"):
            io_args.update({"rwmixread": kwargs.get("rwmixread")})

        # Update io_args if block size is provided (e.g. top-connection bucket sweep)
        if kwargs.get("bs"):
            io_args.update({"bs": kwargs.get("bs")})

        # Update io_args if io_type is provided
        if kwargs.get("io_type"):
            io_args.update({"io_type": kwargs.get("io_type")})

        # Check whether to execute blkdiscard
        # For read only namespaces, blkdiscard is not required
        blkdiscard_cmd = kwargs.get("execute_blkdiscard", True)

        def _is_block_device(path):
            try:
                self.node.exec_command(cmd=f"test -b {path}", sudo=True)
                return True
            except CommandFailed:
                return False

        def _build_io_args(path):
            _io_args = {}
            if blkdiscard_cmd:
                if not _is_block_device(path):
                    LOG.warning(
                        "Skipping blkdiscard; %s is not a block device "
                        "(path may have vanished under ANA/ALB)",
                        path,
                    )
                else:
                    try:
                        self.node.exec_command(cmd=f"blkdiscard {path}", sudo=True)
                    except CommandFailed as exc:
                        # Race: device removed between test -b and discard.
                        if "not a block device" in str(exc).lower():
                            LOG.warning(
                                "blkdiscard skipped; %s vanished: %s", path, exc
                            )
                        else:
                            raise
            else:
                LOG.info(f"Skipping blkdiscard for {path}")
            if io_args.get("test_name"):
                _io_args["test_name"] = (
                    f"{io_args['test_name']}-{path.replace('/', '_')}"
                )
            _io_args.update(
                {
                    "device_name": path,
                    "client_node": self.node,
                    "long_running": True,
                    "cmd_timeout": "notimeout",
                    "verbose": True,
                }
            )
            if kwargs.get("output_dir"):
                _io_args.update(
                    {
                        "test_name": f"{kwargs['test_name']}-{path.replace('/', '_')}",
                        "output_format": "json",
                        "output_dir": kwargs["output_dir"],
                    }
                )
            return {**io_args, **_io_args}

        with self._fio_dmesg_lock:
            self._fio_dmesg_since = get_node_timestamp(self.node)
            self._fio_dmesg_collected = False
        try:
            if serial:
                # Run fio on each path one at a time — no threads, no parallel context.
                # ANA/ALB can remove sibling device nodes between serial jobs
                # (YIZUYC: /dev/nvme0n2 gone after FIO on n1).
                LOG.info("Running FIO serially on %d path(s)", len(paths))
                skipped = []
                for path in paths:
                    if not _is_block_device(path):
                        sleep(2)
                        if not _is_block_device(path):
                            LOG.warning(
                                "Skipping vanished path %s before serial FIO", path
                            )
                            skipped.append(path)
                            continue
                    LOG.info("FIO on %s", path)
                    results.append(run_fio(**_build_io_args(path)))
                if skipped:
                    LOG.warning(
                        "Serial FIO skipped %d vanished path(s): %s",
                        len(skipped),
                        skipped,
                    )
                if not results:
                    raise CommandFailed(
                        f"No FIO runs completed; all {len(paths)} path(s) vanished: "
                        f"{paths}"
                    )
            else:
                # Use max_workers to ensure all FIO processes can start simultaneously
                with parallel(max_workers=len(paths) + 4) as p:
                    # Configure SSH MaxSessions to accommodate max_workers
                    max_workers = len(paths) + 4
                    required_sessions = max_workers + 10  # Add buffer for safety
                    try:
                        # Backup original sshd_config
                        self.node.exec_command(
                            cmd="cp /etc/ssh/sshd_config /etc/ssh/sshd_config.backup",
                            sudo=True,
                        )

                        # Update MaxSessions in sshd_config
                        self.node.exec_command(
                            cmd=f"sed -i 's/^#*MaxSessions.*/MaxSessions {required_sessions}/' /etc/ssh/sshd_config",
                            sudo=True,
                        )

                        # Add MaxSessions if it doesn't exist
                        self.node.exec_command(
                            cmd=(
                                f"grep -q '^MaxSessions' /etc/ssh/sshd_config || "
                                f"echo 'MaxSessions {required_sessions}' >> /etc/ssh/sshd_config"
                            ),
                            sudo=True,
                        )

                        # Restart sshd service to apply changes
                        self.node.exec_command(cmd="systemctl restart sshd", sudo=True)

                        LOG.info(
                            f"Configured SSH MaxSessions to {required_sessions} for max_workers={max_workers}"
                        )
                        sleep(3)  # To ensure sshd restarted
                    except Exception as e:
                        LOG.warning(f"Failed to configure SSH MaxSessions: {e}")

                    for path in paths:
                        p.spawn(run_fio, **_build_io_args(path))
                    for op in p:
                        results.append(op)
            if kwargs.get("check_exit"):
                failed = [r for r in results if r and r[2] != 0]
                if failed:
                    raise CommandFailed(
                        f"FIO exited nonzero on {len(failed)} of {len(results)} "
                        f"run(s); first exit code {failed[0][2]}"
                    )
            return results
        finally:
            self._collect_fio_window_dmesg()

    def register(self, base, register_args, nrkey, client_node):
        """
        Helper to perform the register_reservation and report_reservation on a client.
        Validate the report for nrkey
        Parameters:
        base: Common/base arguments needed for reservation that includes device name and NSID
        register_args: Additional args for registering from config file
        nrkey: New Reservation Key generated from test module
        client_node: initiator node on which commands are run
        """
        register_out = self.register_reservation(
            **{**base, **register_args, "nrkey": nrkey}
        )
        namespace = base.get("device")
        nsid = base.get("namespace-id")
        LOG.debug(
            f"Register ({namespace} nsid {nsid} on {client_node.hostname}): {register_out}"
        )
        report_out, report_err = self.report_reservation(**base)
        LOG.debug(
            f"Register Report for ({namespace} nsid {nsid} on {client_node.hostname}): {report_out}"
        )
        return register_out, report_out

    def acquire(self, base, acquire_args, crkey, client_node):
        """
        Helper to perform the acquire_reservation and report_reservation on a client.
        Validate the report for rtype and rcsts
        Parameters:
        base: Common/base arguments needed for reservation that includes device name and NSID
        acquire_args: Additional args for acquiring reservation from config file
        crkey: Current Reservation Key generated from test module
        client_node: initiator node on which commands are run
        """
        acquire_out = self.acquire_reservation(
            **{**base, **acquire_args, "crkey": crkey}
        )
        namespace = base.get("device")
        nsid = base.get("namespace-id")
        LOG.debug(
            f"Acquire ({namespace} nsid {nsid} on {client_node.hostname}): {acquire_out}"
        )

        report_out, report_err = self.report_reservation(**base)
        LOG.debug(
            f"Acquire Report for ({namespace} nsid {nsid} on {client_node.hostname}): {report_out}"
        )
        data = json.loads(report_out)
        regctlext = data.get("regctlext", [])
        first_entry = regctlext[0] if regctlext else {}
        rtype_value = data.get("rtype")
        rcsts_value = first_entry.get("rcsts") if first_entry else None
        if rtype_value == acquire_args.get("rtype") and rcsts_value == 1:
            LOG.info(
                f"Acquire Report validation successfull for ({namespace} nsid {nsid} on {client_node.hostname}: "
                f"rcsts is {rcsts_value}, rtype is {rtype_value})"
            )
        else:
            raise Exception(
                f"Acquire Report validation **failed** for ({namespace} nsid {nsid} on {client_node.hostname}): "
                f"rcsts is {rcsts_value}, rtype is {rtype_value})"
            )
        return acquire_out, report_out

    def release(self, base, release_args, crkey, client_node):
        """
        Helper to perform the release_reservation and report_reservation on a client.
        Validate the report for rcsts
        Parameters:
        base: Common/base arguments needed for reservation that includes device name and NSID
        release_args: Additional args for releasing NS
        crkey: Current Reservation Key generated from test module
        client_node: initiator node on which commands are run
        """
        release_out = self.release_reservation(
            **{**base, **release_args, "crkey": crkey}
        )
        namespace = base.get("device")
        nsid = base.get("namespace-id")
        LOG.debug(
            f"Release ({namespace} nsid {nsid} on {client_node.hostname}): {release_out}"
        )

        report_out, report_err = self.report_reservation(**base)
        LOG.debug(
            f"Release Report for ({namespace} nsid {nsid} on {client_node.hostname}): {report_out}"
        )
        data = json.loads(report_out)
        regctlext = data.get("regctlext", [])
        first_entry = regctlext[0] if regctlext else {}
        rcsts_value = first_entry.get("rcsts") if first_entry else None
        if rcsts_value == 0:
            LOG.info(
                f"Release Report validation successfull for ({namespace} nsid {nsid} on {client_node.hostname}:"
                f"rcsts value is {rcsts_value})"
            )
        else:
            raise Exception(
                f"Release Report validation **failed** for ({namespace} nsid {nsid} on {client_node.hostname}): "
                f"rcsts_value is ({rcsts_value}) which says {client_node.hostname} is still reservation holder"
            )
        return release_out, report_out

    def unregister(self, base, unregister_args, crkey, client_node):
        """
        Helper to perform the unregister_reservation and report_reservation on a client.
        Validate the report for crkey
        Parameters:
        base: Common/base arguments needed for reservation that includes device name and NSID
        unregister_args: Additional args for unregistering NS from config file
        crkey: Current Reservation Key generated from test module
        client_node: initiator node on which commands are run
        """
        unregister_out = self.register_reservation(
            **{**base, **unregister_args, "crkey": crkey}
        )
        namespace = base.get("device")
        nsid = base.get("namespace-id")
        LOG.debug(
            f"Unregister ({namespace} nsid {nsid} on {client_node.hostname}): {unregister_out}"
        )

        report_out, report_err = self.report_reservation(**base)
        LOG.debug(
            f"Unregister Report for ({namespace} nsid {nsid} on {client_node.hostname}): {report_out}"
        )
        data = json.loads(report_out)
        regctl_count = data.get("regctl")
        if regctl_count == 0:
            LOG.info("No registered controllers left; regctl is 0")
        else:
            raise Exception(f"Other registrants remain; regctl={regctl_count}")

        return unregister_out, report_out


@retry((IOError, TimeoutError, CommandFailed), tries=7, delay=2)
def fetch_gw_paths_for_namespaces(client, ns_device):
    """
    Fetch the optimized and inaccessible paths for the namespaces
    serviced by a particular gateway.

    Args:
        gateway: gateway object
        ana_id: ana group id of the namespaces
    """
    gw_paths = client.fetch_anastate(ns_device)
    LOG.info(f"Gateway paths : {log_json_dump(gw_paths)}")

    if not gw_paths.get("optimized"):
        raise IOError(f"Namespace is not optimized at {client} initiator")
    return {"namespace": ns_device, "paths": gw_paths}


def fetch_paths_for_namespaces(client, namespaces, devices):
    """
    Fetch the device path for the given namespace UUID
    Args:
        uuid: Namespace UUID
    Returns:
        NVMe device path
    """
    gw_paths = []
    wwn_to_name = {
        (device.get("wwn") or "").removeprefix("uuid."): device["name"]
        for device in devices
    }
    device_names = [
        wwn_to_name.get(ns.get("uuid"))
        for ns in namespaces
        if ns.get("uuid") in wwn_to_name
    ]
    with parallel() as p:
        for ns_device in device_names:
            p.spawn(fetch_gw_paths_for_namespaces, client, ns_device)
        for result in p:
            gw_paths.append(result)
    return gw_paths


def validate_initiator(clients, gateway, namespaces_gw, failed_gw=None):
    """Check whether all namespaces serviced by a particular gateway are optimized
    for that gateway at the initiator and also during failover, check if the failed
    gateway is inaccessible at the initiator.

    Args:
        gateway: gateway object
        namespaces_gw: namespaces related to the gateway
        failed_gw: failed gateway object
    """
    for client in clients:
        devices = client.fetch_lsblk_nvme_devices_dict()
        if not devices:
            raise Exception(
                f"NVMe devices are not available at {client.node.hostname} initiator"
            )
        gw_paths = fetch_paths_for_namespaces(client, namespaces_gw, devices)
        for paths in gw_paths:
            if len(paths.get("paths").get("optimized")) > 1:
                raise Exception(
                    f"Namespace {paths.get('namespace')} has more than one at optimized paths \
                        {client.node.hostname} initiator"
                )
            gw_ip = gateway.node.ip_address
            if paths.get("paths").get("optimized")[0] != gw_ip:
                raise Exception(
                    f"Namespace {paths.get('namespace')} is not optimized for {gw_ip} at \
                        {client.node.hostname} initiator"
                )
            if failed_gw and failed_gw.node.ip_address not in paths.get("paths").get(
                "inaccessible"
            ):
                raise Exception(
                    f"Namespace {paths.get('namespace')} is not inaccessible for {failed_gw.node.ip_address} \
                    at {client.node.hostname} initiator"
                )
    LOG.info(
        f"All namespaces are optimized for all initiators for gateway {gateway.node.ip_address}"
    )


def get_or_create_initiator(node_id, nqn, cluster):
    """Get existing NVMeInitiator or create a new one for each (node_id, nqn)."""
    key = (node_id, nqn)  # Use both as dictionary key

    if key not in Initiators:
        node = get_node_by_id(cluster, node_id)
        Initiators[key] = NVMeInitiator(node, nqn)

    return Initiators[key]


def purge_cached_initiators(node_ids, cluster=None, disconnect=True):
    """Drop cached initiators for nodes so a later test starts without leftover DHCHAP.

    Intended for non-auth HA after an inband-auth test in the same process.
    Does not alter prepare_io_execution behavior.

    Args:
        node_ids: Node ids to purge (e.g. ``{\"node14\"}``).
        cluster: Ceph cluster (required when disconnect=True).
        disconnect: Run ``nvme disconnect-all`` on each node before purge.
    """
    node_ids = set(node_ids)
    if disconnect:
        if cluster is None:
            raise ValueError("cluster is required when disconnect=True")
        nodes = []
        for nid in node_ids:
            try:
                nodes.append(get_node_by_id(cluster, nid))
            except Exception as err:
                LOG.warning("resolve node failed for node=%s: %s", nid, err)
        if nodes:
            safe_collect_open_initiator_windows(nodes=nodes)
        for node in nodes:
            try:
                Initiator(node).disconnect_all()
            except Exception as err:
                LOG.warning(
                    "disconnect_all failed for node=%s: %s",
                    getattr(node, "id", node),
                    err,
                )
    for key in [k for k in Initiators if k[0] in node_ids]:
        LOG.info("Purging cached initiator entry %s", key)
        del Initiators[key]


def prepare_io_execution(
    io_clients,
    gateways=None,
    cluster=None,
    return_clients=False,
    pre_configured_initiators=None,
):
    """Prepare FIO Execution.

    Args:
        io_clients: List of IO client configurations
        gateways: List of gateway objects
        cluster: Ceph cluster object
        return_clients: Whether to return the clients list
        pre_configured_initiators: Optional list of pre-configured NVMeInitiator objects.
                                   If provided, these will be used instead of creating new ones.

    Example:
        initiators:                             # Configure Initiators with all pre-req
            - nqn: connect-all
              listener_port: 4420
              node: node10
    """
    # Use a local list to avoid mixing clients from different gateway groups
    local_clients = []

    for io_client in io_clients:
        nqn = io_client.get("nqn")
        if io_client.get("subnqn"):
            nqn = io_client.get("subnqn")

        client = None

        # If pre-configured initiators are provided, try to find a matching one
        if pre_configured_initiators:
            # Try to find an initiator matching (node, nqn)
            for initiator in pre_configured_initiators:
                if initiator.node.id == io_client["node"] and (
                    initiator.nqn == nqn or nqn == "connect-all"
                ):
                    client = initiator
                    LOG.info(
                        f"Using pre-configured initiator for node={io_client['node']}, nqn={nqn}"
                    )
                    # Update nqn if needed (for connect-all case)
                    if nqn and client.nqn != nqn:
                        client.nqn = nqn
                    break

            # If no exact match, try to find any initiator on the same node
            if not client:
                for initiator in pre_configured_initiators:
                    if initiator.node.id == io_client["node"]:
                        client = initiator
                        LOG.info(
                            f"Reusing pre-configured initiator for node={io_client['node']} "
                            f"(nqn={initiator.nqn}, requested nqn={nqn})"
                        )
                        # Update nqn if needed
                        if nqn and client.nqn != nqn:
                            client.nqn = nqn
                        break

        # If no pre-configured initiator found, fall back to existing logic
        if not client:
            client = get_or_create_initiator(io_client["node"], nqn, cluster)
            # Try to copy auth from any existing initiator on the same node
            if not client.host_key:
                for (node_id, _), init in Initiators.items():
                    if node_id == io_client["node"] and init.host_key:
                        LOG.info(
                            f"Copying auth configuration from existing initiator "
                            f"for node={node_id}"
                        )
                        client.host_key = init.host_key
                        client.subsys_key = init.subsys_key
                        if init.auth_mode:
                            client.auth_mode = init.auth_mode
                        break

        client.connect_targets(gateways[0], io_client)
        # Add to local list instead of global Clients to avoid mixing between groups
        if client not in local_clients:
            local_clients.append(client)

    if return_clients:
        return local_clients


@retry(IOError, tries=3, delay=3)
def compare_client_namespace(clients, uuids, FEWR_NAMESPACES=False):
    lsblk_devs = []
    for client in clients:
        lsblk_devs.extend(client.fetch_lsblk_nvme_devices())

    LOG.info(
        f"Expected NVMe Targets : {set(list(uuids))} Vs LSBLK devices: {set(list(lsblk_devs))}"
    )
    if FEWR_NAMESPACES:
        if not set(uuids).issubset(lsblk_devs):
            raise IOError("Few Namespaces are missing!!!")
    else:
        if sorted(uuids) != sorted(set(lsblk_devs)):
            raise IOError("Few Namespaces are missing!!!")
    LOG.info("All namespaces are listed at Client(s)")
    return True
