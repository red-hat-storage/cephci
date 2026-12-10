"""Shared helpers for NFS HA ingress / keepalive / haproxy regression tests."""

import json
import uuid
from time import sleep

import yaml

from ceph.waiter import WaitUntil
from cli.ceph.ceph import Ceph
from cli.exceptions import ConfigError, OperationFailedError
from cli.utilities.filesys import Unmount
from cli.utilities.utils import get_ip_from_node
from tests.nfs import nfs_operations as nfs_ops
from tests.nfs.lib.multi_active.failover import NfsMultiActiveFailover
from tests.nfs.lib.multi_active.ingress_negative import NfsMultiActiveIngressNegative
from tests.nfs.lib.multi_active.validation import NfsMultiActiveValidation
from tests.nfs.nfs_operations import (
    check_nfs_daemons_removed,
    cleanup_cluster,
    create_nfs_via_file_and_verify,
    mount_cleanup_retry,
    nfs_log_parser,
    perform_failover,
)
from utility.log import Log

log = Log(__name__)


class NfsHaIngressHelpers:
    """Common setup / teardown / assertions for NFS HA ingress regressions."""

    @staticmethod
    def strip_vip(vip):
        return vip.split("/")[0] if vip and "/" in str(vip) else vip

    @staticmethod
    def resolve_vip(config, slot=0):
        """Return VIP string from suite config (``vips`` list or ``vip``)."""
        if not config:
            raise ConfigError("Test config is required to resolve VIP")
        vips = config.get("vips") or []
        if not vips and config.get("vip"):
            vips = [config["vip"]]
        if not vips:
            raise ConfigError(
                "No VIP configured. Set 'vip' or 'vips' under the test config."
            )
        if slot >= len(vips):
            raise ConfigError(
                f"Need VIP at index {slot}; only {len(vips)} VIP(s) configured: {vips}"
            )
        return vips[slot]

    @staticmethod
    def require_nfs_nodes(ceph_cluster, count=2):
        nodes = ceph_cluster.get_nodes("nfs")
        if len(nodes) < count:
            raise ConfigError(f"Need at least {count} NFS nodes, found {len(nodes)}")
        return nodes[:count]

    @staticmethod
    def require_clients(ceph_cluster, count=1):
        clients = ceph_cluster.get_nodes("client")
        if len(clients) < count:
            raise ConfigError(f"Need at least {count} clients, found {len(clients)}")
        return clients[:count]

    @staticmethod
    def ceph_cli_node(client):
        """Node for all ``ceph`` CLI (orch, nfs, health). Not for ``cephadm``."""
        return client

    @staticmethod
    def resolve_orch_node(installer, nfs_nodes, client, offline_hostnames=None):
        """Deprecated alias: HA ingress suites always use the client for ``ceph``."""
        return NfsHaIngressHelpers.ceph_cli_node(client)

    @staticmethod
    def enable_nfs_module(client):
        Ceph(client).mgr.module.enable(module="nfs", force=True)
        sleep(2)

    @staticmethod
    def _ingress_mode_from_specs(specs):
        """Infer ingress mode from orch spec documents."""
        for spec in specs or []:
            if spec.get("service_type") != "ingress":
                continue
            if spec.get("spec", {}).get("enable_haproxy_protocol"):
                return "haproxy-protocol"
        for spec in specs or []:
            if spec.get("service_type") == "nfs" and spec.get("spec", {}).get(
                "virtual_ip"
            ):
                return "keepalive-only"
        if any(s.get("service_type") == "ingress" for s in specs or []):
            return "haproxy-standard"
        return None

    @staticmethod
    def _nfs_id_from_specs(specs, service_id=None):
        nfs_id = service_id
        if not nfs_id:
            for spec in specs or []:
                if spec.get("service_type") == "nfs":
                    nfs_id = spec.get("service_id")
                    break
        if not nfs_id:
            for spec in specs or []:
                if spec.get("service_type") == "ingress":
                    nfs_id = spec.get("service_id")
                    break
        return nfs_id

    @staticmethod
    def wait_after_specs_apply(
        ceph_client,
        specs,
        *,
        service_id=None,
        ingress_mode=None,
        timeout=180,
    ):
        """Wait for NFS (+ ingress) daemons after a successful orch apply."""
        nfs_id = NfsHaIngressHelpers._nfs_id_from_specs(specs, service_id=service_id)
        if not nfs_id:
            return
        has_ingress = any(s.get("service_type") == "ingress" for s in specs or [])
        mode = ingress_mode or NfsHaIngressHelpers._ingress_mode_from_specs(specs)
        NfsHaIngressHelpers.wait_ha_cluster_ready(
            ceph_client,
            nfs_id,
            ingress_mode=mode,
            with_ingress=has_ingress,
            timeout=timeout,
        )

    @staticmethod
    def apply_specs(
        cephadm_node,
        specs,
        timeout=180,
        service_id=None,
        nfs_nodes=None,
        ingress_mode=None,
        wait_ha_ready=True,
        *,
        ceph_client,
    ):
        """Apply orch specs via ``cephadm`` on *cephadm_node*; ``ceph`` waits on *ceph_client*."""
        ok = create_nfs_via_file_and_verify(
            installer_node=cephadm_node,
            nfs_objects=specs,
            timeout=timeout,
            nfs_nodes=nfs_nodes,
            service_id=service_id,
        )
        if not ok:
            raise OperationFailedError(
                f"Failed to apply/verify NFS specs for service_id={service_id}"
            )
        if wait_ha_ready:
            NfsHaIngressHelpers.wait_after_specs_apply(
                ceph_client,
                specs,
                service_id=service_id,
                ingress_mode=ingress_mode,
                timeout=timeout,
            )

    @staticmethod
    def apply_specs_capture(
        cephadm_node,
        specs,
        *,
        ceph_client,
        service_id=None,
        ingress_mode=None,
        wait_ha_ready=True,
        timeout=180,
    ):
        """Apply specs without requiring success; wait for daemons when apply succeeds."""
        result = NfsMultiActiveIngressNegative.apply_specs(cephadm_node, specs)
        if wait_ha_ready and result.exit_code == 0:
            NfsHaIngressHelpers.wait_after_specs_apply(
                ceph_client,
                specs,
                service_id=service_id,
                ingress_mode=ingress_mode,
                timeout=timeout,
            )
        return result

    @staticmethod
    def build_nfs_spec(
        nfs_name,
        hosts,
        port=2049,
        count=1,
        virtual_ip=None,
        enable_haproxy_protocol=None,
        monitoring_port=None,
    ):
        placement = {"hosts": list(hosts), "count": count}
        spec = {"port": int(port)}
        if virtual_ip is not None:
            spec["virtual_ip"] = virtual_ip
        if enable_haproxy_protocol is not None:
            spec["enable_haproxy_protocol"] = bool(enable_haproxy_protocol)
        if monitoring_port is not None:
            spec["monitoring_port"] = int(monitoring_port)
        return {
            "service_type": "nfs",
            "service_id": nfs_name,
            "placement": placement,
            "spec": spec,
        }

    @staticmethod
    def build_ingress_spec(
        nfs_name,
        vip,
        hosts,
        frontend_port=2049,
        monitor_port=9049,
        count=None,
        enable_haproxy_protocol=None,
    ):
        placement = {"hosts": list(hosts)}
        if count is not None:
            placement["count"] = int(count)
        spec = {
            "backend_service": f"nfs.{nfs_name}",
            "frontend_port": int(frontend_port),
            "monitor_port": int(monitor_port),
            "virtual_ip": vip,
        }
        if enable_haproxy_protocol is not None:
            spec["enable_haproxy_protocol"] = bool(enable_haproxy_protocol)
        return {
            "service_type": "ingress",
            "service_id": f"nfs.{nfs_name}",
            "placement": placement,
            "spec": spec,
        }

    @staticmethod
    def create_ha_cluster(
        client,
        nfs_name,
        hosts,
        vip,
        ingress_mode=None,
        port=None,
        active_standby=True,
        check_ec=True,
        deploy_timeout=180,
        wait_ready=True,
    ):
        """Create NFS HA cluster via ``ceph nfs cluster create`` (on *client*)."""
        NfsHaIngressHelpers.enable_nfs_module(client)
        result = Ceph(client).nfs.cluster.create(
            name=nfs_name,
            nfs_server=hosts,
            ha=True,
            vip=vip,
            active_standby=active_standby,
            ingress_mode=ingress_mode,
            port=port,
            check_ec=check_ec,
        )
        if wait_ready:
            sleep(10)
            NfsHaIngressHelpers.wait_ha_cluster_ready(
                client,
                nfs_name,
                ingress_mode=ingress_mode,
                with_ingress=True,
                timeout=deploy_timeout,
            )
        return result

    @staticmethod
    def backend_port_to_cli_port(ingress_mode, backend_port):
        """Map orch NFS backend port back to ``ceph nfs cluster create --port``."""
        mode = (ingress_mode or "haproxy-standard").replace("_", "-")
        backend = int(backend_port)
        if mode == "haproxy-standard":
            return backend - 10000
        return backend

    @staticmethod
    def _ingress_port_maps_for_cli(ingress_mode, cli_port):
        """Port layout matching mgr ``nfs/cluster.py`` ``_call_orch_apply_nfs``."""
        mode = (ingress_mode or "haproxy-standard").replace("_", "-")
        port = int(cli_port)
        enable_haproxy_protocol = mode == "haproxy-protocol"
        if mode == "keepalive-only":
            return {
                "ganesha_port": port,
                "frontend_port": 2049,
                "monitor_port": 7000 + port,
                "enable_haproxy_protocol": False,
                "nfs_virtual_ip": True,
            }
        ganesha_port = 10000 + port
        return {
            "ganesha_port": ganesha_port,
            "frontend_port": port,
            "monitor_port": 7000 + port,
            "enable_haproxy_protocol": enable_haproxy_protocol,
            "nfs_virtual_ip": mode != "haproxy-standard",
        }

    @staticmethod
    def update_ha_cluster_port_via_cli(
        client,
        cephadm_node,
        nfs_name,
        hosts,
        vip,
        ingress_mode,
        cli_port,
        nfs_nodes=None,
        timeout=180,
    ):
        """Change NFS HA port via ``ceph nfs cluster create --ingress`` (IBMCEPH-21908).

        The bug under test is triggered by nfs-only ``ceph orch apply`` that skips
        the ingress-aware mgr path. This helper uses the CLI first; if the cluster
        already exists (upstream ceph), it reapplies matching nfs + ingress specs.
        """
        mode = (ingress_mode or "haproxy-standard").replace("_", "-")
        placement = f"1 {' '.join(hosts)}"
        cmd = (
            f"ceph nfs cluster create {nfs_name} '{placement}' "
            f"--ingress --virtual-ip {vip} --ingress_mode {mode} "
            f"--port {int(cli_port)}"
        )
        log.info("Re-applying NFS HA port through CLI: %s", cmd)
        result = client.exec_command(sudo=True, cmd=cmd, check_ec=False, verbose=True)
        stdout, stderr, rc = NfsHaIngressHelpers._parse_exec(result)
        combined = f"{stdout or ''}\n{stderr or ''}"
        if rc == 0 and "already exists" not in combined.lower():
            sleep(10)
            NfsHaIngressHelpers.wait_ha_cluster_ready(
                client,
                nfs_name,
                ingress_mode=mode,
                with_ingress=True,
                timeout=timeout,
            )
            return

        maps = NfsHaIngressHelpers._ingress_port_maps_for_cli(mode, cli_port)
        nfs_spec = NfsHaIngressHelpers.build_nfs_spec(
            nfs_name,
            hosts,
            port=maps["ganesha_port"],
            count=1,
            enable_haproxy_protocol=(maps["enable_haproxy_protocol"] or None),
        )
        if maps.get("nfs_virtual_ip"):
            nfs_spec["spec"]["virtual_ip"] = NfsHaIngressHelpers.strip_vip(vip)
        ing_spec = NfsHaIngressHelpers.build_ingress_spec(
            nfs_name,
            vip,
            hosts,
            frontend_port=maps["frontend_port"],
            monitor_port=maps["monitor_port"],
            count=1,
            enable_haproxy_protocol=(maps["enable_haproxy_protocol"] or None),
        )
        log.info(
            "CLI port change rc=%s (%s); applying nfs+ingress specs (mgr-equivalent)",
            rc,
            combined.strip()[:240],
        )
        NfsHaIngressHelpers.apply_specs(
            cephadm_node,
            [nfs_spec, ing_spec],
            timeout=timeout,
            service_id=nfs_name,
            nfs_nodes=nfs_nodes,
            ingress_mode=mode,
            ceph_client=client,
        )

    @staticmethod
    def resolve_export_client_addr(client, config=None):
        """IP for ``ceph nfs export create --client-addr`` (required for some HA PROXY flows)."""
        if config and config.get("client_addr"):
            return str(config["client_addr"])
        ip = getattr(client, "ip_address", None)
        if not ip:
            for candidate in get_ip_from_node(client):
                if not str(candidate).startswith("127."):
                    ip = candidate
                    break
        if not ip:
            raise ConfigError(
                f"Cannot resolve --client-addr for NFS export on {client.hostname}"
            )
        return ip

    @staticmethod
    def create_export(
        client, nfs_name, export="/export_0", fs="cephfs", client_addr=None
    ):
        Ceph(client).nfs.export.create(
            fs_name=fs,
            nfs_name=nfs_name,
            nfs_export=export,
            fs=fs,
            client_addr=client_addr,
        )

    @staticmethod
    def _cleanup_export_base_for_main(owned_exports):
        """If pseudo paths match ``cleanup_cluster``'s ``{nfs_export}_{i}`` rule."""
        if len(owned_exports) != 1:
            return None
        path = owned_exports[0]
        if not path.endswith("_0") or len(path) <= 2:
            return None
        base = path[:-2]
        return base if f"{base}_0" == path else None

    @staticmethod
    def _teardown_nfs_cluster_ha(client, nfs_name, nfs_mount, owned_exports, nfs_nodes):
        """Same steps as main ``cleanup_cluster``, with explicit export paths."""
        if nfs_ops.ceph_cluster_obj:
            nodes = nfs_ops.ceph_cluster_obj.get_nodes("nfs")
            coredump_path = "/var/lib/systemd/coredump"
            for nfs_node in nodes:
                from cli.utilities.utils import check_coredump_generated

                if check_coredump_generated(
                    nfs_node, coredump_path, nfs_ops.setup_start_time
                ):
                    from cli.exceptions import NfsCleanupFailed

                    raise NfsCleanupFailed(
                        "Coredump generated post execution of the current test case"
                    )
        nfs_log_parser(client=client, nfs_node=nfs_nodes, nfs_name=nfs_name)

        if nfs_mount:
            if not mount_cleanup_retry(client, nfs_mount):
                from cli.exceptions import NfsCleanupFailed

                raise NfsCleanupFailed(
                    "Failed to cleanup nfs mount dir even after multiple iterations. "
                    "Timed out!"
                )
            log.info("Unmounting nfs-ganesha mount on client:")
            sleep(3)
            if Unmount(client).unmount(nfs_mount):
                raise OperationFailedError(
                    f"Failed to unmount nfs on {client.hostname}"
                )
            log.info("Removing nfs-ganesha mount dir on client:")
            client.exec_command(sudo=True, cmd=f"rm -rf  {nfs_mount}")
            sleep(3)

        for export_name in owned_exports:
            Ceph(client).nfs.export.delete(nfs_name, export_name)
        Ceph(client).nfs.cluster.delete(nfs_name)
        sleep(30)
        check_nfs_daemons_removed(client, nfs_name)
        nfs_ops._remove_owned_ganesha_subvolumes(client, owned_exports)
        nfs_ops._maybe_remove_ganeshagroup(client)

    @staticmethod
    def safe_cleanup(
        ctx,
        nfs_name,
        mount=None,
        export=None,
        exports=None,
        holder=None,
    ):
        """Best-effort NFS teardown for HA ingress regressions.

        Calls main :func:`tests.nfs.nfs_operations.cleanup_cluster` when mount and
        export paths match its ``{nfs_export}_{i}`` convention; otherwise runs the
        same steps with explicit export pseudo paths.
        """
        client = ctx["client"]
        nfs_nodes = ctx.get("nfs_nodes")

        if exports is not None:
            owned_exports = (
                list(exports) if isinstance(exports, (list, tuple)) else [exports]
            )
        elif export is not None:
            owned_exports = [export]
        else:
            owned_exports = []

        log.info(
            "Teardown NFS cluster %s (mount=%s, exports=%s)",
            nfs_name,
            mount,
            owned_exports,
        )
        try:
            if holder is not None:
                NfsHaIngressHelpers.ensure_powered_on(holder)
            export_base = NfsHaIngressHelpers._cleanup_export_base_for_main(
                owned_exports
            )
            if mount and export_base is not None:
                cleanup_cluster(
                    [client],
                    mount,
                    nfs_name,
                    export_base,
                    nfs_nodes=nfs_nodes,
                )
            else:
                NfsHaIngressHelpers._teardown_nfs_cluster_ha(
                    client, nfs_name, mount, owned_exports, nfs_nodes
                )
        except Exception as exc:
            log.warning("[%s] cleanup: %s", nfs_name, exc)

    @staticmethod
    def register_teardown(ctx, nfs_name, *, holder_from_ctx=False, **kwargs):
        """Queue cluster teardown; executed in :meth:`run_registered_teardowns`."""
        ctx.setdefault("_teardown_jobs", []).append(
            (nfs_name, dict(kwargs), holder_from_ctx)
        )

    @staticmethod
    def run_registered_teardowns(ctx):
        jobs = ctx.get("_teardown_jobs") or []
        if not jobs:
            return
        log.info("Running %s registered NFS teardown job(s)", len(jobs))
        for nfs_name, kwargs, holder_from_ctx in reversed(jobs):
            kw = dict(kwargs)
            if holder_from_ctx:
                kw["holder"] = ctx.get("teardown_holder")
            try:
                NfsHaIngressHelpers.safe_cleanup(ctx, nfs_name, **kw)
            except Exception as exc:
                log.warning("Teardown for %s failed: %s", nfs_name, exc)
        ctx["_teardown_jobs"] = []

    @staticmethod
    def teardown_workflow(ctx, nfs_name, mount=None, exports=None, holder=None):
        """Alias for :meth:`safe_cleanup` (HA ingress suites)."""
        export = None
        if exports is not None and not isinstance(exports, (list, tuple)):
            export = exports
            exports = None
        NfsHaIngressHelpers.safe_cleanup(
            ctx,
            nfs_name,
            mount=mount,
            export=export,
            exports=exports,
            holder=holder,
        )

    @staticmethod
    def delete_cluster(client, nfs_name, installer=None, exports=None):
        """Backward-compatible cluster-only cleanup wrapper."""
        ctx = {"client": client, "installer": installer}
        export = None
        export_list = exports
        if export_list is not None and not isinstance(export_list, (list, tuple)):
            export = export_list
            export_list = None
        NfsHaIngressHelpers.safe_cleanup(
            ctx,
            nfs_name,
            mount=None,
            export=export,
            exports=export_list,
        )

    @staticmethod
    def cluster_info(client, nfs_name):
        raw = Ceph(client).nfs.cluster.info(nfs_name)
        if isinstance(raw, str):
            try:
                return json.loads(raw)
            except json.JSONDecodeError:
                return raw
        return raw

    @staticmethod
    def orch_ps(installer, service_name=None, daemon_type=None, last_stdout=None):
        cmd = "ceph orch ps --format json"
        if service_name:
            cmd = f"ceph orch ps --service_name {service_name} --format json"
        out, _ = installer.exec_command(sudo=True, cmd=cmd, check_ec=False)
        if last_stdout is not None:
            last_stdout.clear()
            last_stdout.append((out or "").strip())
        try:
            data = json.loads((out or "[]").strip() or "[]")
        except json.JSONDecodeError:
            data = []
        if daemon_type:
            data = [d for d in data if d.get("daemon_type") == daemon_type]
        return data

    @staticmethod
    def wait_daemon_running(
        installer,
        service_name,
        timeout=180,
        min_running=1,
        *,
        hostname=None,
        ingress_component=None,
    ):
        """Wait for RUNNING orch daemons on *service_name*.

        Optional *hostname* / *ingress_component* (keepalived, haproxy, …) narrow
        the match — used by :meth:`wait_ingress_component_on_host` and failover
        validation in this suite.
        """
        last = []
        last_ps_stdout = []
        for _ in WaitUntil(timeout=timeout, interval=10):
            last = NfsHaIngressHelpers.orch_ps(
                installer,
                service_name=service_name,
                last_stdout=last_ps_stdout,
            )
            running = [
                d
                for d in last
                if str(d.get("status_desc", "")).lower() == "running"
                or d.get("status") == 1
            ]
            if hostname:
                running = [d for d in running if d.get("hostname") == hostname]
            if ingress_component:
                running = [
                    d
                    for d in running
                    if NfsMultiActiveValidation.daemon_component(d) == ingress_component
                ]
            if len(running) >= min_running:
                log.info("%s has %s running daemon(s)", service_name, len(running))
                return running
        ps_output = last_ps_stdout[0] if last_ps_stdout else "(empty)"
        summaries = []
        for d in last:
            summaries.append(
                "{hostname}: status_desc={status_desc!r} status={status} "
                "last_refresh={refresh} daemon={name}".format(
                    hostname=d.get("hostname", "?"),
                    status_desc=d.get("status_desc"),
                    status=d.get("status"),
                    refresh=d.get("last_refresh"),
                    name=d.get("daemon_name", d.get("daemon_id", "?")),
                )
            )
        msg = (
            f"Timed out after {timeout}s waiting for {min_running} running "
            f"daemon(s) on {service_name}"
        )
        if ingress_component and hostname:
            msg += f" ({ingress_component} on {hostname})"
        elif hostname:
            msg += f" (on {hostname})"
        elif ingress_component:
            msg += f" (component {ingress_component})"
        if summaries:
            msg += ";\n  daemon summary: " + "; ".join(summaries)
        msg += f";\n  last `ceph orch ps` output: {ps_output}"
        health = NfsHaIngressHelpers.health_detail(installer)
        orch = NfsHaIngressHelpers.orch_ls(installer, service_name)
        if not last:
            msg += (
                "\norch ps returned no daemons for this service — see "
                "ceph health detail and orch ls below for deploy errors "
                "(e.g. CEPHADM_DAEMON_PLACE_FAIL, invalid virtual_ip / host bits)."
            )
        else:
            msg += (
                "\ndaemon(s) present but not RUNNING (status_desc != running, "
                "status != 1) — check ceph health, mgr/cephadm logs, and "
                "`podman logs` on the NFS host."
            )
        msg += (
            f"\nceph health detail:\n{health}\nceph orch ls ({service_name}):\n{orch}"
        )
        log.error(msg)
        log.error(
            "Last orch ps snapshot:\n%s",
            json.dumps(
                NfsMultiActiveFailover._format_daemon_wait_snapshot(last),
                indent=2,
            ),
        )
        raise OperationFailedError(msg)

    @staticmethod
    def _normalize_ingress_mode(ingress_mode):
        if not ingress_mode:
            return "haproxy-standard"
        return str(ingress_mode).replace("_", "-")

    @staticmethod
    def ingress_expects_haproxy(ingress_mode):
        mode = NfsHaIngressHelpers._normalize_ingress_mode(ingress_mode)
        return mode in ("haproxy-standard", "haproxy-protocol", "default")

    @staticmethod
    def wait_ha_ingress_daemons(
        installer,
        nfs_name,
        ingress_mode=None,
        min_count=1,
        timeout=180,
    ):
        """Wait for keepalived (and haproxy when required) on ``ingress.nfs.<name>``."""
        mode = NfsHaIngressHelpers._normalize_ingress_mode(ingress_mode)
        expect_haproxy = NfsHaIngressHelpers.ingress_expects_haproxy(mode)
        if ingress_mode is None:
            expect_haproxy = NfsHaIngressHelpers.service_expects_haproxy(
                installer, nfs_name
            )
        last = {}
        for _ in WaitUntil(timeout=timeout, interval=10):
            grouped = NfsHaIngressHelpers._running_ingress_by_component(
                installer, nfs_name
            )
            last = grouped
            keepalived_ok = len(grouped["keepalived"]) >= min_count
            haproxy_ok = (
                len(grouped["haproxy"]) >= min_count if expect_haproxy else True
            )
            if keepalived_ok and haproxy_ok:
                log.info(
                    "Ingress daemons ready for %s (mode=%s): "
                    "keepalived=%s haproxy=%s",
                    nfs_name,
                    mode,
                    [d.get("hostname") for d in grouped["keepalived"]],
                    [d.get("hostname") for d in grouped["haproxy"]],
                )
                return grouped
        ingress_service = f"ingress.nfs.{nfs_name}"
        ps_stdout = []
        NfsHaIngressHelpers.orch_ps(
            installer,
            service_name=ingress_service,
            last_stdout=ps_stdout,
        )
        ps_output = ps_stdout[0] if ps_stdout else "(empty)"
        msg = (
            f"Timed out after {timeout}s waiting for ingress on nfs.{nfs_name} "
            f"(mode={mode}, expect_haproxy={expect_haproxy}); "
            f"running_daemons={last}; last `ceph orch ps` output: {ps_output}"
        )
        if not last.get("keepalived") and not last.get("haproxy"):
            health = NfsHaIngressHelpers.health_detail(installer)
            orch = NfsHaIngressHelpers.orch_ls(installer, ingress_service)
            msg += (
                "\nno running ingress daemons — check health and ingress service "
                "row (e.g. 0/2 RUNNING, Failed to place daemon).\n"
                f"ceph health detail:\n{health}\n"
                f"ceph orch ls --service_name {ingress_service}:\n{orch}"
            )
        try:
            snap_daemons = json.loads(ps_output) if ps_output.startswith("[") else []
        except json.JSONDecodeError:
            snap_daemons = []
        log.error(msg)
        log.error(
            "Last orch ps snapshot:\n%s",
            json.dumps(
                NfsMultiActiveFailover._format_daemon_wait_snapshot(snap_daemons),
                indent=2,
            ),
        )
        raise OperationFailedError(msg)

    @staticmethod
    def wait_ha_cluster_ready(
        installer,
        nfs_name,
        ingress_mode=None,
        with_ingress=True,
        min_nfs=1,
        timeout=180,
    ):
        """Wait for NFS Ganesha and ingress stack (keepalived/haproxy) after deploy."""
        NfsHaIngressHelpers.wait_daemon_running(
            installer,
            f"nfs.{nfs_name}",
            timeout=timeout,
            min_running=min_nfs,
        )
        if with_ingress:
            NfsHaIngressHelpers.wait_ha_ingress_daemons(
                installer,
                nfs_name,
                ingress_mode=ingress_mode,
                min_count=1,
                timeout=timeout,
            )

    @staticmethod
    def find_vip_holder(nodes, vip, skip_hostnames=None):
        vip_ip = NfsHaIngressHelpers.strip_vip(vip)
        skip = {h for h in (skip_hostnames or []) if h}
        for node in nodes:
            if node.hostname in skip:
                continue
            try:
                ips = get_ip_from_node(node)
            except Exception as exc:
                log.debug("get_ip_from_node(%s): %s", node.hostname, exc)
                continue
            if vip_ip in ips:
                return node
        return None

    @staticmethod
    def wait_vip_on_other_host(nodes, vip, exclude_host, timeout=180):
        vip_ip = NfsHaIngressHelpers.strip_vip(vip)
        last = None
        for _ in WaitUntil(timeout=timeout, interval=5):
            for node in nodes:
                if node.hostname == exclude_host:
                    continue
                ips = get_ip_from_node(node)
                last = (node.hostname, ips)
                if vip_ip in ips:
                    log.info("VIP %s now on %s", vip_ip, node.hostname)
                    return node
        raise OperationFailedError(
            f"VIP {vip_ip} did not move off {exclude_host} within {timeout}s "
            f"(last={last})"
        )

    @staticmethod
    def _parse_exec(result):
        if isinstance(result, tuple) and len(result) >= 3:
            return result[0], result[1], result[2]
        if isinstance(result, tuple) and len(result) == 2:
            return result[0], result[1], 0
        return result, "", 0

    @staticmethod
    def mount_nfs(client, server, export, mount, version="4.2", port=2049, timeout=60):
        client.exec_command(sudo=True, cmd=f"mkdir -p {mount}", check_ec=False)
        client.exec_command(sudo=True, cmd=f"umount -l {mount}", check_ec=False)
        cmd = (
            f"timeout {timeout} mount -t nfs -o vers={version},port={port} "
            f"{server}:{export} {mount}"
        )
        return NfsHaIngressHelpers._parse_exec(
            client.exec_command(sudo=True, cmd=cmd, check_ec=False, verbose=True)
        )

    @staticmethod
    def mount_nfs_checked(client, server, export, mount, version="4.2", port=2049):
        stdout, stderr, exit_code = NfsHaIngressHelpers.mount_nfs(
            client, server, export, mount, version=version, port=port
        )
        if exit_code != 0:
            raise OperationFailedError(
                f"Mount failed rc={exit_code} stdout={stdout} stderr={stderr}"
            )
        return stdout

    @staticmethod
    def unmount(client, mount):
        client.exec_command(sudo=True, cmd=f"umount -l {mount}", check_ec=False)

    @staticmethod
    def write_smoke(client, mount, tag="ha_smoke"):
        path = f"{mount}/{tag}_{uuid.uuid4().hex[:8]}.bin"
        client.exec_command(
            sudo=True,
            cmd=f"dd if=/dev/zero of={path} bs=1M count=8 conv=fdatasync",
        )
        return path

    @staticmethod
    def mount_is_active(client, mount):
        """Return True if *mount* is currently a mount point."""
        out, _, rc = NfsHaIngressHelpers._parse_exec(
            client.exec_command(
                sudo=True,
                cmd=f"mountpoint -q {mount}",
                check_ec=False,
            )
        )
        if rc == 0:
            return True
        log.debug("mountpoint -q %s failed rc=%s (%s)", mount, rc, out)
        return False

    @staticmethod
    def write_smoke_on_existing_mount(
        client, mount, tag="ha_smoke", timeout=120, interval=5
    ):
        """Exercise IO through an existing client mount (no remount)."""
        if not NfsHaIngressHelpers.mount_is_active(client, mount):
            raise OperationFailedError(
                f"Expected active mount at {mount} before IO validation"
            )
        path = f"{mount}/{tag}_{uuid.uuid4().hex[:8]}.bin"
        cmd = f"dd if=/dev/zero of={path} bs=1M count=8 conv=fdatasync"
        last = None
        for _ in WaitUntil(timeout=timeout, interval=interval):
            _, stderr, rc = NfsHaIngressHelpers._parse_exec(
                client.exec_command(sudo=True, cmd=cmd, check_ec=False)
            )
            if rc == 0:
                log.info("IO succeeded on existing mount %s: %s", mount, path)
                return path
            last = (rc, stderr)
            log.info("IO not ready on existing mount %s (rc=%s); retrying", mount, rc)
        raise OperationFailedError(
            f"IO did not resume on existing mount {mount} within {timeout}s; "
            f"last={last}"
        )

    @staticmethod
    def _running_ingress_by_component(installer, nfs_name):
        ingress_service = f"ingress.nfs.{nfs_name}"
        daemons = NfsHaIngressHelpers.orch_ps(installer, service_name=ingress_service)
        running = NfsMultiActiveValidation.running_daemons(daemons)
        grouped = {"haproxy": [], "keepalived": []}
        for daemon in running:
            component = NfsMultiActiveValidation.daemon_component(daemon)
            if component in grouped:
                grouped[component].append(daemon)
        return grouped

    @staticmethod
    def service_expects_haproxy(installer, nfs_name):
        """True when this ingress service deploys haproxy daemons."""
        daemons = NfsHaIngressHelpers.orch_ps(
            installer, service_name=f"ingress.nfs.{nfs_name}"
        )
        for daemon in daemons:
            if NfsMultiActiveValidation.daemon_component(daemon) == "haproxy":
                return True
        return False

    @staticmethod
    def wait_ingress_component_on_host(
        installer, nfs_name, hostname, component, timeout=180
    ):
        ingress_service = f"ingress.nfs.{nfs_name}"
        running = NfsHaIngressHelpers.wait_daemon_running(
            installer,
            ingress_service,
            timeout=timeout,
            min_running=1,
            hostname=hostname,
            ingress_component=component,
        )
        log.info(
            "%s running on %s for %s",
            component,
            hostname,
            ingress_service,
        )
        return running[0]

    @staticmethod
    def wait_vip_holder(nfs_nodes, vip, timeout=180, skip_hostnames=None):
        for _ in WaitUntil(timeout=timeout, interval=5):
            holder = NfsHaIngressHelpers.find_vip_holder(
                nfs_nodes, vip, skip_hostnames=skip_hostnames
            )
            if holder:
                return holder
        vip_ip = NfsHaIngressHelpers.strip_vip(vip)
        raise OperationFailedError(
            f"VIP {vip_ip} not assigned to any NFS node within {timeout}s"
        )

    @staticmethod
    def validate_ha_services_after_disruption(
        orch_node,
        client,
        nfs_nodes,
        nfs_name,
        vip,
        *,
        exclude_hostname=None,
        phase="post_failover",
        expect_haproxy=None,
        timeout=240,
        wait_cluster_backend_info=True,
    ):
        """Assert VIP, ingress (keepalived/haproxy), and NFS are healthy on the survivor.

        When *exclude_hostname* is set (typically right after power-off), the VIP
        must move to a different host. After power-on / failback, pass
        ``exclude_hostname=None`` and only assert that the current VIP holder runs
        the expected daemons.

        *orch_node* must be SSH-reachable (not the powered-off host). Use
        :meth:`resolve_orch_node` when the installer was failovered away.
        """
        log.info(
            "Validating HA services (%s) for %s; exclude_host=%s; orch_node=%s",
            phase,
            nfs_name,
            exclude_hostname,
            orch_node.hostname,
        )
        if exclude_hostname:
            vip_holder = NfsHaIngressHelpers.wait_vip_on_other_host(
                nfs_nodes, vip, exclude_hostname, timeout=timeout
            )
        else:
            vip_holder = NfsHaIngressHelpers.wait_vip_holder(
                nfs_nodes, vip, timeout=timeout
            )

        hostname = vip_holder.hostname
        NfsHaIngressHelpers.wait_ingress_component_on_host(
            orch_node, nfs_name, hostname, "keepalived", timeout=timeout
        )
        if expect_haproxy is None:
            expect_haproxy = NfsHaIngressHelpers.service_expects_haproxy(
                orch_node, nfs_name
            )
        if expect_haproxy:
            NfsHaIngressHelpers.wait_ingress_component_on_host(
                orch_node, nfs_name, hostname, "haproxy", timeout=timeout
            )

        NfsHaIngressHelpers.wait_nfs_on_host(
            orch_node, nfs_name, hostname, timeout=timeout
        )
        if wait_cluster_backend_info:
            NfsHaIngressHelpers.wait_cluster_backend(client, nfs_name, timeout=timeout)
        components = NfsHaIngressHelpers._running_ingress_by_component(
            orch_node, nfs_name
        )
        log.info(
            "HA validation (%s) OK: VIP on %s; ingress=%s; nfs on %s",
            phase,
            hostname,
            {k: [d.get("hostname") for d in v] for k, v in components.items()},
            hostname,
        )
        return vip_holder

    @staticmethod
    def cluster_backend_entries(client, nfs_name):
        info = NfsHaIngressHelpers.cluster_info(client, nfs_name)
        entry = info.get(nfs_name, info) if isinstance(info, dict) else {}
        return (entry or {}).get("backend") or []

    @staticmethod
    def cluster_monitoring_ports(client, nfs_name):
        """Monitoring ports reported for *nfs_name* in ``ceph nfs cluster info``."""
        ports = set()
        for backend in NfsHaIngressHelpers.cluster_backend_entries(client, nfs_name):
            mon = backend.get("monitoring_port")
            if mon is not None:
                ports.add(int(mon))
        return ports

    @staticmethod
    def assert_clusters_distinct_monitoring_ports(
        client, nfs_name_a, nfs_name_b, *, timeout=180
    ):
        """Fail when two co-located NFS clusters share a monitoring port."""
        for _ in WaitUntil(timeout=timeout, interval=5):
            ports_a = NfsHaIngressHelpers.cluster_monitoring_ports(client, nfs_name_a)
            ports_b = NfsHaIngressHelpers.cluster_monitoring_ports(client, nfs_name_b)
            if not ports_a or not ports_b:
                log.info(
                    "21902 monitoring-port check: waiting for ports "
                    "(a=%s ports=%s, b=%s ports=%s)",
                    nfs_name_a,
                    sorted(ports_a),
                    nfs_name_b,
                    sorted(ports_b),
                )
                continue
            overlap = ports_a & ports_b
            if overlap:
                raise OperationFailedError(
                    f"NFS clusters {nfs_name_a} and {nfs_name_b} share monitoring "
                    f"port(s) {sorted(overlap)} on the same hosts; expected distinct "
                    f"monitoring_port values "
                    f"({nfs_name_a}={sorted(ports_a)}, {nfs_name_b}={sorted(ports_b)})"
                )
            log.info(
                "NFS clusters have distinct monitoring ports: " "%s=%s %s=%s",
                nfs_name_a,
                sorted(ports_a),
                nfs_name_b,
                sorted(ports_b),
            )
            return sorted(ports_a | ports_b)
        raise OperationFailedError(
            f"Timed out after {timeout}s waiting to compare monitoring_port for "
            f"{nfs_name_a} and {nfs_name_b}"
        )

    @staticmethod
    def backends_not_running(backends):
        return [
            b for b in backends or [] if str(b.get("status", "")).lower() != "running"
        ]

    @staticmethod
    def wait_cluster_backend(client, nfs_name, timeout=120):
        """Wait until ``ceph nfs cluster info`` reports at least one backend.

        Returns the cluster info entry dict (``port``, ``backend``, etc.).
        """
        last = None
        for _ in WaitUntil(timeout=timeout, interval=5):
            info = NfsHaIngressHelpers.cluster_info(client, nfs_name)
            last = info
            entry = info.get(nfs_name, info) if isinstance(info, dict) else {}
            backends = (entry or {}).get("backend") or []
            if backends:
                log.info("NFS cluster %s backends: %s", nfs_name, backends)
                return entry
        raise OperationFailedError(
            f"No backend in nfs cluster info for {nfs_name}; last={last}"
        )

    @staticmethod
    def wait_all_cluster_backends_running(client, nfs_name, timeout=600, interval=10):
        """Wait until every backend in ``ceph nfs cluster info`` has status running."""
        last_backends = []
        for _ in WaitUntil(timeout=timeout, interval=interval):
            last_backends = NfsHaIngressHelpers.cluster_backend_entries(
                client, nfs_name
            )
            if not last_backends:
                log.info("NFS cluster %s: no backends in cluster info yet", nfs_name)
                continue
            not_running = NfsHaIngressHelpers.backends_not_running(last_backends)
            if not not_running:
                log.info(
                    "NFS cluster %s: all backends running: %s",
                    nfs_name,
                    last_backends,
                )
                return last_backends
            log.info(
                "NFS cluster %s backends not all running yet: %s",
                nfs_name,
                last_backends,
            )
        raise OperationFailedError(
            f"Timed out after {timeout}s waiting for all NFS backends running on "
            f"{nfs_name}; last={last_backends}"
        )

    @staticmethod
    def daemon_reported_running(daemon):
        return (
            str(daemon.get("status_desc", "")).lower() == "running"
            or daemon.get("status") == 1
        )

    @staticmethod
    def orch_ps_daemons_for_nfs_id(client, nfs_name):
        """Daemons on ``nfs.<id>`` and ``ingress.nfs.<id>`` (same filter as grep)."""
        services = (f"nfs.{nfs_name}", f"ingress.nfs.{nfs_name}")
        daemons = []
        for service_name in services:
            daemons.extend(
                NfsHaIngressHelpers.orch_ps(client, service_name=service_name)
            )
        return daemons

    @staticmethod
    def wait_all_nfs_orch_daemons_running(client, nfs_name, timeout=300, interval=10):
        """Wait until every ``ceph orch ps | grep <nfs_name>`` daemon is RUNNING."""
        last_daemons = []
        last_grep = ""
        for _ in WaitUntil(timeout=timeout, interval=interval):
            last_daemons = NfsHaIngressHelpers.orch_ps_daemons_for_nfs_id(
                client, nfs_name
            )
            if not last_daemons:
                log.info(
                    "No orch ps daemons for nfs id %s yet (nfs.* / ingress.nfs.*)",
                    nfs_name,
                )
                continue
            not_running = [
                d
                for d in last_daemons
                if not NfsHaIngressHelpers.daemon_reported_running(d)
            ]
            if not not_running:
                out, _ = client.exec_command(
                    sudo=True,
                    cmd=f"ceph orch ps | grep {nfs_name}",
                    check_ec=False,
                )
                last_grep = (out or "").strip()
                log.info(
                    "All NFS orch daemons running for %s (%s); "
                    "ceph orch ps | grep %s:\n%s",
                    nfs_name,
                    len(last_daemons),
                    nfs_name,
                    last_grep,
                )
                return last_daemons
            log.info(
                "NFS orch daemons not all running for %s: %s",
                nfs_name,
                [
                    {
                        "name": d.get("daemon_name"),
                        "host": d.get("hostname"),
                        "status_desc": d.get("status_desc"),
                    }
                    for d in not_running
                ],
            )
        out, _ = client.exec_command(
            sudo=True,
            cmd=f"ceph orch ps | grep {nfs_name}",
            check_ec=False,
        )
        last_grep = (out or "").strip()
        raise OperationFailedError(
            f"Timed out after {timeout}s waiting for all NFS orch daemons "
            f"RUNNING (ceph orch ps | grep {nfs_name}); "
            f"last_daemons={last_daemons}; grep output:\n{last_grep}"
        )

    @staticmethod
    def wait_nfs_on_host(installer, nfs_name, hostname, timeout=180):
        running = NfsHaIngressHelpers.wait_daemon_running(
            installer,
            f"nfs.{nfs_name}",
            timeout=timeout,
            min_running=1,
            hostname=hostname,
        )
        return running[0]

    @staticmethod
    def daemons_colocated(installer, nfs_name):
        """Return True if keepalived and nfs daemons share one hostname."""
        nfs_d = NfsHaIngressHelpers.orch_ps(
            installer, service_name=f"nfs.{nfs_name}", daemon_type="nfs"
        )
        ka_d = NfsHaIngressHelpers.orch_ps(
            installer,
            service_name=f"ingress.nfs.{nfs_name}",
            daemon_type="keepalived",
        )
        nfs_hosts = {
            d.get("hostname")
            for d in nfs_d
            if str(d.get("status_desc", "")).lower() == "running"
            or d.get("status") == 1
        }
        ka_hosts = {
            d.get("hostname")
            for d in ka_d
            if str(d.get("status_desc", "")).lower() == "running"
            or d.get("status") == 1
        }
        log.info("nfs hosts=%s keepalived hosts=%s", nfs_hosts, ka_hosts)
        return bool(nfs_hosts & ka_hosts) and len(nfs_hosts) == 1 and len(ka_hosts) == 1

    @staticmethod
    def ganesha_conf_snippet(
        ceph_client, cephadm_node, nfs_name, grep_expr="Minor_Versions"
    ):
        """Return ganesha.conf snippet; ``ceph orch ps`` on client, ``cephadm enter`` on server."""
        daemons = NfsHaIngressHelpers.orch_ps(
            ceph_client, service_name=f"nfs.{nfs_name}", daemon_type="nfs"
        )
        if not daemons:
            raise OperationFailedError(f"No nfs daemon for {nfs_name}")
        d = daemons[0]
        daemon_name = d.get("daemon_name") or d.get("name")
        cmd = (
            "cephadm ls --no-detail 2>/dev/null | true; "
            "podman ps --format '{{.ID}} {{.Names}}' | grep -i nfs | head -1"
        )
        out, _ = cephadm_node.exec_command(sudo=True, cmd=cmd, check_ec=False)
        log.info("ganesha discovery: %s", out)
        if daemon_name:
            out, _ = cephadm_node.exec_command(
                sudo=True,
                cmd=(
                    f"cephadm enter --name {daemon_name} -- "
                    f"grep -n '{grep_expr}' /etc/ganesha/ganesha.conf || true"
                ),
                check_ec=False,
            )
            return (out or "").strip()
        return ""

    @staticmethod
    def orch_host_ls_json(ceph_client):
        out, _ = ceph_client.exec_command(
            sudo=True, cmd="ceph orch host ls -f json", check_ec=False
        )
        try:
            return json.loads((out or "[]").strip() or "[]")
        except json.JSONDecodeError:
            return []

    @staticmethod
    def offline_orch_hostnames(ceph_client):
        """Hostnames with ``status`` Offline in ``ceph orch host ls``."""
        offline = []
        for host in NfsHaIngressHelpers.orch_host_ls_json(ceph_client):
            status = str(host.get("status") or "").strip()
            if status.lower() == "offline":
                offline.append(host.get("hostname") or "<unknown>")
        return offline

    @staticmethod
    def wait_orch_hosts_online(ceph_client, timeout=600, interval=15):
        """Wait until no host is Offline in ``ceph orch host ls`` (default 10 min)."""
        last_offline = []
        for _ in WaitUntil(timeout=timeout, interval=interval):
            last_offline = NfsHaIngressHelpers.offline_orch_hostnames(ceph_client)
            if not last_offline:
                log.info(
                    "All ceph orch hosts are online before failover (%ss max wait)",
                    timeout,
                )
                return
            log.info(
                "Waiting for orch hosts to leave Offline (still offline: %s)",
                last_offline,
            )
        table, _ = ceph_client.exec_command(
            sudo=True, cmd="ceph orch host ls", check_ec=False
        )
        raise OperationFailedError(
            f"Timed out after {timeout}s waiting for all orch hosts to be online; "
            f"offline={last_offline}. ceph orch host ls:\n{table or ''}"
        )

    @staticmethod
    def health_detail(installer):
        out, _ = installer.exec_command(
            sudo=True, cmd="ceph health detail", check_ec=False
        )
        return out or ""

    @staticmethod
    def orch_ls(installer, service_name):
        out, _ = installer.exec_command(
            sudo=True,
            cmd=f"ceph orch ls --service_name {service_name} --format yaml",
            check_ec=False,
        )
        return out or ""

    @staticmethod
    def failover(
        nfs_nodes,
        failover_node,
        vip,
        method="reboot",
        power_on_after=False,
    ):
        """VIP failover via reboot or power-off (``vm_node.shutdown`` / virtctl stop)."""
        perform_failover(
            nfs_nodes,
            failover_node,
            vip,
            method=method,
            power_on_after=power_on_after,
        )

    @staticmethod
    def failover_reboot(nfs_nodes, failover_node, vip):
        """Backward-compatible alias for reboot failover."""
        NfsHaIngressHelpers.failover(nfs_nodes, failover_node, vip, method="reboot")

    @staticmethod
    def ensure_powered_on(node):
        """Best-effort power-on + SSH reconnect (cleanup after poweroff failover)."""
        vm_node = getattr(node, "vm_node", None)
        if vm_node is None or not hasattr(vm_node, "power_on"):
            return
        try:
            log.info("Ensuring %s is powered on", getattr(node, "hostname", node))
            vm_node.power_on()
            try:
                node.reconnect()
            except Exception as exc:
                log.warning("reconnect %s after power_on: %s", node.hostname, exc)
        except Exception as exc:
            log.warning("power_on %s failed: %s", getattr(node, "hostname", node), exc)

    @staticmethod
    def dump_spec(specs):
        log.info(
            "Spec:\n%s",
            yaml.dump_all(specs, sort_keys=False, default_flow_style=False),
        )
