"""NFS HA ingress-mode regressions for IBMCEPH HA bugs.

Each suite entry selects a single ``workflow`` key. Tests assert the
*expected fixed* product behaviour so they gate the corresponding JIRA.
"""

from time import sleep

from ceph.waiter import WaitUntil
from cli.ceph.ceph import Ceph
from cli.exceptions import ConfigError, OperationFailedError
from cli.ops.host import host_maintenance_enter, host_maintenance_exit
from tests.nfs.lib.ha_ingress.helpers import NfsHaIngressHelpers as H
from tests.nfs.lib.multi_active.ingress_negative import NfsMultiActiveIngressNegative
from utility.log import Log

log = Log(__name__)

WORKFLOWS = {
    # --- IBMCEPH-21818 ---
    "haproxy_protocol_failover_io": {
        "jira": "IBMCEPH-21818",
        "desc": (
            "haproxy-protocol HA with export --client-addr: after VIP failover, "
            "ingress/NFS on survivor and IO resumes on the existing mount (no remount)"
        ),
    },
    # --- IBMCEPH-21882 ---
    "keepalive_only_redeploy": {
        "jira": "IBMCEPH-21882",
        "desc": (
            "keepalive-only: after active host reboot, NFS daemon must redeploy on a "
            "surviving placement host"
        ),
    },
    # --- IBMCEPH-21894 ---
    "vip_cidr_on_nfs_spec": {
        "jira": "IBMCEPH-21894",
        "desc": (
            "NFS spec virtual_ip with CIDR must be rejected at apply or accepted "
            "after stripping the prefix (no ValueError host-bits traceback)"
        ),
    },
    # --- IBMCEPH-21899 ---
    "haproxy_standard_fresh_deploy": {
        "jira": "IBMCEPH-21899",
        "desc": (
            "Fresh haproxy-standard deploy must expose a usable VIP backend "
            "(mount + write through VIP)"
        ),
    },
    # --- IBMCEPH-21902 ---
    "monitoring_port_second_cluster": {
        "jira": "IBMCEPH-21902",
        "desc": (
            "Two NFS HA clusters on the same hosts must not crash on shared "
            "monitoring port 9587; both clusters must mount via VIP and complete IO"
        ),
    },
    # --- IBMCEPH-21905 ---
    "ingress_without_nfs_count": {
        "jira": "IBMCEPH-21905",
        "desc": (
            "Ingress apply against NFS without placement.count must not crash "
            "orch with max() empty sequence; VIP mount and IO when apply succeeds"
        ),
    },
    # --- IBMCEPH-21908 ---
    "nfs_port_change_rados_config": {
        "jira": "IBMCEPH-21908",
        "desc": (
            "NFS HA via ceph nfs cluster create --ingress; port change must use "
            "the same ingress CLI path so replacement Ganesha reads RADOS config"
        ),
    },
    # --- IBMCEPH-21909 ---
    "ingress_vip_change": {
        "jira": "IBMCEPH-21909",
        "desc": (
            "Re-applying ingress with a new virtual_ip must move the live VIP "
            "(not only update orch ls)"
        ),
    },
    # --- IBMCEPH-21912 ---
    "haproxy_protocol_mismatch": {
        "jira": "IBMCEPH-21912",
        "desc": (
            "Mismatched enable_haproxy_protocol (ingress=true, nfs=false) must "
            "fail validation or leave a clearly unusable service — not a healthy "
            "VIP that rejects mounts"
        ),
    },
    # --- IBMCEPH-21920 ---
    # Failover for this case MUST remain ceph orch host maintenance enter/exit.
    # Do not switch it to reboot/poweroff (failover_method is ignored here).
    "keepalive_host_maintenance": {
        "jira": "IBMCEPH-21920",
        "desc": (
            "keepalive-only: host maintenance enter on VIP holder must fail over "
            "NFS+keepalived to the peer (NOT poweroff/reboot)"
        ),
    },
    # --- IBMCEPH-21929 ---
    "nfsv40_minor_versions": {
        "jira": "IBMCEPH-21929",
        "desc": "NFSv4.0 client mount must succeed (Minor_Versions must include 0)",
    },
    # --- IBMCEPH-21933 ---
    "client_addr_validation": {
        "jira": "IBMCEPH-21933",
        "desc": "ceph nfs export create --client-addr must reject non-address strings",
    },
    # --- IBMCEPH-21952 ---
    "keepalive_failback_colocation": {
        "jira": "IBMCEPH-21952",
        "desc": (
            "keepalive-only failover/failback must keep nfs + keepalived colocated "
            "on one host with working IO"
        ),
    },
}

# Power-off / reboot failover workflows: require all orch hosts online first.
_FAILOVER_WORKFLOWS = frozenset(
    {
        "haproxy_protocol_failover_io",
        "keepalive_only_redeploy",
        "keepalive_failback_colocation",
    }
)


def _ctx(ceph_cluster, config):
    installer = ceph_cluster.get_nodes("installer")[0]
    nfs_nodes = H.require_nfs_nodes(ceph_cluster, int(config.get("servers", 2)))
    clients = H.require_clients(ceph_cluster, int(config.get("clients", 1)))
    vip = H.resolve_vip(config, 0)
    return {
        "installer": installer,
        "nfs_nodes": nfs_nodes,
        "hosts": [n.hostname for n in nfs_nodes],
        "client": clients[0],
        "clients": clients,
        "vip": vip,
        "vip_ip": H.strip_vip(vip),
        "config": config,
        # poweroff => vm_node.shutdown (OpenStack/IBM/OCP-Virt virtctl stop)
        "failover_method": str(config.get("failover_method", "poweroff")).lower(),
    }


def _unique_name(prefix):
    from uuid import uuid4

    return f"{prefix}-{uuid4().hex[:6]}"


def _orch_cli_node(ctx):
    """``ceph orch`` CLI runs on the suite client node."""
    return H.ceph_cli_node(ctx["client"])


def _validate_failover_and_io(
    ctx,
    nfs_name,
    mount,
    *,
    failed_hostname,
    phase,
    io_timeout=120,
    expect_haproxy=None,
    service_timeout=240,
):
    """Check VIP/ingress/NFS on the survivor, then IO on the existing mount (no remount)."""
    orch_node = H.ceph_cli_node(ctx["client"])
    vip_holder = H.validate_ha_services_after_disruption(
        orch_node,
        ctx["client"],
        ctx["nfs_nodes"],
        nfs_name,
        ctx["vip"],
        exclude_hostname=failed_hostname,
        phase=phase,
        expect_haproxy=expect_haproxy,
        timeout=service_timeout,
    )
    H.write_smoke_on_existing_mount(ctx["client"], mount, tag=phase, timeout=io_timeout)
    return vip_holder


def _validate_recovery_and_io(
    ctx,
    nfs_name,
    mount,
    *,
    phase,
    io_timeout=300,
    expect_haproxy=None,
    service_timeout=240,
    backend_timeout=600,
    orch_ps_timeout=300,
):
    """Post power-on / failback: VIP/daemons, IO, backends, orch ps, IO again."""
    orch_node = H.ceph_cli_node(ctx["client"])
    H.validate_ha_services_after_disruption(
        orch_node,
        ctx["client"],
        ctx["nfs_nodes"],
        nfs_name,
        ctx["vip"],
        exclude_hostname=None,
        phase=phase,
        expect_haproxy=expect_haproxy,
        timeout=service_timeout,
        wait_cluster_backend_info=False,
    )
    H.write_smoke_on_existing_mount(ctx["client"], mount, tag=phase, timeout=io_timeout)
    H.wait_all_cluster_backends_running(
        ctx["client"], nfs_name, timeout=backend_timeout
    )
    H.write_smoke_on_existing_mount(
        ctx["client"],
        mount,
        tag=f"{phase}_backends_online",
        timeout=io_timeout,
    )
    H.wait_all_nfs_orch_daemons_running(
        ctx["client"], nfs_name, timeout=orch_ps_timeout
    )
    H.write_smoke_on_existing_mount(
        ctx["client"],
        mount,
        tag=f"{phase}_orch_ps_running",
        timeout=io_timeout,
    )


# ---------------------------------------------------------------------------
# Workflows
# ---------------------------------------------------------------------------


def _wf_haproxy_protocol_failover_io(ctx):
    """IBMCEPH-21818"""
    nfs_name = _unique_name("ha21818")
    export = "/export_0"
    mount = "/mnt/nfs_ha21818"
    frontend = int(ctx["config"].get("frontend_port", 2050))
    backend = int(ctx["config"].get("backend_port", 12049))
    monitor = int(ctx["config"].get("monitor_port", 9050))
    c = ctx["client"]
    holder = None
    H.register_teardown(
        ctx, nfs_name, mount=mount, exports=export, holder_from_ctx=True
    )
    nfs_spec = H.build_nfs_spec(
        nfs_name,
        ctx["hosts"],
        port=backend,
        count=1,
        enable_haproxy_protocol=True,
    )
    ing_spec = H.build_ingress_spec(
        nfs_name,
        ctx["vip"],
        ctx["hosts"],
        frontend_port=frontend,
        monitor_port=monitor,
        count=1,
        enable_haproxy_protocol=True,
    )
    H.apply_specs(
        ctx["installer"],
        [nfs_spec, ing_spec],
        ceph_client=c,
        service_id=nfs_name,
        nfs_nodes=ctx["nfs_nodes"],
        ingress_mode="haproxy-protocol",
    )
    H.wait_cluster_backend(c, nfs_name)
    client_addr = H.resolve_export_client_addr(c, ctx["config"])
    H.create_export(c, nfs_name, export=export, client_addr=client_addr)
    log.info(
        "IBMCEPH-21818: export %s created with client-addr %s", export, client_addr
    )
    H.mount_nfs_checked(c, ctx["vip_ip"], export, mount, version="4.2", port=frontend)
    H.write_smoke(c, mount, tag="pre_failover")

    holder = H.find_vip_holder(ctx["nfs_nodes"], ctx["vip"])
    ctx["teardown_holder"] = holder
    if not holder:
        raise OperationFailedError(f"VIP {ctx['vip_ip']} not found on NFS nodes")
    H.failover(
        ctx["nfs_nodes"],
        holder,
        ctx["vip"],
        method=ctx["failover_method"],
        power_on_after=False,
    )
    _validate_failover_and_io(
        ctx,
        nfs_name,
        mount,
        failed_hostname=holder.hostname,
        phase="after_poweroff",
        expect_haproxy=True,
    )
    if holder is not None:
        H.ensure_powered_on(holder)
        sleep(30)
        _validate_recovery_and_io(
            ctx,
            nfs_name,
            mount,
            phase="after_poweron",
            expect_haproxy=True,
        )
    log.info("IBMCEPH-21818: VIP/ingress/NFS verified and IO continued without remount")


def _wf_keepalive_only_redeploy(ctx):
    """IBMCEPH-21882"""
    nfs_name = _unique_name("ha21882")
    export = "/export_0"
    mount = "/mnt/nfs_ha21882"
    port = int(ctx["config"].get("port", 2049))
    c = ctx["client"]
    holder = None
    H.register_teardown(
        ctx, nfs_name, mount=mount, exports=export, holder_from_ctx=True
    )
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="keepalive-only",
        port=port,
        active_standby=True,
    )
    H.wait_cluster_backend(c, nfs_name)
    H.create_export(c, nfs_name, export=export)
    H.mount_nfs_checked(c, ctx["vip_ip"], export, mount, port=port)
    H.write_smoke(c, mount)

    holder = H.find_vip_holder(ctx["nfs_nodes"], ctx["vip"])
    ctx["teardown_holder"] = holder
    if not holder:
        # keepalive-only binds VIP on NFS host — fall back to running nfs host
        daemons = H.orch_ps(c, service_name=f"nfs.{nfs_name}", daemon_type="nfs")
        if not daemons:
            raise OperationFailedError("No NFS daemon before failover")
        hn = daemons[0]["hostname"]
        holder = next(n for n in ctx["nfs_nodes"] if n.hostname == hn)
        ctx["teardown_holder"] = holder

    H.failover(
        ctx["nfs_nodes"],
        holder,
        ctx["vip"],
        method=ctx["failover_method"],
        power_on_after=False,
    )
    _validate_failover_and_io(
        ctx,
        nfs_name,
        mount,
        failed_hostname=holder.hostname,
        phase="after_poweroff",
        expect_haproxy=False,
    )
    if holder is not None:
        H.ensure_powered_on(holder)
        ctx["teardown_holder"] = holder
        sleep(30)
        _validate_recovery_and_io(
            ctx,
            nfs_name,
            mount,
            phase="after_poweron",
            expect_haproxy=False,
        )
    log.info(
        "IBMCEPH-21882: keepalive-only redeploy, VIP/ingress/NFS, IO without remount"
    )


def _wf_vip_cidr_on_nfs_spec(ctx):
    """IBMCEPH-21894"""
    c = ctx["client"]
    nfs_name = _unique_name("ha21894")
    # Force a CIDR on the NFS service virtual_ip (bug accepts it then crashes deploy)
    vip_cidr = ctx["vip"] if "/" in ctx["vip"] else f"{ctx['vip']}/24"
    hosts = [ctx["hosts"][0]]
    nfs_spec = H.build_nfs_spec(
        nfs_name, hosts, port=2049, count=1, virtual_ip=vip_cidr
    )
    H.dump_spec([nfs_spec])
    result = H.apply_specs_capture(
        ctx["installer"],
        [nfs_spec],
        ceph_client=c,
        service_id=nfs_name,
        timeout=120,
        wait_ha_ready=False,
    )
    health = H.health_detail(c)
    combined = f"{result.combined_output}\n{health}".lower()

    # Accept either immediate validation reject OR successful healthy deploy
    if result.exit_code != 0:
        NfsMultiActiveIngressNegative._assert_expected_error_messages(
            result.combined_output,
            "IBMCEPH-21894",
            expected_errors=(
                "invalid",
                "virtual_ip",
                "specvalidation",
                "must be a bare",
                "validation",
            ),
        )
        log.info("IBMCEPH-21894: CIDR virtual_ip rejected at apply (expected)")
        return

    H.register_teardown(ctx, nfs_name)
    # Apply accepted — must not leave CEPHADM_DAEMON_PLACE_FAIL / host bits ValueError
    if "has host bits set" in combined or "not a valid ip address" in combined:
        raise OperationFailedError(
            "IBMCEPH-21894: NFS CIDR virtual_ip accepted then failed with "
            f"host-bits / invalid IP traceback.\nceph health detail:\n{health}"
        )
    try:
        H.wait_daemon_running(c, f"nfs.{nfs_name}", timeout=120, min_running=1)
    except OperationFailedError as exc:
        raise OperationFailedError(
            "IBMCEPH-21894: orch accepted virtual_ip with CIDR but NFS never "
            f"reached running.\n{exc}"
        ) from exc
    log.info("IBMCEPH-21894: CIDR virtual_ip accepted and daemon healthy")


def _wf_haproxy_standard_fresh_deploy(ctx):
    """IBMCEPH-21899"""
    nfs_name = _unique_name("ha21899")
    export = "/export_open"
    mount = "/mnt/nfs_ha21899"
    c = ctx["client"]
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="haproxy-standard",
        active_standby=True,
    )
    info = H.wait_cluster_backend(c, nfs_name)
    frontend = int(info.get("port") or ctx["config"].get("port", 2049))
    H.create_export(c, nfs_name, export=export)
    H.mount_nfs_checked(c, ctx["vip_ip"], export, mount, version="4.2", port=frontend)
    H.write_smoke(c, mount)
    log.info("IBMCEPH-21899: VIP mount succeeded for haproxy-standard")


def _wf_monitoring_port_second_cluster(ctx):
    """IBMCEPH-21902"""
    vip2 = (
        H.resolve_vip(ctx["config"], 1)
        if len(ctx["config"].get("vips") or []) > 1
        else None
    )
    if not vip2:
        # Derive a second VIP hint from config or skip with clear error
        vip2 = ctx["config"].get("vip2")
    if not vip2:
        raise ConfigError(
            "IBMCEPH-21902 requires a second VIP (vips[1] or vip2) for the "
            "second NFS cluster"
        )
    name1 = _unique_name("nfsb1")
    name2 = _unique_name("nfsb2")
    export1 = "/export_21902_b1"
    export2 = "/export_21902_b2"
    mount1 = "/mnt/nfs_ha21902_b1"
    mount2 = "/mnt/nfs_ha21902_b2"
    vip2_ip = H.strip_vip(vip2)
    frontend1 = int(ctx["config"].get("port", 2049))
    frontend2 = int(ctx["config"].get("port2", 2050))
    c = ctx["client"]
    H.register_teardown(ctx, name1, mount=mount1, exports=export1)
    H.register_teardown(ctx, name2, mount=mount2, exports=export2)
    H.create_ha_cluster(
        c,
        name1,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="haproxy-standard",
        port=2049,
        active_standby=True,
    )
    H.create_ha_cluster(
        c,
        name2,
        ctx["hosts"],
        vip2,
        ingress_mode="haproxy-standard",
        port=frontend2,
        active_standby=True,
        deploy_timeout=180,
    )
    mon_ports = H.assert_clusters_distinct_monitoring_ports(c, name1, name2)
    mon_grep = "|".join(str(p) for p in mon_ports) if mon_ports else "9587|9588"
    out, _ = ctx["nfs_nodes"][0].exec_command(
        sudo=True,
        cmd=f"ss -ltnp | grep -E '{mon_grep}' || true",
        check_ec=False,
    )
    log.info("Monitoring listeners (ports %s):\n%s", mon_ports, out)
    H.wait_cluster_backend(c, name1)
    H.create_export(c, name1, export=export1)
    H.mount_nfs_checked(
        c, ctx["vip_ip"], export1, mount1, version="4.2", port=frontend1
    )
    H.write_smoke(c, mount1, tag="21902_cluster1")
    H.wait_cluster_backend(c, name2)
    H.create_export(c, name2, export=export2)
    H.mount_nfs_checked(c, vip2_ip, export2, mount2, version="4.2", port=frontend2)
    H.write_smoke(c, mount2, tag="21902_cluster2")
    log.info(
        "IBMCEPH-21902: both clusters healthy; VIP %s and %s mount and IO OK",
        ctx["vip_ip"],
        vip2_ip,
    )


def _wf_ingress_without_nfs_count(ctx):
    """IBMCEPH-21905"""
    nfs_name = _unique_name("r2")
    export = "/export_21905"
    mount = "/mnt/nfs_ha21905"
    frontend = int(ctx["config"].get("port", 2049))
    c = ctx["client"]
    hosts = [ctx["hosts"][0]]
    # NFS without placement.count (hosts only)
    nfs_spec = {
        "service_type": "nfs",
        "service_id": nfs_name,
        "placement": {"hosts": hosts},
        "spec": {"port": 2049, "virtual_ip": ctx["vip"]},
    }
    ing_spec = H.build_ingress_spec(
        nfs_name,
        ctx["vip"],
        hosts,
        frontend_port=2050,
        monitor_port=9049,
        count=1,
    )
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    H.enable_nfs_module(c)
    # JIRA targets ingress apply when NFS lacks placement.count — not Ganesha
    # reaching RUNNING before ingress (hosts-only spec may stay 0/1 until ingress).
    result_nfs = H.apply_specs_capture(
        ctx["installer"],
        [nfs_spec],
        ceph_client=c,
        service_id=nfs_name,
        wait_ha_ready=False,
    )
    if result_nfs.exit_code != 0:
        raise OperationFailedError(
            "IBMCEPH-21905: NFS spec apply failed (hosts without "
            f"placement.count): {result_nfs.combined_output}"
        )
    result = H.apply_specs_capture(
        ctx["installer"],
        [ing_spec],
        ceph_client=c,
        service_id=nfs_name,
        ingress_mode="haproxy-standard",
        timeout=120,
        wait_ha_ready=False,
    )
    health = H.health_detail(c)
    orch = H.orch_ls(c, f"ingress.nfs.{nfs_name}")
    blob = f"{result.combined_output}\n{health}\n{orch}".lower()
    if "max() arg is an empty sequence" in blob:
        raise OperationFailedError(
            "IBMCEPH-21905: orch crashed with max() empty sequence on ingress apply"
        )
    log.info(
        "IBMCEPH-21905: ingress apply did not hit max() empty sequence " "(exit=%s)",
        result.exit_code,
    )
    if result.exit_code == 0:
        H.wait_ha_cluster_ready(
            c,
            nfs_name,
            ingress_mode="haproxy-standard",
            timeout=180,
        )
        H.create_export(c, nfs_name, export=export)
        H.mount_nfs_checked(
            c, ctx["vip_ip"], export, mount, version="4.2", port=frontend
        )
        H.write_smoke(c, mount, tag="21905")
        log.info("IBMCEPH-21905: VIP mount and IO OK after ingress apply")


def _wf_nfs_port_change_rados_config(ctx):
    """IBMCEPH-21908"""
    nfs_name = _unique_name("nfsr7")
    export = "/export_0"
    mount = "/mnt/nfs_ha21908"
    c = ctx["client"]
    ingress_mode = "haproxy-standard"
    cli_port = int(ctx["config"].get("port", 2049))
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode=ingress_mode,
        port=cli_port,
        active_standby=True,
    )
    info = H.wait_cluster_backend(c, nfs_name)
    old_port = int((info.get("backend") or [{}])[0].get("port") or 12049)
    new_port = old_port + 10
    new_cli_port = H.backend_port_to_cli_port(ingress_mode, new_port)
    H.update_ha_cluster_port_via_cli(
        c,
        ctx["installer"],
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode,
        new_cli_port,
        nfs_nodes=ctx["nfs_nodes"],
        timeout=180,
    )
    health = H.health_detail(c).lower()
    if "fatal" in health and nfs_name.lower() in health:
        raise OperationFailedError(
            f"IBMCEPH-21908: NFS unhealthy after port change: {health}"
        )
    # Confirm daemon still running (not exit 2 FATAL)
    daemons = H.orch_ps(c, service_name=f"nfs.{nfs_name}", daemon_type="nfs")
    running = [
        d
        for d in daemons
        if str(d.get("status_desc", "")).lower() == "running" or d.get("status") == 1
    ]
    if not running:
        raise OperationFailedError(
            "IBMCEPH-21908: replacement Ganesha not running after port change"
        )
    log.info("IBMCEPH-21908: Ganesha healthy after port %s -> %s", old_port, new_port)
    H.create_export(c, nfs_name, export=export)
    H.mount_nfs_checked(
        c,
        ctx["vip_ip"],
        export,
        mount,
        version="4.2",
        port=int(new_cli_port),
    )
    H.write_smoke(c, mount, tag="21908")
    log.info(
        "IBMCEPH-21908: VIP mount and IO OK on frontend port %s (Ganesha %s)",
        new_cli_port,
        new_port,
    )


def _wf_ingress_vip_change(ctx):
    """IBMCEPH-21909"""
    vip2 = None
    if ctx["config"].get("vips") and len(ctx["config"]["vips"]) > 1:
        vip2 = ctx["config"]["vips"][1]
    vip2 = vip2 or ctx["config"].get("vip2")
    if not vip2:
        raise ConfigError("IBMCEPH-21909 requires vips[1] or vip2 for the new VIP")
    nfs_name = _unique_name("ha21909")
    c = ctx["client"]
    export = "/export_0"
    mount = "/mnt/nfs_ha21909"
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="haproxy-protocol",
        active_standby=True,
    )
    info = H.wait_cluster_backend(c, nfs_name)
    frontend = int(info.get("port") or 2049)
    monitor = int(info.get("monitor_port") or 9049)
    H.create_export(c, nfs_name, export=export)
    # Re-apply ingress with new VIP
    ing = H.build_ingress_spec(
        nfs_name,
        vip2,
        ctx["hosts"],
        frontend_port=frontend,
        monitor_port=monitor,
        count=1,
        enable_haproxy_protocol=True,
    )
    H.apply_specs(
        ctx["installer"],
        [ing],
        ceph_client=c,
        service_id=nfs_name,
        nfs_nodes=ctx["nfs_nodes"],
        ingress_mode="haproxy-protocol",
    )
    new_ip = H.strip_vip(vip2)
    holder = None
    for _ in WaitUntil(timeout=120, interval=5):
        holder = H.find_vip_holder(ctx["nfs_nodes"], vip2)
        if holder:
            break
    if not holder:
        # Also check orch ls still shows old VIP while keepalived keeps it
        orch = H.orch_ls(c, f"ingress.nfs.{nfs_name}")
        raise OperationFailedError(
            f"IBMCEPH-21909: new VIP {new_ip} not assigned on any NFS host; "
            f"orch ls:\n{orch}"
        )
    H.mount_nfs_checked(c, new_ip, export, mount, port=frontend)
    H.write_smoke(c, mount)
    log.info("IBMCEPH-21909: VIP change effective on %s", holder.hostname)


def _wf_haproxy_protocol_mismatch(ctx):
    """IBMCEPH-21912"""
    nfs_name = _unique_name("pc2")
    hosts = [ctx["hosts"][0]]
    frontend = int(ctx["config"].get("frontend_port", 2056))
    backend = int(ctx["config"].get("backend_port", 2055))
    monitor = int(ctx["config"].get("monitor_port", 9056))
    c = ctx["client"]
    export = "/export_0"
    mount = "/mnt/nfs_ha21912"
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    nfs_spec = H.build_nfs_spec(
        nfs_name,
        hosts,
        port=backend,
        count=1,
        enable_haproxy_protocol=False,
    )
    ing_spec = H.build_ingress_spec(
        nfs_name,
        ctx["vip"],
        hosts,
        frontend_port=frontend,
        monitor_port=monitor,
        count=1,
        enable_haproxy_protocol=True,
    )
    result = H.apply_specs_capture(
        ctx["installer"],
        [nfs_spec, ing_spec],
        ceph_client=c,
        service_id=nfs_name,
        ingress_mode="haproxy-protocol",
    )
    if result.exit_code != 0:
        log.info(
            "IBMCEPH-21912: mismatched haproxy protocol rejected at apply "
            "(preferred): %s",
            result.combined_output,
        )
        return

    # If apply accepted, mount through VIP must not silently look healthy
    try:
        H.create_export(c, nfs_name, export=export)
    except Exception as exc:
        log.info("Export create failed after mismatch (acceptable): %s", exc)
        return
    stdout, stderr, rc = H.mount_nfs(
        c, ctx["vip_ip"], export, mount, port=frontend, timeout=40
    )
    if rc == 0:
        # Product may auto-align flags; require a working write path.
        try:
            H.write_smoke(c, mount)
            log.info(
                "IBMCEPH-21912: mismatched flags still yielded a working mount "
                "(product auto-aligned or ignored PROXY)"
            )
        finally:
            H.unmount(c, mount)
        return
    orch = H.orch_ls(c, f"ingress.nfs.{nfs_name}")
    raise OperationFailedError(
        "IBMCEPH-21912: apply accepted mismatched enable_haproxy_protocol and "
        f"VIP mount failed (rc={rc}, stderr={stderr}). Prefer SpecValidationError "
        f"at apply time. orch ls:\n{orch}"
    )


def _wf_keepalive_host_maintenance(ctx):
    """IBMCEPH-21920 — failover via host maintenance enter only.

    This workflow intentionally ignores ``failover_method`` (poweroff/reboot).
    The product bug is about maintenance enter not moving keepalive-only NFS.
    """
    if ctx.get("failover_method") and ctx["failover_method"] != "maintenance":
        log.info(
            "IBMCEPH-21920: ignoring failover_method=%r; always using "
            "ceph orch host maintenance enter/exit",
            ctx["failover_method"],
        )

    nfs_name = _unique_name("koa")
    export = "/export_0"
    mount = "/mnt/nfs_ha21920"
    port = int(ctx["config"].get("port", 2052))
    c = ctx["client"]
    active = None
    maintenance_entered = False
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    try:
        H.create_ha_cluster(
            c,
            nfs_name,
            ctx["hosts"],
            ctx["vip"],
            ingress_mode="keepalive-only",
            port=port,
            active_standby=True,
        )
        H.create_export(c, nfs_name, export=export)
        H.mount_nfs_checked(c, ctx["vip_ip"], export, mount, port=port)
        H.write_smoke(c, mount)

        active = H.find_vip_holder(ctx["nfs_nodes"], ctx["vip"])
        if not active:
            daemons = H.orch_ps(c, service_name=f"nfs.{nfs_name}", daemon_type="nfs")
            hn = daemons[0]["hostname"]
            active = next(n for n in ctx["nfs_nodes"] if n.hostname == hn)

        # Required trigger for IBMCEPH-21920 — do not replace with poweroff/reboot.
        log.info(
            "IBMCEPH-21920: entering host maintenance on VIP holder %s",
            active.hostname,
        )
        ok = host_maintenance_enter(
            c,
            active.hostname,
            force=True,
            yes_i_really_mean_it=True,
            timeout=180,
        )
        if not ok:
            raise OperationFailedError(
                f"Failed to enter maintenance on {active.hostname}"
            )
        maintenance_entered = True

        peer = _validate_failover_and_io(
            ctx,
            nfs_name,
            mount,
            failed_hostname=active.hostname,
            phase="after_maintenance_enter",
            expect_haproxy=False,
        )
        log.info("IBMCEPH-21920: failover during maintenance to %s OK", peer.hostname)
    finally:
        if active and maintenance_entered:
            host_maintenance_exit(c, active.hostname, timeout=180)
            sleep(30)
            try:
                _validate_recovery_and_io(
                    ctx,
                    nfs_name,
                    mount,
                    phase="after_maintenance_exit",
                    expect_haproxy=False,
                )
                log.info(
                    "IBMCEPH-21920: VIP/ingress/NFS and IO OK after maintenance exit"
                )
            except Exception as exc:
                log.warning("IBMCEPH-21920 post-maintenance-exit validation: %s", exc)
                raise


def _wf_nfsv40_minor_versions(ctx):
    """IBMCEPH-21929"""
    nfs_name = _unique_name("k04")
    export = "/export_0"
    mount = "/mnt/nfs_ha21929"
    port = int(ctx["config"].get("port", 2052))
    c = ctx["client"]
    H.register_teardown(ctx, nfs_name, mount=mount, exports=export)
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="keepalive-only",
        port=port,
        active_standby=True,
    )
    H.create_export(c, nfs_name, export=export)
    stdout, stderr, rc = H.mount_nfs(
        c, ctx["vip_ip"], export, mount, version="4.0", port=port, timeout=40
    )
    snippet = H.ganesha_conf_snippet(c, ctx["installer"], nfs_name, "Minor_Versions")
    log.info("ganesha Minor_Versions line(s): %s", snippet)
    if rc != 0:
        raise OperationFailedError(
            f"IBMCEPH-21929: NFSv4.0 mount failed rc={rc} stderr={stderr}; "
            f"ganesha.conf: {snippet}"
        )
    H.write_smoke(c, mount)
    log.info("IBMCEPH-21929: NFSv4.0 mount succeeded")


def _wf_client_addr_validation(ctx):
    """IBMCEPH-21933"""
    nfs_name = _unique_name("k04ca")
    c = ctx["client"]
    H.register_teardown(ctx, nfs_name, exports="/export_ok")
    # Non-HA is enough for CLI validation
    H.enable_nfs_module(c)
    Ceph(c).nfs.cluster.create(name=nfs_name, nfs_server=ctx["hosts"][0], ha=False)
    sleep(5)
    H.wait_ha_cluster_ready(
        c,
        nfs_name,
        with_ingress=False,
        timeout=120,
    )
    # Create a real subvol path then attempt invalid client-addr via raw CLI
    Ceph(c).nfs.export.create(
        fs_name="cephfs",
        nfs_name=nfs_name,
        nfs_export="/export_ok",
        fs="cephfs",
    )
    # Invalid address on a second export — use ceph CLI directly
    # First get a valid path from export get
    raw = Ceph(c).nfs.export.get(nfs_name, "/export_ok")
    path = raw.get("path", "/") if isinstance(raw, dict) else "/"

    cmd = (
        f"ceph nfs export create cephfs {nfs_name} /export_1 cephfs "
        f"--path={path} --client-addr dummy-address"
    )
    result = c.exec_command(sudo=True, cmd=cmd, check_ec=False, verbose=True)
    stdout, stderr, rc = H._parse_exec(result)
    combined = f"{stdout}\n{stderr}"
    if rc == 0:
        # Bug still present — export accepted invalid address
        exp = Ceph(c).nfs.export.get(nfs_name, "/export_1")
        raise OperationFailedError(
            "IBMCEPH-21933: export create accepted client-addr=dummy-address; "
            f"export={exp}"
        )
    log.info(
        "IBMCEPH-21933: invalid client-addr rejected (rc=%s): %s",
        rc,
        combined.strip(),
    )


def _wf_keepalive_failback_colocation(ctx):
    """IBMCEPH-21952"""
    nfs_name = _unique_name("mani-nfs")
    export = "/export_0"
    mount = "/mnt/nfs_ha21952"
    port = int(ctx["config"].get("port", 2049))
    c = ctx["client"]
    holder = None
    H.register_teardown(
        ctx, nfs_name, mount=mount, exports=export, holder_from_ctx=True
    )
    H.create_ha_cluster(
        c,
        nfs_name,
        ctx["hosts"],
        ctx["vip"],
        ingress_mode="keepalive-only",
        port=port,
        active_standby=True,
    )
    H.create_export(c, nfs_name, export=export)
    H.mount_nfs_checked(c, ctx["vip_ip"], export, mount, port=port)
    H.write_smoke(c, mount)

    holder = H.find_vip_holder(ctx["nfs_nodes"], ctx["vip"])
    ctx["teardown_holder"] = holder
    if not holder:
        daemons = H.orch_ps(c, service_name=f"nfs.{nfs_name}", daemon_type="nfs")
        hn = daemons[0]["hostname"]
        holder = next(n for n in ctx["nfs_nodes"] if n.hostname == hn)
        ctx["teardown_holder"] = holder

    H.failover(
        ctx["nfs_nodes"],
        holder,
        ctx["vip"],
        method=ctx["failover_method"],
        power_on_after=False,
    )
    _validate_failover_and_io(
        ctx,
        nfs_name,
        mount,
        failed_hostname=holder.hostname,
        phase="after_poweroff",
        expect_haproxy=False,
    )
    H.ensure_powered_on(holder)
    sleep(30)
    for _ in WaitUntil(timeout=240, interval=15):
        if H.daemons_colocated(c, nfs_name):
            break
    else:
        raise OperationFailedError(
            "IBMCEPH-21952: nfs and keepalived not colocated after " "failover/failback"
        )
    _validate_recovery_and_io(
        ctx,
        nfs_name,
        mount,
        phase="after_poweron",
        expect_haproxy=False,
    )
    log.info("IBMCEPH-21952: colocated failback + IO OK without remount")


_HANDLERS = {
    "haproxy_protocol_failover_io": _wf_haproxy_protocol_failover_io,
    "keepalive_only_redeploy": _wf_keepalive_only_redeploy,
    "vip_cidr_on_nfs_spec": _wf_vip_cidr_on_nfs_spec,
    "haproxy_standard_fresh_deploy": _wf_haproxy_standard_fresh_deploy,
    "monitoring_port_second_cluster": _wf_monitoring_port_second_cluster,
    "ingress_without_nfs_count": _wf_ingress_without_nfs_count,
    "nfs_port_change_rados_config": _wf_nfs_port_change_rados_config,
    "ingress_vip_change": _wf_ingress_vip_change,
    "haproxy_protocol_mismatch": _wf_haproxy_protocol_mismatch,
    "keepalive_host_maintenance": _wf_keepalive_host_maintenance,
    "nfsv40_minor_versions": _wf_nfsv40_minor_versions,
    "client_addr_validation": _wf_client_addr_validation,
    "keepalive_failback_colocation": _wf_keepalive_failback_colocation,
}


def run(ceph_cluster, **kw):
    """Run one NFS HA ingress regression workflow.

    Suite config must set ``workflow`` to a key in WORKFLOWS and provide
    ``vip`` / ``vips`` suitable for the baremetal site.
    """
    config = kw.get("config") or {}
    workflow = config.get("workflow")
    if not workflow:
        raise ConfigError(
            "config.workflow is required; one of: " + ", ".join(sorted(WORKFLOWS))
        )
    if workflow not in WORKFLOWS:
        raise ConfigError(f"Unknown workflow {workflow!r}; known={sorted(WORKFLOWS)}")

    meta = WORKFLOWS[workflow]
    log.info(
        "Running %s (%s): %s",
        workflow,
        meta["jira"],
        meta["desc"],
    )
    ctx = _ctx(ceph_cluster, config)
    ctx["_teardown_jobs"] = []
    if workflow in _FAILOVER_WORKFLOWS:
        H.wait_orch_hosts_online(_orch_cli_node(ctx), timeout=600)
    try:
        _HANDLERS[workflow](ctx)
        return 0
    except Exception as exc:
        log.error("%s (%s) failed: %s", workflow, meta["jira"], exc)
        return 1
    finally:
        H.run_registered_teardowns(ctx)
