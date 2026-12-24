import time

from cli.exceptions import ConfigError
from cli.ops.cephadm_ansible import (
    autoload_registry_details,
    exec_ceph_config,
    exec_ceph_orch_apply,
    exec_ceph_orch_daemon,
    exec_ceph_orch_host,
    exec_cephadm_registry_login,
)
from cli.utilities.operations import (
    wait_for_ceph_orch_daemon,
    wait_for_osd_daemon_state,
)


def run(ceph_cluster, **kwargs):
    """Verify cephadm ansible modules"""
    # Get cluster config
    installer, nodes = (
        ceph_cluster.get_nodes(role="installer")[0],
        ceph_cluster.get_nodes(),
    )

    # Get config specs
    config = kwargs.get("config")

    # Get build details
    ibm_build = config.get("ibm_build", False)
    container_image = config.get("container_image")

    # Get config specs
    config = kwargs.get("config")

    for module in config.keys():
        # Check for module
        if module not in [
            "ceph_orch_host",
            "ceph_orch_apply",
            "ceph_config",
            "ceph_orch_daemon",
            "cephadm_registry_login",
        ]:
            continue

        # Get module configs
        module_config = config.get(module)

        # Get bootstrap module configs
        playbook = module_config.get("playbook")
        if not playbook:
            raise ConfigError("Mandatory parameter 'playbook' not provided")

        module_args = module_config.get("module_args", {})

        if module == "ceph_orch_host":
            # Eexecute `ceph_orch_host` module playbook
            exec_ceph_orch_host(installer, nodes, playbook, **module_args)

        elif module == "ceph_orch_apply":
            # Eexecute `ceph_orch_apply` module playbook
            exec_ceph_orch_apply(installer, playbook, **module_args)

        elif module == "ceph_config":
            # Eexecute `ceph_config` module playbook
            exec_ceph_config(installer, playbook, **module_args)

        elif module == "ceph_orch_daemon":
            # cephadm-ansible first looks up the daemon with ``ceph orch ps``.
            # Wait for that inventory to contain the daemon so a transient empty
            # result does not fail the module before it performs the operation.
            # The wrapper considers status 1 to be running.  For stop/restart,
            # wait for that stable state so it does not race a newly deployed OSD
            # that is visible but still starting.
            expected_status = (
                1 if module_args.get("state") in ("stopped", "restarted") else None
            )
            wait_for_ceph_orch_daemon(
                installer,
                module_args.get("daemon_type"),
                module_args.get("daemon_id"),
                expected_status=expected_status,
            )

            # Wait for OSD to be expected state
            if module_config.get("wait_for_state") and module_args.get(
                "daemon_type"
            ) in ["osd"]:
                wait_for_osd_daemon_state(
                    installer,
                    module_args.get("daemon_id"),
                    module_config.get("wait_for_state"),
                )

            # Explicitly wait for 60 sec
            time.sleep(60)

            # Execute `ceph_orch_daemon` module playbook.
            exec_ceph_orch_daemon(installer, playbook, **module_args)

        elif module == "cephadm_registry_login":
            # Check for registry details
            if module_config.get("autoload_registry_details"):
                module_args.update(
                    autoload_registry_details(ibm_build, image=container_image)
                )

            exec_cephadm_registry_login(installer, playbook, **module_args)

    return 0
