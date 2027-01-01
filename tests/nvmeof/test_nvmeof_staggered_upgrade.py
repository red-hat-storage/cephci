"""Basic staggered NVMe-oF upgrade for IBMCEPH-15679.

Deploys one gateway group and subsystem, then upgrades NVMe-oF only after
the Ceph-image daemon types. No feature matrix and no FIO.
"""

from ceph.ceph import Ceph
from ceph.ceph_admin.orch import Orch
from tests.nvmeof.test_ceph_nvmeof_upgrade import upgrade_prerequisites
from tests.nvmeof.workflows.gateway_entities import configure_gw_entities, teardown
from tests.nvmeof.workflows.nvme_service import NVMeService
from tests.nvmeof.workflows.nvme_utils import check_and_set_nvme_cli_image
from tests.nvmeof.workflows.staggered_upgrade import (
    assert_cluster_not_health_err,
    run_staggered_nvmeof_upgrade,
)
from tests.rbd.rbd_utils import initial_rbd_config
from utility.log import Log

LOG = Log(__name__)


def run(ceph_cluster: Ceph, **kwargs) -> int:
    """Deploy NVMe-oF and run a staggered upgrade that ends with nvmeof.

    Returns:
        0 on success, 1 on failure.
    """
    LOG.info("Starting basic NVMe-oF staggered upgrade")
    config = kwargs["config"]
    ibm_build = config["manifest"].product == "ibm"
    rbd_obj = initial_rbd_config(**kwargs)["rbd_reppool"]
    orch = Orch(cluster=ceph_cluster, **config)
    nvme_service = None
    failed = False

    try:
        if not config.get("install"):
            raise ValueError("install: true is required for the staggered upgrade")

        overrides = kwargs.get("test_data", {}).get("custom_config_dict") or {}
        config["overrides"] = overrides
        if overrides.get("nvmeof_image"):
            config["nvmeof_image"] = overrides["nvmeof_image"]

        custom_config = kwargs.get("test_data", {}).get("custom-config")
        LOG.info("Check and set NVMe CLI image")
        check_and_set_nvme_cli_image(ceph_cluster, config=custom_config)
        nvme_service = NVMeService(config, ceph_cluster)
        LOG.info("Deploy NVMe service")
        nvme_service.deploy()
        LOG.info("Initialize gateways")
        nvme_service.init_gateways()
        nvme_service.wait_for_gateways_ready()

        if config.get("subsystems"):
            LOG.info("Configure NVMe-oF subsystems")
            configure_gw_entities(nvme_service, rbd_obj=rbd_obj, cluster=ceph_cluster)

        upgrade = config["upgrade"]
        upgrade_prerequisites(
            ceph_cluster,
            orch,
            release=upgrade.get("release") or config.get("rhbuild"),
            cdn=upgrade["cdn"],
            overrides=overrides,
            ibm_build=ibm_build,
            container_image=config.get("container_image"),
        )

        run_staggered_nvmeof_upgrade(orch, ceph_cluster, config)
        LOG.info("Re-initialize gateways after the nvmeof upgrade")
        nvme_service.init_gateways()
        nvme_service.wait_for_gateways_ready()
        assert_cluster_not_health_err(ceph_cluster)
        LOG.info("Basic NVMe-oF staggered upgrade completed")
        return 0
    except Exception as err:
        failed = True
        LOG.error("Basic NVMe-oF staggered upgrade failed: %s", err, exc_info=True)
        return 1
    finally:
        if failed:
            LOG.info(
                "Leaving NVMe-oF subsystems, pool, and gateways in place "
                "after failure"
            )
        elif config.get("cleanup") and nvme_service is not None:
            LOG.info("Running NVMe-oF teardown (cleanup=%s)", config.get("cleanup"))
            try:
                teardown(nvme_service, rbd_obj)
            except Exception as teardown_err:
                LOG.error("Teardown failed: %s", teardown_err, exc_info=True)
