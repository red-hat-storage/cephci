import random
import string
import traceback

from tests.cephfs.cephfs_utilsV1 import FsUtils
from utility.log import Log

log = Log(__name__)


def run(ceph_cluster, **kw):
    """
    pre-requisites:
    1. Create a volume with a name
    2. Create a subvolume with a name
    3. Create a subvolume group with a name
    Test operation:
    1. Try to create a volume with the same name
    2. Try to create a subvolume with the same name
    3. Try to create a subvolume group with the same name
    """
    volume_name = None
    client1 = None
    fs_util = None
    try:
        tc = "CEPH-83573428"
        log.info(f"Running CephFS tests for BZ-{tc}")
        test_data = kw.get("test_data")
        fs_util = FsUtils(ceph_cluster, test_data=test_data)
        erasure = (
            FsUtils.get_custom_config_value(test_data, "erasure")
            if test_data
            else False
        )
        config = kw.get("config")
        build = config.get("build", config.get("rhbuild"))
        clients = ceph_cluster.get_ceph_objects("client")
        client1 = clients[0]
        fs_name = "cephfs" if not erasure else "cephfs-ec"
        fs_details = fs_util.get_fs_info(client1, fs_name)

        if not fs_details:
            fs_util.create_fs(client1, fs_name)
        fs_util.auth_list([client1])
        fs_util.prepare_clients(clients, build)
        client1.exec_command(
            sudo=True, cmd="ceph fs flag set enable_multiple true", check_ec=False
        )

        random_name = "".join(
            random.choice(string.ascii_lowercase + string.digits)
            for _ in list(range(5))
        )
        volume_name = "vol_01" + random_name
        subvolume_name = "subvol_01" + random_name
        subvolume_group_name = "subvol_group_name_01" + random_name
        log.info("Ceph Build number is " + build[0])
        fs_util.create_fs(client1, volume_name)
        fs_util.create_subvolume(client1, volume_name, subvolume_name)
        fs_util.create_subvolumegroup(client1, f"{fs_name}", subvolume_group_name)
        _out1, rc1 = fs_util.create_fs(
            client1, volume_name, check_ec=False, validate=False
        )
        _out2, rc2 = fs_util.create_subvolume(
            client1, volume_name, subvolume_name, check_ec=False
        )
        _out3, rc3 = fs_util.create_subvolumegroup(
            client1, volume_name, subvolume_name, check_ec=False
        )
        if rc1 == 0 or rc2 == 0 or rc3 == 0:
            return 1
        return 0

    except Exception as e:
        log.error(e)
        log.error(traceback.format_exc())
        return 1
    finally:
        if client1 and fs_util and volume_name:
            client1.exec_command(
                sudo=True,
                cmd="ceph config set mon mon_allow_pool_delete true",
                check_ec=False,
            )
            try:
                fs_util.remove_fs(client1, volume_name, validate=False, check_ec=False)
            except Exception as cleanup_err:
                log.warning(f"Cleanup {volume_name} skipped/failed: {cleanup_err}")
