import json

from looseversion import LooseVersion

from cli import Cli
from cli.utilities.utils import build_cmd_from_args
from utility.log import Log
from utility.utils import get_ceph_version_from_cluster

from .qos import Qos

log = Log(__name__)


class Cluster(Cli):
    def __init__(self, nodes, base_cmd):
        super(Cluster, self).__init__(nodes)
        self.base_cmd = f"{base_cmd} cluster"
        self.qos = Qos(nodes, self.base_cmd)

    def create(
        self,
        name,
        nfs_server,
        ha=False,
        vip=None,
        active_standby=False,
        nfs_nodes_obj=None,
        check_ec=True,
        enable_rdma=False,
        rdma_port=None,
        enable_virtual_server=False,
        ingress_mode=None,
        port=None,
        **kwargs,
    ):
        """
        Perform create operation for nfs cluster
        Args:
            name (str): Name of the cluster
            nfs_server (list,tuple): Name of the server on which NFS Cluster to be created
            ha (bool): Flag to check if HA is required
            vip (str): Vip for the HA cluster
            active_standby (bool): Flag to check if active standby is required
            enable_rdma (bool): Pass --enable-rdma to enable RDMA transport
            rdma_port (int|str|None): RDMA listener port (--rdma_port)
            enable_virtual_server (bool): Pass --enable-virtual-server for
                multi-network NFS (Regional File Mount / Virtual Server).
            ingress_mode (str|None): Ingress mode when *ha* is True
                (``keepalive-only``, ``haproxy-standard``, ``haproxy-protocol``).
            port (int|str|None): NFS frontend / data port (``--port``).
            **kwargs: Additional keyword arguments.
            If nfs_version=3 is provided and ceph version > 19.2.1-300,
                    --enable-nfsv3 flag will be added
        """
        # Validate enable_virtual_server parameter
        if not isinstance(enable_virtual_server, bool):
            raise TypeError(
                f"enable_virtual_server must be bool, got {type(enable_virtual_server)}"
            )

        # Validate rdma_port parameter
        if rdma_port is not None:
            try:
                rdma_port_int = int(rdma_port)
                if not (1 <= rdma_port_int <= 65535):
                    raise ValueError(f"rdma_port must be 1-65535, got {rdma_port_int}")
            except (ValueError, TypeError) as exc:
                raise ValueError(f"Invalid rdma_port: {exc}")

        if port is not None:
            try:
                port_int = int(port)
                if not (1 <= port_int <= 65535):
                    raise ValueError(f"port must be 1-65535, got {port_int}")
            except (ValueError, TypeError) as exc:
                raise ValueError(f"Invalid port: {exc}")

        if ingress_mode is not None:
            allowed = {
                "default",
                "keepalive-only",
                "haproxy-standard",
                "haproxy-protocol",
            }
            if ingress_mode not in allowed:
                raise ValueError(
                    f"ingress_mode must be one of {sorted(allowed)}, got {ingress_mode!r}"
                )

        nfs_server = nfs_server if type(nfs_server) in (list, tuple) else [nfs_server]
        nfs_server = " ".join(nfs_server)
        if active_standby and ha:
            nfs_server = "1 " + nfs_server
        cmd = "{0} create {1} '{2}'".format(self.base_cmd, name, nfs_server)
        if ha:
            cmd += " --ingress --virtual-ip {0}".format(vip)
            if ingress_mode:
                cmd += " --ingress_mode {0}".format(ingress_mode)

        if port is not None:
            cmd += " --port {0}".format(port)

        if enable_rdma:
            cmd += " --enable-rdma"
            if rdma_port is not None:
                cmd += f" --rdma_port {rdma_port}"

        if enable_virtual_server:
            cmd += " --enable-virtual-server"

        # Check if --enable-nfsv3 flag needs to be added
        # Condition: ceph version > 19.2.1-300 AND nfs_version == 3
        # Extract nfs_version from kwargs (don't pass it to build_cmd_from_args)
        nfs_version = kwargs.pop("nfs_version", None)

        if nfs_version == 3:
            try:
                # Get client node (self.ctx could be a list or single node)
                client_node = self.ctx[0] if isinstance(self.ctx, list) else self.ctx
                ceph_version = get_ceph_version_from_cluster(client_node)

                log.info(f"nfs_version: {nfs_version}, ceph_version: {ceph_version}")

                # --enable-nfsv3 flag was introduced after 8.1z4 which is 19.2.1-292
                # So any version above 19.2.1-292 will have the flag enabled for v3 tests
                if LooseVersion(ceph_version) > LooseVersion("19.2.1-292"):
                    log.info(
                        f"Ceph version {ceph_version} is above 19.2.1-300 and "
                        f"NFS version is 3, adding --enable-nfsv3 flag"
                    )
                    kwargs["enable-nfsv3"] = True
            except Exception as e:
                log.warning(
                    f"Failed to check ceph version for --enable-nfsv3 flag: {e}. "
                    f"Continuing without the flag."
                )

        # Explicit params above own these flags; filter so a shared kwargs dict
        # remains available to callers without mutating reserved keys.
        reserved = {
            "enable_virtual_server",
            "rdma_port",
            "nfs_version",
            "ingress_mode",
            "port",
        }
        passthrough = {k: v for k, v in kwargs.items() if k not in reserved}
        cmd = "".join(cmd + build_cmd_from_args(**passthrough))
        try:
            out = self.execute(sudo=True, cmd=cmd, check_ec=check_ec)
        except Exception as e:
            raise RuntimeError(f"Failed to create NFS cluster: {e}")
        if isinstance(out, tuple):
            return out[0].strip()
        return out

    def delete(self, name):
        """
        Perform delete operation for nfs cluster
        Args:
            name (str): Name of the cluster
        """
        cmd = "{0} delete {1}".format(self.base_cmd, name)
        out = self.execute(sudo=True, cmd=cmd)
        if isinstance(out, tuple):
            return out[0].strip()
        return out

    def ls(self):
        """
        List the NFS clusters and return as a Python list
        """
        cmd = f"{self.base_cmd} ls --format json"
        out = self.execute(sudo=True, cmd=cmd)

        # Extract stdout if tuple (output, err)
        if isinstance(out, tuple):
            out = out[0].strip()

        # Convert JSON string to Python list
        try:
            return json.loads(out)
        except json.JSONDecodeError:
            raise ValueError("Failed to parse JSON output")

    def info(self, name):
        """
        Get information about a specific NFS cluster
        Args:
            name (str): Name of the cluster
        """
        cmd = "{0} info {1} --format json".format(self.base_cmd, name)
        out = self.execute(sudo=True, cmd=cmd)

        # Extract stdout if tuple (output, err)
        if isinstance(out, tuple):
            out = out[0].strip()

        # Convert JSON string to Python dictionary
        try:
            return json.loads(out)
        except json.JSONDecodeError:
            raise ValueError("Failed to parse JSON output")

    def rotate_key(self, cluster_id, entity=None, key_type=None):
        """
        Rotate CephX keys for an NFS cluster using the 9.1z2+ command.

        Rotates all keys for the cluster (daemon + export) and automatically
        redeploys the NFS service and re-applies all exports. If entity is
        provided, only that specific key is rotated.

        Args:
            cluster_id (str): NFS cluster name (e.g. cephfs-nfs)
            entity (str): optional specific entity to rotate
                          (e.g. client.nfs.cephfs-nfs.cephfs.5d839b2a)
            key_type (str): optional key type (e.g. aes256k)

        Returns:
            dict: parsed JSON response containing rotated keys,
                  service_redeployed flag, and updated_exports list
        """
        cmd = f"{self.base_cmd} rotate-key {cluster_id}"
        if entity:
            cmd += f" {entity}"
        if key_type:
            cmd += f" --key-type {key_type}"
        cmd += " --format json"
        out = self.execute(sudo=True, cmd=cmd)
        if isinstance(out, tuple):
            raw = out[0].strip() or out[1].strip()
        else:
            raw = out
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            raise ValueError(f"Failed to parse rotate-key JSON output: {raw}")

    def validate_rpcbind_running(self, nfs_node):
        """
        Check if the rpcbind service is running on RHEL 10.1 OS
        """
        try:
            # Check the OS version
            out, _ = nfs_node.exec_command(sudo=True, cmd="cat /etc/redhat-release")
            os_ver = out.strip()

            if "Red Hat Enterprise Linux release 10.1" not in os_ver:
                log.debug(f"OS is not RHEL 10.1 (found: {os_ver})")
                return

            log.info("OS is RHEL 10.1, check rpcbind service status")

            # Check rpcbind service status
            out, err = nfs_node.exec_command(
                sudo=True, cmd="systemctl is-active rpcbind", check_ec=False
            )

            status = out.strip() if out else "inactive"

            if status != "active":
                log.info("rpcbind service is not running, start the service")
                nfs_node.exec_command(sudo=True, cmd="systemctl enable --now rpcbind")
            else:
                log.info("rpcbind already running")

        except Exception as e:
            log.error(f"Failed to check/start rpcbind: {e}")
