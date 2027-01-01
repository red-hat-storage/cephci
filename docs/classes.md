# Python class models in cephci

This document describes the class models used across the two generations
of the framework:

- **v1 (legacy)** — repo root (`ceph/`, `compute/`): the cluster/node
  domain model, the cephadm command layer, and the provider node classes.
- **v2** — `v2/`: the provisioning data model and compute drivers
  (implemented), plus the planned SUT-adapter and remote-exec modules.

The bridge between the two is the duck-typed **CephVMNode contract** (see
[below](#the-cephvmnode-contract)).

---

## Core domain model (`ceph/ceph.py`)

### Hierarchy

```text
Exception
├── CommandFailed            (ceph.py:1173)
├── TimeoutException         (ceph.py:1177)
├── SocketTimeoutException   (ceph.py:33)
└── ResourceNotFoundError    (ceph.py:37)

object
├── Ceph                     (ceph.py:41)      the cluster
├── CephNode                 (ceph.py:1454)    a node in the cluster
│   └── LvmConfig            (nested)          LVM naming template constants
├── RolesContainer           (ceph.py:1227)    set-like role collection
├── NodeVolume               (ceph.py:1291)    volume with free/allocated state
├── SSHConnectionManager     (ceph.py:1300)    paramiko connection handling
├── CephObject               (ceph.py:2749)    base role proxy on a node
│   ├── CephDemon            (ceph.py:2837)    containerized daemon
│   │   └── CephOsd          (ceph.py:2910)    OSD bound to a device
│   ├── CephClient           (ceph.py:2941)    client role
│   └── CephInstaller        (ceph.py:2952)    installer node role
└── CephObjectFactory        (ceph.py:3225)    role -> CephObject factory
```

### `Ceph` — the cluster (base container)

`Ceph(name, node_list=None)` holds the `CephNode` list and exposes
dict/list-like access (`__len__`, `__getitem__`, `__iter__`, `__eq__`).

| Member | Kind | Purpose |
|---|---|---|
| `name`, `node_list` | attrs | cluster name, list of `CephNode` |
| `use_cdn`, `custom_config`, `custom_config_file` | attrs | deployment options |
| `use_ipv6` | attr | IPv6 bootstrap (OpenStack dual-stack) |
| `rhcs_version` | property (rw) | RHCS version, default `"4.3"` |
| `get_nodes(role=None, ignore=None)` | method | filter nodes by role |
| `get_ceph_objects(role=None)` / `get_ceph_object(role, order_id=0)` | method | flatten `CephObject`s across nodes |
| `get_ceph_demons(role=None)` | method | daemon objects only |
| `setup_ceph_firewall()`, `setup_ssh_keys()` | method | pre-deploy node prep |
| `generate_ansible_inventory(...)` | method | inventory for ceph-ansible |
| `setup_osd_devices(...)`, `get_osd_devices(node)` | method | OSD device prep |
| `set_ansible_config()` / `get_ansible_config()` / `ansible_config` | method/prop | shared ansible config |
| `check_health(rhbuild, ...)`, `osd_check(...)` | method | post-deploy health checks |
| `get_osd_by_id()`, `get_osd_metadata()`, `get_metadata_list(role)` | method | daemon introspection |
| `setup_packages(...)` | method | repo/package setup on all nodes |
| `create_rbd_pool(k_and_m, ...)` | method | EC pool helper |
| `get_public_networks()` / `get_cluster_networks()` | method | network strings |
| `get_cluster_fsid(...)`, `get_mgr_services()` | method | cluster facts |

### `CephNode` — a cluster node (central class)

`CephNode(**kw)` — created from test config; wraps SSH, roles, volumes, and
its `CephObject` list.

Key constructor attributes (all via `kw`):

| Attribute | Purpose |
|---|---|
| `username`, `root_username` | SSH users (key-based auth only) |
| `private_key_path`, `private_key_password` | SSH key material |
| `bootstrap_key_path`, `ssh_pub_key` | framework access keys |
| `private_ip`, `ip_address` / `subnet` | active address (IPv4 or IPv6 per `use_ipv6`) |
| `ipv4_address`/`ipv4_subnet`, `ipv6_address`/`ipv6_subnet` | explicit dual-stack |
| `vmname`, `ceph_nodename`, `hostname`, `shortname` | identity |
| `vm_node` | backing provider VM object (`ceph_vmnode` in kw) |
| `volume_list` | `[NodeVolume]` per `no_of_volumes` |
| `ceph_object_list` | role objects built by `CephObjectFactory` |
| `root_connection`, `connection` | `SSHConnectionManager` per user |

Properties: `distro_info` (parses `/etc/os-release`), `role` (a
`RolesContainer`).

Methods (grouped):

- **Connectivity** — `connect()`, `reconnect()`, `_keep_alive()`,
  `set_internal_ip()`, `set_eth_interface()`, `generate_id_rsa()`,
  `search_ethernet_interface()`, pickle support (`__getstate__`/`__setstate__`)
- **Execution** — `exec_command(**kw)`, `long_running(**kw)`,
  `remote_file(**kw)`
- **Files** — `upload_file()`, `download_file()`, `create_dirs()`,
  `remove_file()`, `get_dir_list()`, `get_listdir_attr()`
- **Role objects** — `get_ceph_objects(role)`, `create_ceph_object(role)`,
  `remove_ceph_object(obj)`, `get_ceph_demons(role)`
- **Volumes/LVM** — `get_free_volumes()`, `get_allocated_volumes()`,
  `create_lvm()`, `chk_lvm_exists()`, `install_lvm_util()`,
  `multiple_lvm_scenarios()`
- **Repos/packages** — `setup_rhceph_repos()`, `setup_rhceph_cdn_repos()`,
  `setup_deb_repos()`, `setup_deb_cdn_repos()`, `obtain_root_permissions()`
- **Firewall** — `configure_firewall()`, `open_firewall_port(port, protocol)`

### `CephObject` family — role proxies

`CephObject(role, node)` is the base: every command executed on a
`CephObject` is proxied to its `node.exec_command()`. Properties
`pkg_type` and `distro_info` delegate to the node. File helpers
(`create_dirs`, `upload_file`, ...) mirror `CephNode`'s.

| Class | Extra behavior |
|---|---|
| `CephDemon(role, node)` | adds `container_name` (rw property) and `container_prefix`; `exec_command` targets the daemon container; `ceph_demon_by_container_name()` |
| `CephOsd(node, device=None)` | binds to a data device; `is_active` (rw property); OSD-specific `container_name` |
| `CephClient(role, node)` | marker for client role |
| `CephInstaller(role, node)` | deployment helpers: `append_to_all_yml()`, `get_all_yml()`, `write_inventory_file()`, `append_inventory_file()`, `read_inventory_file()`, `setup_ansible_site_yml()`, `install_ceph_ansible()`, `get_installed_ceph_versions()`, `enable_ceph_mgr_restful()` |

`CephObjectFactory(node)` maps a role string to the right class:
`DEMON_ROLES = ["mon", "osd", "mgr", "rgw", "mds", "nfs", "grafana"]`,
`CLIENT_ROLES = ["client"]`, everything else (e.g. `installer`) becomes a
plain `CephObject`/`CephInstaller`.

### Support classes

| Class | Purpose |
|---|---|
| `RolesContainer(role="pool")` | list-like set of roles; `__eq__` matches single role or collection; `append/extend/remove/update_role/clear` |
| `NodeVolume(status, path=None)` | volume with `FREE`/`ALLOCATED` status constants |
| `SSHConnectionManager(ip, user, *, look_for_keys, private_key_file_path, private_key_password, outage_timeout=600)` | key-only paramiko client; lazy `client`/`transport` properties, `close()`, reconnect-with-outage-tracking, pickle-safe |
| `WaitUntil` (`ceph/waiter.py`) | polling helper |
| `parallel` (`ceph/parallel.py`) | context-manager for parallel execution |
| `RadosHelper` (`ceph/rados_utils.py`) | rados-level test helpers |
| `GWCLI`, `Iscsi_Gateway` (`ceph/iscsi/`) | iSCSI gateway config via `gwcli` |
| `WinNode` (`ceph/clients.py`) | Windows client node |

---

## cephadm command layer (`ceph/ceph_admin/`)

Composition-based (mixins), not inheritance-deep:

```text
BootstrapMixin + ShellMixin + RegistryLoginMixin
        │
        ▼
    CephAdmin (ceph_admin/__init__.py:24)     pre-requisites, install, cluster state
        │
        ▼
    CephCLI (ceph_admin/ceph.py:6)            ceph orch/cli entry point
        │
        ▼
    Orch (ceph_admin/orch.py:34)              + LSMixin, PSMixin, ReconfigMixin,
        │                                       RedeployMixin, RemoveMixin,
        │                                       RestartMixin, StartMixin, StopMixin,
        │                                       UpgradeMixin, PauseMixin, ResumeMixin
        ▼
  per-service wrappers (all subclass Orch, most via ApplyMixin):
  RGW, MDS, Mgr, Mon, OSD, NFS, RbdMirror, CephFsMirror, AlertManager,
  SnmpGateway, Crash, Device, ClientKeyring, Dashboard, Grafana, Prometheus,
  NodeExporter, Iscsi, Nvmeof, Daemon, ...
```

- `CephAdmin.__init__(cluster, **config)` — wraps a `Ceph` cluster object and
  the test data config; `installer` is `cluster.get_ceph_object("installer")`.
  Key methods: `read_cephadm_gen_pub_key()`, `distribute_cephadm_gen_pub_key()`,
  `set_tool_repo()`, `set_cdn_tool_repo()`, `setup_upstream_repository()`,
  `install(**kwargs)`, `get_cluster_state(commands)`.
- `Orch` — the `ceph orch` command surface: `get_hosts_by_label()`,
  `get_role_service()`, `check_service()`, `check_service_restart()`,
  `apply_spec(config)`, `op(op, config)`, `status(config)`, `verify_status(op)`.
- `CephadmAnsible` (`cephadm_ansible.py`) — runs the cephadm-ansible playbooks.
- Service mixins (`add.py`, `remove.py`, `start.py`, `stop.py`, `rm.py`,
  `restart.py`, ...) supply the verb methods composed into `Orch`.

---

## Provider node classes (`compute/`)

All duck-type the same **CephVMNode contract** (no shared base class):

| Class | File | Provider |
|---|---|---|
| `CephVMNodeV2` | `compute/openstack.py:74` | OpenStack (libcloud) |
| `CephVMNodeIBM` | `compute/ibm_vpc.py:322` | IBM Cloud VPC |
| `CephVMNodeAWS` | `compute/aws_ec2.py:222` | AWS EC2 |
| `CephVMNodeOneCloud` | `compute/onecloud.py:1516` | OneCloud |
| `CephVMNodeOCP` | `compute/openshift.py:1283` | OCP Virtualization (KubeVirt) |

These are created by `ceph/utils.py` (`create_node`) and passed to
`CephNode(ceph_vmnode=...)`.

### The CephVMNode contract

Every provider node class must provide the interface that `CephNode` and
`ceph/utils.py` consume via `ceph_vmnode`:

| Member | Kind |
|---|---|
| `ip_address`, `hostname`, `shortname`, `subnet` | property |
| `volumes`, `no_of_volumes` | property |
| `role` | property **with setter** |
| `node_type` | property (`"baremetal"`, `"vm"`, ...) |
| `osd_scenario` | attribute |
| `create()`, `delete()`, `shutdown()`, `power_on()` | lifecycle methods |
| `__getstate__` / `__setstate__` | pickle support (exclude SDK clients) |

---

## v2 — implemented models (`v2/`)

Typed, dataclass-based provisioning. `v2/provision.py` is a thin CLI
orchestrator (`create`/`delete`); `v2/compute/` holds the data model and
provider drivers. Design: [provision.md](provision.md).

### Exceptions

```text
ProvisionError                       (v2/exceptions.py)
└── ConfigError

Exception                            (v2/compute/exceptions.py)
├── ResourceNotFound
├── ExactMatchFailed
├── VolumeOpFailure
├── NetworkOpFailure
├── NodeError
└── NodeDeleteFailure
```

### Data model (`v2/compute/__init__.py`)

| Dataclass | Fields | Purpose |
|---|---|---|
| `Flavor` | `name`, `cpu`, `ram` | instance profile (IBM VPC profile name, or inline `cpu`/`ram` for OCP Virt) |
| `Storage` | `boot_size`, `data_size`, `data_count` | disk layout; Kubernetes-style size strings (`"100Gi"`) |
| `VMSpec` | `name`, `section`, `cluster`, `node_group`, `roles[]`, `zone`, `image`, `flavor`, `networks[]`, `storage`, `userdata` | fully resolved request for one VM; name is `<run-id>-<cluster>-<node-group>-<index>` |
| `VMRecord` | `name`, `id`, `group`, `cluster`, `roles[]`, `zone`, `hostname`, `ip`, `public_ip`, `image`, `networks[]`, `volumes[]` | a created VM as recorded in the run inventory |

Module functions: `parse_quantity(value) -> int` (GiB, rounded up) and
`get_driver(provider) -> Type` (registry: `"cloud-ibm"` → `IBMVPCDriver`,
`"openshift-rh"` → `OpenShiftDriver`).

### Compute drivers

```text
driver protocol:  create_vm(spec: VMSpec) -> VMRecord · delete_vm(record) · delete_by_pattern(run_id)

IBMVPCDriver     (v2/compute/ibm_vpc.py, provider = "cloud-ibm")
└── wraps CephVMNodeIBM   — VM lifecycle + DNS record management

OpenShiftDriver  (v2/compute/openshift.py, provider = "openshift-rh")
└── wraps CephVMNodeOCP   — KubeVirt VMs, cloud-init secrets, DataVolumes
```

`CephVMNodeIBM` and `CephVMNodeOCP` implement the CephVMNode contract
above — the deliberate bridge that lets the v1 `CephNode` domain model run
on v2-created nodes. Both support pickling (`__getstate__` drops the SDK
clients). `ResourceRecordIterator` (ibm_vpc) paginates DNS records.

### Support classes

| Class | File | Purpose |
|---|---|---|
| `Log` | `v2/log.py` | thread-aware logging facade (single-process design) |
| `WaitUntil` | `v2/utils.py` | polling helper |
| `retry` | `v2/retry.py` | retry decorator with backoff |

---

## v2 — planned modules

From the roadmap ([v2-sut-plan.md](v2-sut-plan.md)) and the phase-2 design
([deploy-ceph.md](deploy-ceph.md)). **Not yet implemented** — recorded
here so this document stays the single class-model reference.

| module | classes / protocols | role |
|---|---|---|
| `v2/remote/` | `RemoteHost` (Protocol) + SSH implementation | injected remote exec: `run(cmd, sudo, timeout) -> CommandResult`, `upload`, `download`; paramiko-based (new declared dependency) |
| `v2/suts/__init__.py` | `get_sut()` registry | `sut:` section name → adapter class; unknown sections fail fast |
| `v2/suts/<product>/` | `SUTAdapter`, `Deployable`, `Verifiable`, `IntegrationProvider` (Protocols) | per-product config validation/expansion, deploy/teardown, verify, integration expose/consume |
| `v2/suts/ceph/` | `CephSUT` (facade) + `manifest`/`repos`/`registry`/`bootstrap`/`hosts`/`specs`/`clients`/`verify`/`state` modules, `CephDeployState` | cephadm deployment (phase 2); exposes `get_admin_keyring()` — clients never receive the keyring by design |
| wiring engine | `Integration` model + topological ordering | cross-SUT links (`kms`, `openstack-auth`, `rbd-backend`, `object-store`) |
| orchestrator | `provision.py` grows `deploy`/`verify`/`wire`/`all` subcommands | phase sequencing; run inventory (`schema-version: 1`, `suts:` block) as the single source of truth |

Planned product entity models (SRP-thin: state + product accessors only,
all execution through `RemoteHost`): `CephCluster`, `OpenStackCloud`,
`ScaleSystem`, `VaultDeployment`, `GKLMSystem` — one per SUT entity.
