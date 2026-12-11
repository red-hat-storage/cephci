# Module - provision (v2)

## Objective

Introduce `provision.py` that creates (and deletes) the system under test
environment. It is a v2 module — no backward compatibility with the current
`ceph/utils.py` node-creation flow is required — but it **leverages the
proven low-level drivers** from `compute/` (carried as extended copies
under `v2/compute/`; the `compute/` facade re-export is pending).

The new implementation lives under `v2/`:

```
v2/
  README.md               # intention and architecture overview
  provision.py            # CLI entry point and orchestration
  config.py               # config loading, validation, SUT expansion
  exceptions.py           # ConfigError / ProvisionError
  log.py                  # logging facade
  retry.py                # retry decorator with backoff
  utils.py                # WaitUntil helper
  compute/
    __init__.py           # VMSpec/VMRecord model, driver registry, quantities
    exceptions.py         # driver exceptions (NodeError, ...)
    ibm_vpc.py            # IBM Cloud VPC driver + IBMVPCDriver adapter
    openshift.py          # KubeVirt driver + OpenShiftDriver adapter
  examples/               # templates: secrets, profiles, SUT config, inventory
conf/compute/             # provider/driver profiles (top-level conf/)
```

The v2 package is **self-contained**: it imports only the standard library
and external provider SDKs (ibm-vpc, kubernetes, requests, yaml). The
drivers live under `v2/compute/` as extended copies of the low-level
drivers; the top-level `compute/` modules still hold the v1
implementations and are *planned* to become facades re-exporting from
`v2.compute` (**pending**) while keeping the orchestration-flow helpers
(osp-cred validation, `conf/ocpvirt` templates, `--custom-config`
processing), so existing entry points are unaffected.

## Requirements

- IBM Cloud (`cloud-ibm`)
  - Create virtual machines
    - Support customization of instance type (OS, RAM, CPU)
    - VM placement support across the datacenters in the same VPC
    - Count — number of instances of the same type to create
  - Multiple network support (attach more than one existing subnet)
  - Cloud-init — common template, node group can override if required
  - Create DNS entries
  - Support override of VPC profile from the known list
- OpenShift Virtualization (`openshift-rh`)
  - Create virtual machines
  - Cloud-init
  - Multiple network support
  - Support override of namespace
- Support delete of the created test environment
- Support VM image override
- Support multiple providers (one provider per run; the SUT schema is
  provider-aware so the same SUT config deploys on any known provider)

## Scope

The drivers create virtual machines, block storage, and attach **existing**
networks. They place the virtual machines as requested by the end user.

The drivers will **not** create networks, VPCs, subnets, or DNS zones. Only
existing networks are attached to newly created virtual machines, and DNS
records are created in an existing DNS zone.

DNS record creation is an IBM Cloud capability only. OpenShift Virtualization
VMs are addressed by VM name within the namespace; no DNS entries are created
for them.

## Design

### Architecture

`provision.py` is a thin orchestrator. It performs no provider API calls
itself:

1. Load and validate configuration (secrets, provider profile, SUT config).
2. Expand node groups into per-VM `VMSpec` objects (count, placement,
   image resolution, cloud-init resolution).
3. Hand each `VMSpec` to the provider adapter selected by the profile.
4. Collect the resulting `VMRecord` objects and write the inventory file.

`v2/compute/` defines a minimal driver protocol; each provider module pairs
the low-level VM driver with an adapter that translates `VMSpec` into the
driver's `create()` parameters:

```python
class ComputeDriver(Protocol):
    def create_vm(self, spec: VMSpec) -> VMRecord: ...
    def delete_vm(self, ref: VMRecord) -> None: ...
```

- `v2/compute/ibm_vpc.py` — `CephVMNodeIBM` driver plus `IBMVPCDriver`
  adapter; `create()` accepts `node_name, image_name, network_name,
  private_key, vpc_name, profile, zone_name, size_of_disks, no_of_volumes,
  userdata`.
- `v2/compute/openshift.py` — `CephVMNodeOCP` driver plus
  `OpenShiftDriver` adapter; supports root disk sizing, extra data volumes,
  and namespace from credentials.

### Provider resolution

The provider is determined by the `provider:` field of the profile passed via
`--profile <filename in conf/compute/>` (filename without extension).

Canonical provider names (used consistently in profiles, secrets, and SUT
config):

| provider         | driver                        |
|------------------|-------------------------------|
| `cloud-ibm`      | `v2/compute/ibm_vpc.py`       |
| `openshift-rh`   | `v2/compute/openshift.py`     |

The SUT config may carry keys for several providers (`flavor`, `placement`,
`networks` are provider-keyed). Only the active provider's keys are read;
all others are ignored. This lets one SUT config deploy on any provider.

### Run ID and naming convention

- Every `create` run has a `run-id`: `--run-id` if given, else a randomly
  generated 8-character lowercase alphanumeric string (e.g. `k3x9qmzr`).
  If the generated id collides with an existing run directory, regenerate.
- VM names are deterministic: `<run-id>-<cluster-name>-<node-group-name>-<index>`
  for node groups inside a named cluster, `<run-id>-<node-group-name>-<index>`
  otherwise, where index is zero-padded to the count width
  (e.g. `k3x9qmzr-ceph-osds-03`).
- DNS FQDN (IBM Cloud only): `<vm-name>.<dns.zone>`.
- The run directory is `runs/<run-id>/`; the inventory is written to
  `runs/<run-id>/inventory.yaml` unless `--output` is given.

### Placement

`placement` in the SUT config is a zone **key** from the profile's
`datacenters` map (e.g. `zone-1`), keyed by provider:

```yaml
placement:
  cloud-ibm: zone-2
```

- When omitted, the node group's VMs are **spread round-robin across all
  datacenters** listed in the profile.
- When the count is not divisible by the number of zones, remaining VMs are
  distributed round-robin.
- Validation fails if a placement key is not present in the profile's
  `datacenters` map.

### Image resolution

The profile's `images:` map defines known image keys with `images.default`
as the fallback. Precedence (highest wins):

1. Node group `image` in the SUT config (a suite-pinned image is never
   silently changed by a CLI override)
2. CLI `--image <key>`
3. Profile `images.default`

Validation fails if the resolved key is not present in the profile's
`images` map.

### Cloud-init

- The profile's `vm.userData.default` is the common cloud-config template.
- A node group may set `userData` in the SUT config. This **replaces** the
  profile default entirely (no merging) — the node group supplies the
  complete cloud-config document. The workflow for variation is
  copy-and-edit.
- The SUT config must not embed SSH public keys; the orchestrator injects
  the keypair from the secrets file into the cloud-config `users` section.

### Networks

- The profile's `networks` map defines, per zone key, named network roles
  (e.g. `default`, `cluster`, `virtual`) resolved to existing subnet names.
  The role names are free-form; `default` is the conventional primary.
- A node group selects networks by role, keyed by provider:
  `networks: {cloud-ibm: [default, virtual]}`. The first entry is the
  primary interface.
- When omitted, `[default]` is used.
- Validation fails if a referenced role is not defined for the placement
  zone.

### Storage

```yaml
storage:
  boot:
    size: 100Gi        # boot/root disk size
  data:                # extra block volumes
    size: 30Gi
    count: 6
```

- `storage` is optional; `boot` defaults to the provider's default root disk
  size, `data` defaults to none.
- Sizes use Kubernetes-style quantity strings (`30Gi`, `500G`, `1Ti`).

### OpenShift namespace and storage class

The `namespace` (project for VMIs) and `storage-class` (for data volumes)
are profile keys — they are lab topology, not credentials. Authentication
(`token`+`server`, or a `kubeconfig` path with optional `context`) comes
from the secrets file.

### Delete model

`create` emits an inventory file recording every resource created. `delete`
primarily consumes this file (VMs/VMIs, volumes, DNS records, in reverse
order of creation). If the inventory is missing or incomplete, `delete`
falls back to name-pattern matching (`<run-id>-*`) reusing the logic in
`utility/ibm_vm_cleanup.py`, `utility/ibm_volume_cleanup.py`, and
`utility/ibm_dns_cleanup.py`.

### Validation

Fail fast, before any resource is created, when:

- The SUT config references a zone key, network role, or image key not
  present in the profile.
- The SUT config references a flavor/profile name not known to the provider.
- Required secrets for the active provider are missing.
- A node group has `count < 1` or invalid quantity strings.

## CLI

```
python -m v2.provision --profile <name> --sut <path> [options] create | delete
```

| option        | description                                              |
|---------------|----------------------------------------------------------|
| `--profile`   | provider profile name (file in `conf/compute/`, no extension) — required |
| `--sut`       | path to the SUT config (required for `create`)           |
| `--secrets`   | path to secrets file; default `~/.config/cephci/secrets.yaml` |
| `--image`     | image key fallback for node groups that don't pin one    |
| `--run-id`    | run identifier; default: random 8-character lowercase alphanumeric string |
| `--output`    | inventory output path; default `runs/<run-id>/inventory.yaml` |
| `--inventory` | inventory file for `delete` (default: `runs/<run-id>/inventory.yaml`) |

`delete` accepts `--run-id` (or `--inventory`) and removes everything
recorded for that run.

## Configuration schemas

### secrets.yaml

Location: `~/.config/cephci/secrets.yaml` or `--secrets <path>`.
Template: [v2/examples/secrets.yaml.example](../v2/examples/secrets.yaml.example)

| key | provider | description |
|-----|----------|-------------|
| `compute.ssh.private` / `compute.ssh.public` | all | paths to the SSH keypair injected into every VM |
| `compute.providers.cloud-ibm.api.access-key` | cloud-ibm | IBM Cloud API key |
| `compute.providers.cloud-ibm.api.resource-group` | cloud-ibm | resource group UUID |
| `compute.providers.cloud-ibm.dns.id` | cloud-ibm | DNS Services server UUID owning `dns.zone` |
| `compute.providers.openshift-rh.token` + `server` | openshift-rh | service account bearer token and API server URL |
| `compute.providers.openshift-rh.kubeconfig` (+ `context`) | openshift-rh | optional path to a kubeconfig file; replaces token+server and carries its own CA |
| `compute.providers.openshift-rh.ssl-ca-cert` / `certificate-authority-data` | openshift-rh | optional CA for a custom signer (token auth only) |

The secrets file holds sensitive information and identifiers only. Lab
topology settings (default disk sizes, access modes, network hints) belong
in the provider profile.

### Driver profile

Location: `conf/compute/<name>.yaml`; selected by `--profile <name>`.
Templates: [v2/examples/profile-cloud-ibm.yaml](../v2/examples/profile-cloud-ibm.yaml),
[v2/examples/profile-openshift-rh.yaml](../v2/examples/profile-openshift-rh.yaml)

| key | provider | description |
|-----|----------|-------------|
| `provider` | all | canonical provider name (`cloud-ibm`, `openshift-rh`) |
| `api-endpoint` | cloud-ibm | IBM VPC regional endpoint |
| `vpc-name` | cloud-ibm | existing VPC for the VMs |
| `ssh-key` | cloud-ibm | SSH key name registered in IBM Cloud |
| `security-group` | cloud-ibm | optional; omit for the VPC default |
| `dns.zone` | cloud-ibm | existing DNS zone for per-VM A records |
| `namespace` | openshift-rh | project for VMIs |
| `storage-class` | openshift-rh | storage class for data volumes |
| `access-modes` | openshift-rh | optional; DataVolume accessModes (default `ReadWriteOnce`) |
| `root-disk-size` | openshift-rh | optional; default root disk size when a node group sets no `storage.boot.size` |
| `network-cidr` | openshift-rh | optional; subnet hint for cephadm public_network (/24 of the guest IP assumed otherwise) |
| `insecure-skip-tls-verify` | openshift-rh | optional; `true` disables API server TLS verification for either auth path |
| `datacenters` | cloud-ibm | zone-key → zone map; keys referenced by SUT `placement` |
| `networks` | all | per-zone (cloud-ibm) or flat (openshift-rh) role → network/subnet name map |
| `vm.profile` | all | default instance profile (IBM VPC profile or cluster instancetype) |
| `vm.userData.default` | all | common cloud-config template (see Cloud-init above) |
| `images` | all | image-key → image name/source map; `default` is the fallback |

### System under test config

Location: anywhere; passed as `--sut <path>`.
Template: [v2/examples/sut-ceph.yaml](../v2/examples/sut-ceph.yaml)

Every section under `sut:` (e.g. `ceph`, `clients`, `scale`) is a **list of
node groups** with a uniform shape. Sections whose domain supports multiple
named instances — `ceph` (multiple clusters) and `scale` (multiple filesystem
clusters) — group their node groups under a **cluster** level:

```yaml
sut:
  <section>:
    - name: <cluster-name>        # cluster level (ceph, scale)
      placement: <defaults>       # optional defaults for all node groups
      image: <defaults>
      nodes:
        - <node-group>
        - <node-group>
```

The cluster level carries `name` plus optional `placement`/`image` defaults
that node groups inherit unless they set their own. Sections without the
cluster level (`clients`) are flat lists of node groups.

| field       | type                | default            | description                                    |
|-------------|---------------------|--------------------|------------------------------------------------|
| `name`      | string              | required           | node group name; used in VM names              |
| `count`     | int                 | `1`                | number of VMs to create                        |
| `role`      | list of strings     | `[]`               | roles assigned to every VM in the group        |
| `placement` | provider-keyed map  | cluster default, else spread | zone key from the profile's `datacenters` |
| `image`     | string              | cluster default, else CLI/profile | image key; overrides CLI and profile default |
| `compute.flavor` | provider-keyed map | profile `vm.profile` | provider instance profile, or `cpu`/`ram` (openshift-rh only) |
| `storage`   | map                 | provider defaults  | `boot.size`, `data.size`, `data.count`         |
| `networks`  | provider-keyed list | `[default]`        | network roles from the profile's `networks`    |
| `userData`  | string              | profile default    | full cloud-config; replaces `vm.userData.default` |

A complete example — multiple ceph clusters, flat client groups, a scale
section, and multi-network node groups — lives in
[v2/examples/sut-ceph.yaml](../v2/examples/sut-ceph.yaml).

### Inventory output — runs/<run-id>/inventory.yaml

Emitted by `create`; consumed by `delete` and by downstream deploy/test
phases. Sample: [v2/examples/inventory.example.yaml](../v2/examples/inventory.example.yaml)

## Driver work items

| item | driver | status |
|------|--------|--------|
| Multi-NIC attach | `v2/compute/ibm_vpc.py` | done — `create()` accepts `additional_network_names` (extra interfaces beyond the primary) |
| Boot volume sizing | `v2/compute/ibm_vpc.py` | done — `create()` accepts `boot_volume_size` (GiB) |
| Optional security group | `v2/compute/ibm_vpc.py` | done — `group_access=None` uses the VPC default security group |
| Multi-network attach | `v2/compute/openshift.py` | done — `create()` accepts `additional_networks` (extra Multus bridge interfaces) |
| Root disk size override | `v2/compute/openshift.py` | done — `create()` accepts `root_disk_size` |
| Data volumes | `v2/compute/openshift.py` | already supported — v2 adapter pre-creates blank DataVolumes and attaches by name |
| Namespace override | `v2/compute/openshift.py` | done — v2 adapter merges profile `namespace` over the secrets default |
| DNS create/delete | `v2/compute/ibm_vpc.py` | already supported |
| Pattern-based cleanup fallback | `v2/compute/*` adapters | done — `delete_by_pattern(run_id)` implemented per provider |

All driver extensions are backward compatible: new parameters are optional
and the legacy `ceph/utils.py` flow is unaffected.
