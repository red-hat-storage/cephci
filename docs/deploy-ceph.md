# Module — deploy/ceph (v2, phase 2)

Phase 2 of [v2-sut-plan.md](v2-sut-plan.md): the Ceph SUT adapter — the
milestone that makes v2 the default for Ceph runs. Sibling design doc to
[provision.md](provision.md) (phase 0/1: VM creation).

## Objective

Deploy and verify cephadm-based Ceph clusters on VMs created by
`v2.provision`, using the run inventory as the single source of truth, with
runner-driven SSH (decision D-1) and a deployment state rich enough to
later reconstruct the full v1 `Ceph`/`CephNode` model (decision D-2).

## Requirements

- Consume `runs/<run-id>/inventory.yaml` (nodes with `section: ceph`,
  grouped by `cluster`) — deploy must not need the original SUT config to
  know the topology.
- Build sources, mirroring v1: internal compose, CDN (released), upstream
  — via a ported build-manifest resolver.
- Container registry authentication, including multi-registry
  podman auth files and the `--container-auth-json` vs `--registry-json`
  capability split across cephadm versions.
- cephadm bootstrap with: custom image pin, `ceph.conf` config, dashboard
  user/password/TLS, `--mon-ip` resolution, IBM license acceptance (≥ 9.1).
- Host management: distribute the cephadm public key, `orch host add` with
  labels derived from VM `roles`.
- Service deployment: declarative service specs (osd, mon, mgr, rgw, mds,
  nfs, ...) plus arbitrary `ceph orch apply` placements.
- Client configuration for `clients` sections — packages only. Clients are
  cluster-independent and never receive the admin keyring by design; test
  cases fetch it explicitly via the adapter's `get_admin_keyring()`.
- Verification: `ceph health` → `HEALTH_OK`, `ceph orch ls` matching the
  requested services, OSD count sanity.
- Deployment state recorded back into the run inventory (re-runnable
  `deploy`, consumable `verify`, and input for the phase-6 v1 bridge).

## Scope / non-goals (phase 2)

- **cephadm only.** No ceph-ansible, no iSCSI gwcli-based deployment, no
  cephadm-ansible playbook path (the `cephadm-ansible:` branch in v1
  bootstrap is not ported).
- **No upgrades.** The `UpgradeMixin` flows are a follow-up; the config
  schema reserves the keys.
- Multiple named clusters per run are supported (the SUT schema already
  has the cluster level). Client node groups remain cluster-independent
  (see decision 1 below).

## Design

### Adapter layout (SRP: one concern per module)

```text
v2/suts/
  __init__.py            # get_sut() registry (phase 0)
  ceph/
    __init__.py          # CephSUT — thin facade implementing the adapter protocol
    state.py             # CephDeployState (inventory suts.ceph.<name> block)
    manifest.py          # build source resolution        (ports CephTestManifest)
    repos.py             # tool repo + package setup       (ports setup_repos/install)
    registry.py          # registry auth                  (ports utility/registry_auth)
    bootstrap.py         # cephadm bootstrap execution    (ports BootstrapMixin.bootstrap)
    hosts.py             # orch host add + labels         (ports Host.add_hosts)
    specs.py             # service spec generation + apply (ports GenerateServiceSpec/Orch.apply_spec)
    clients.py           # client node configuration      (ports test_client.py)
    verify.py            # health + service verification  (ports check_health)
```

`CephSUT` itself only sequences the steps; all remote interaction goes
through the injected `RemoteHost` (phase 1) — no adapter module opens a
connection itself (DIP). All modules are unit-testable with a fake
`RemoteHost` that records commands.

### Dependencies on phase 1 (`v2/remote/`)

Phase 2 codes against this assumed surface:

```python
class RemoteHost(Protocol):
    def run(self, cmd: str, *, sudo: bool = False, timeout: int = 0) -> CommandResult: ...
    def upload(self, src: str, dst: str) -> None: ...
    def download(self, src: str, dst: str) -> None: ...
```

`CommandResult` carries `exit_code`, `stdout`, `stderr`. Long-running
bootstrap (600s) needs a `timeout` honored by the exec layer. Work can
start in parallel with phase 1 by developing against a fake.

### Declarative deploy config

v1 suites express deployment as imperative steps
(`bootstrap → add_hosts → apply osd → apply mon → ...`). v2 keeps a
declarative form as primary, with the imperative form as an escape hatch:

```yaml
sut:
  ceph:
    - name: c1
      nodes: [...]                       # unchanged node-group shape
      deploy:
        method: cephadm                  # adapter-validated; only value today
        build:
          type: compose | cdn | released | upstream
          base-url: <compose url>        # compose only
          rhbuild: "7.1"
        image: <optional container image pin>
        registry:
          url: registry.redhat.io
          auth: podman-auth | json | none
        mon-ip: node1                    # default: first mon-role node
        dashboard: {user: admin, password: ..., tls: true}
        config: {global: {...}}          # ceph.conf sections
        services:
          osd: {all-available-devices: true}
          mon: {placement: {label: mon}}
          rgw: {name: rgw.1, placement: {label: rgw}}
        steps: []                        # escape hatch: v1-style imperative steps
  clients:
    - name: clients
      role: [client]
      ...
```

Validation fails fast — before any node is touched — on unknown `method`,
missing `build` keys, or unknown service names.

**Clients are independent of any cluster.** A `clients` node group
receives client packages only — no keyring, no `ceph.conf`. A node
carrying the `client` role *inside* a ceph cluster's node groups is added
as a host of that cluster with the `client` label — still without the
keyring. Test cases that need the admin keyring call
`CephSUT.get_admin_keyring()` at runtime.

### Execution flow

For each `ceph` cluster in the inventory:

1. **Resolve build manifest** (`manifest.py`) — compose URL → repo +
   container image; CDN → released version; upstream → community repos.
   Pure computation, no node access; fail fast on invalid combinations
   (including the v1 downgrade guard for baseline-pinned upgrades).
2. **Repos + cephadm install** (`repos.py`) — set the tool repo on every
   node of the cluster, install `cephadm` (with the version pinning the
   manifest dictates).
3. **Registry auth** (`registry.py`) — write the podman auth file /
   registry-json on the installer node (credentials from the secrets
   file's `registries:` block); feature-detect
   `--container-auth-json` support **once** and cache it (v1 re-detects
   inline; the logic is ~200 lines and the single most error-prone part
   of the flow — isolating it is the main unit-test payoff).
4. **Bootstrap** (`bootstrap.py`) — construct and run the cephadm
   bootstrap command on the installer node (first node with a `mon` or
   `installer` role). `--mon-ip` resolves directly from `VMRecord.ip`
   (IPv6 per record when configured) — no node-name lookup needed, unlike
   v1's `get_node_by_id` dance.
5. **Hosts** (`hosts.py`) — read the cephadm-generated public key from
   the installer, distribute to all cluster nodes, `ceph orch host add`
   each with labels from its `VMRecord.roles`. Nodes with the `client`
   role are added the same way, with the `client` label — but receive no
   keyring.
6. **Services** (`specs.py`) — render service specs from the declarative
   `services:` map, `ceph orch apply` each, wait for convergence.
7. **Verify** (`verify.py`) — `ceph health` until `HEALTH_OK` (timeout),
   `ceph orch ls` vs requested services, OSD count vs attached data
   volumes.
8. **Clients** (`clients.py`) — for `clients` node groups: install
   `ceph-common` and the requested client packages only. No keyring or
   `ceph.conf` is copied by design; `CephSUT.get_admin_keyring()` exposes
   the keyring to test cases on demand.
9. **Record state** (`state.py`) — write the `suts.ceph.<name>` block
   into the run inventory.

Steps 1–8 per cluster run sequentially (bootstrap ordering matters);
multiple clusters may proceed in parallel via the existing thread pool.

### Deploy state (inventory)

```yaml
schema-version: 1
suts:
  ceph:
    c1:
      deployed: true
      fsid: <uuid>
      rhbuild: "7.1"
      build: {type: compose, base-url: ...}
      image: <image ref used>
      registry: {url: ..., auth: podman-auth}
      hosts: [{name: k3x9qmzr-c1-mons-00, labels: [mon, mgr], ip: ...}]
      services: {osd: 6, mon: 3, rgw: 1}
      dashboard: {user: admin, password: <generated, stored here>}
```

This block is what `verify` re-checks and what the phase-6 bridge will use
to reconstruct `Ceph`/`CephNode` objects. Dashboard credentials are
generated at bootstrap and stored in the cluster's state object — never
sourced from the secrets file.

## Port map (v1 → v2 traceability)

| v1 component | v2 home | notes |
|---|---|---|
| `cephci/utils/build_info.py` `CephTestManifest` | `suts/ceph/manifest.py` | pure logic, ports cleanly |
| `ceph/utils.py` `setup_repos` + prereq | `suts/ceph/repos.py` | drops the ansible-era branches |
| `utility/registry_auth.py` | `suts/ceph/registry.py` | add feature-detect caching |
| `ceph/ceph_admin/bootstrap.py` `BootstrapMixin.bootstrap` | `suts/ceph/bootstrap.py` | see simplifications below |
| `ceph/ceph_admin/host.py` `Host.add_hosts` | `suts/ceph/hosts.py` | labels from `VMRecord.roles` |
| `ceph/ceph_admin/helper.py` `GenerateServiceSpec` | `suts/ceph/specs.py` | |
| `ceph/ceph_admin/orch.py` `apply_spec`/`op` | `suts/ceph/specs.py` | only the apply path; no `Orch` god-interface |
| `tests/test_client.py` logic | `suts/ceph/clients.py` | admin-keyring copy dropped by design; `get_admin_keyring()` accessor added |
| `Ceph.check_health` / `osd_check` | `suts/ceph/verify.py` | |

### Deliberate simplifications

- Drop the 5.1/5.2 `--yes-i-know` hack; keep IBM ≥ 9.1
  `--automatically-accept-license` and the call-home accept.
- `--mon-ip` from `VMRecord.ip` directly — no cluster-object name lookup.
- No `CephAdmin`/`Orch` mixin stack: each verb is a function on its
  module, called by the facade. No service wrapper inherits 13 mixins.
- Registry feature detection runs once per deploy, not per command.

## CLI

```console
python -m v2.provision --profile P --sut S create          # phase 0/1 (exists)
python -m v2.provision --run-id R deploy                   # phase 2 (this doc)
python -m v2.provision --run-id R verify
python -m v2.provision --run-id R all                      # create + deploy + verify
python -m v2.provision --run-id R delete                   # exists
```

`deploy`/`verify` read `runs/<run-id>/inventory.yaml` (`--inventory` to
override) and update it in place. `--sut` is not required for `deploy` —
the inventory is the source of truth.

## Work items

| item | module | depends on |
|---|---|---|
| `CephDeployState` model + inventory read/write | `suts/ceph/state.py` | — |
| Build manifest resolver + tests | `suts/ceph/manifest.py` | — |
| Registry auth module + tests (fake `RemoteHost`) | `suts/ceph/registry.py` | phase 1 protocol |
| Bootstrap module + CLI-construction tests | `suts/ceph/bootstrap.py` | manifest, registry, repos |
| Hosts + spec modules + tests | `suts/ceph/hosts.py`, `specs.py` | bootstrap |
| Verify module + tests | `suts/ceph/verify.py` | bootstrap |
| Client configuration + `get_admin_keyring()` accessor | `suts/ceph/clients.py` | bootstrap |
| `CephSUT` facade + `deploy`/`verify`/`all` CLI wiring | `suts/ceph/__init__.py`, `provision.py` | all above |
| End-to-end run on `cloud-ibm` + `openshift-rh` | — | all above |

## Decisions (2026-11-29)

1. **Clients are cluster-independent** — client node groups receive client
   packages only and never the admin keyring. A node with the `client`
   role inside a ceph cluster is added as a host of that cluster with the
   `client` label — still without the keyring. Test cases requiring the
   admin keyring call `CephSUT.get_admin_keyring()` explicitly.
2. **Dashboard credentials** — generated at bootstrap and stored in the
   cluster's state object (the run inventory `suts.ceph.<name>` block);
   never sourced from the secrets file.
3. **Inventory schema versioning** — the run inventory carries a top-level
   `schema-version:` (starting at `1`) from phase 2 onward.
4. **Registry credentials** — live in the v2 secrets file under a
   `registries:` block (replacing v1's runner-local `~/.cephci.yaml`).
