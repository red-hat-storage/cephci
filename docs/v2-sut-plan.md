# v2 evolution plan — multi-product systems under test

Status: **draft for discussion**. Companion docs: [provision.md](provision.md)
(current v2 design), [classes.md](classes.md) + [solid-assessment.md](solid-assessment.md)
(v1 lessons that shape this plan).

## Objective

Make v2 the default cephci framework and extend it from "provision Ceph
clusters" to a **multi-product SUT framework** where each product is a
first-class entity, like Ceph is today:

| product | what it is in the environment |
|---|---|
| Ceph | storage system under test (clusters, clients) |
| IBM Storage Scale | parallel filesystem SUT (its own clusters: gui/nsd/protocol nodes); Ceph ↔ Scale interoperability is a hard requirement (zipper) |
| OpenStack | integration-testing entity — a deployed cloud (Keystone, Cinder, Glance, Nova, ...) that consumes Ceph as its storage backend: block, image, and object |
| Vault | secrets/KMS — SUT and an encryption-key provider for Ceph/Scale |
| GKLM | IBM Guardium Key Lifecycle Manager — KMIP key manager for encrypted deployments |

None of these may be special-cased inside the orchestrator. Each is a
registered **SUT adapter** owning its config schema, entity model,
deployment strategy, and lifecycle verbs.

## Where v2 stands today

Grounded in the current code:

- `v2/provision.py` is infrastructure-only: expand SUT config → `VMSpec`
  list → compute drivers → `runs/<run-id>/inventory.yaml`. There is **no
  deploy phase** and **no remote execution layer** — v2 cannot yet install
  anything on the VMs it creates.
- `VMSpec.section` / `VMRecord.group` are already product-agnostic strings;
  the SUT doc already anticipates `scale` sections with the cluster level.
  Sections are, however, free-form: nothing validates product-specific
  schema (roles, groups) today.
- Compute drivers are product-agnostic (`create_vm`/`delete_vm`) — a sound
  foundation that must not change.
- The v2 drivers deliberately preserve the v1 `CephVMNode` property
  surface — the bridge that lets v1's `CephNode`/`Ceph` domain model run on
  v2-created nodes.
- The top-level `compute/` modules still hold the full v1 driver
  implementations; converting them into facades re-exporting from
  `v2.compute` is **pending work** on this branch.

## Design principles (carried from the SOLID assessment)

1. **SRP** — one entity class per product concern; no `CephNode`-style god
   classes. The orchestrator orchestrates; adapters own product knowledge.
2. **OCP** — adding a product (or a provider) means *registering* a module,
   never editing the orchestrator (v1's `CephObjectFactory` if/elif lesson).
3. **LSP** — every adapter satisfies an explicit `Protocol`; contracts are
   type-checked, not remembered (v1's untyped `CephVMNode*` seam lesson).
4. **ISP** — small, role-specific protocols: deployment, verification, and
   wiring are separate capabilities, not one fat interface (v1's `Orch`
   13-mixin lesson).
5. **DIP** — the orchestrator depends on adapter/protocol abstractions;
   SDK clients and SSH connections stay behind driver/exec boundaries so
   the flow is testable without real infrastructure.

## Target architecture

```text
                    ┌──────────────────────────────────────────────┐
                    │  v2 CLI  (create | deploy | wire | verify |  │
                    │           delete | all)                       │
                    └───────────────────┬──────────────────────────┘
                                        │
                    ┌───────────────────▼──────────────────────────┐
                    │  orchestrator (v2/provision.py)              │
                    │  - phase sequencing, dependency ordering     │
                    │  - run inventory (single source of truth)    │
                    └───┬───────────────┬───────────────┬──────────┘
                        │               │               │
             ┌──────────▼───┐   ┌───────▼──────┐   ┌────▼─────────┐
             │ SUT registry │   │ wiring engine │   │ compute      │
             │ get_sut(name)│   │ (cross-SUT    │   │ drivers      │
             └──────────┬───┘   │  links)       │   │ (unchanged)  │
                        │       └───────────────┘   └──────────────┘
        ┌───────────────┼───────────────────────────────────────┐
        │               │               │               │       │
   ┌────▼────┐   ┌──────▼─────┐  ┌─────▼──────┐  ┌─────▼────┐ ┌─▼─────┐
   │ ceph    │   │ scale      │  │ openstack  │  │ vault    │ │ gklm  │
   │ adapter │   │ adapter    │  │ adapter    │  │ adapter  │ │ ...   │
   └────┬────┘   └──────┬─────┘  └─────┬──────┘  └─────┬────┘ └─┬─────┘
        │               │               │               │        │
        └───────────────┴───────┬───────┴───────────────┴────────┘
                                │
                    ┌───────────▼────────────┐
                    │ v2/remote/ exec layer  │
                    │ (SSH, injected — DIP)  │
                    └────────────────────────┘
```

### SUT adapter protocol (ISP: split capabilities)

```python
class SUTAdapter(Protocol):
    name: str                                   # "ceph", "scale", ...

    # config: validate + expand product sections into VM specs
    def validate(self, section: dict, ctx: SutContext) -> None: ...
    def expand(self, section: dict, ctx: SutContext) -> list[VMSpec]: ...

class Deployable(Protocol):                     # implemented by adapters
    def deploy(self, run: RunInventory) -> None: ...
    def teardown(self, run: RunInventory) -> None: ...

class Verifiable(Protocol):
    def verify(self, run: RunInventory) -> None: ...

class IntegrationProvider(Protocol):            # see wiring below
    def expose(self, kind: str, run: RunInventory) -> Integration: ...
    def consume(self, integration: Integration, run: RunInventory) -> None: ...
```

Not every product implements every capability (ISP) — e.g. a plain
`clients` section deploys nothing; Vault exposes `kms`; OpenStack exposes
`openstack-auth`; Ceph consumes both and exposes `rbd-backend` and
`object-store`/`nfs`, which OpenStack and Scale in turn consume.

### SUT registry (OCP)

`v2/suts/__init__.py`, mirroring `get_driver()`:

```python
def get_sut(name: str) -> type: ...
# "ceph" -> v2.suts.ceph.CephSUT, "scale", "openstack", "vault", "gklm"
```

Unknown section under `sut:` becomes a hard `ConfigError` (fail fast),
replacing today's free-form acceptance.

### Configuration schema

Product sections keep the uniform node-group shape (placement, image,
flavor, storage, networks — unchanged), and each adapter validates its own
extra keys (roles, deploy settings):

```yaml
sut:
  ceph:
    - name: c1
      nodes:
        - {name: osds, count: 6, role: [osd]}
        - {name: mons,  count: 3, role: [mon, mgr]}
      deploy:
        method: cephadm            # adapter-validated
        rhbuild: "7.1"
        registry: internal-mirror  # from profile/secrets
  openstack:
    - name: cloud1
      nodes:
        - {name: controllers, count: 1, role: [keystone, mariadb, memcached, rabbitmq]}
        - {name: storage,     count: 1, role: [cinder-volume, glance]}
      deploy: {method: ansible, repo: internal-osp-mirror}
  vault:
    - name: kms
      nodes: [{name: servers, count: 1, role: [vault]}]
      deploy: {method: package, tls: true}
  gklm:
    - name: keymanager
      nodes: [{name: servers, count: 1, role: [gklm, db2]}]
  scale:
    - name: fs1
      nodes:
        - {name: gui,   count: 1, role: [gui]}
        - {name: nsds,  count: 4, role: [nsd]}
        - {name: ces,   count: 2, role: [object, nfs]}
      deploy: {method: installer, repo: internal-scale-mirror}

wiring:                          # topologically ordered by the wiring engine
  - {consumer: ceph/c1,          provider: vault/kms,        kind: kms}
  - {consumer: ceph/c1,          provider: openstack/cloud1, kind: openstack-auth}
  - {consumer: openstack/cloud1, provider: ceph/c1,          kind: rbd-backend}      # Cinder volumes, Glance images
  - {consumer: openstack/cloud1, provider: ceph/c1,          kind: object-store}     # Swift/S3 via Keystone
  - {consumer: scale/fs1,        provider: ceph/c1,          kind: object-store}     # interop (zipper)
```

`wiring` entries express **dependency order**; the orchestrator topologically
sorts deploy → wire so the OpenStack cloud (Keystone) is up before RGW's
Keystone auth is configured, the KMS before encrypted OSDs are created, and
Ceph before the Cinder/Glance backends point at it.

### Run inventory (evolution of inventory.yaml)

The single source of truth across phases — `delete` and re-entrant
`deploy`/`verify` consume it:

```yaml
schema-version: 1
run-id: k3x9qmzr
nodes: [...]                    # VMRecords (unchanged shape)
suts:
  ceph:
    c1: {deployed: true, fsid: ..., hosts: [...], services: {...}}
  vault:
    kms: {deployed: true, address: https://vault-kms...:8200, ...}
integrations:
  - {kind: kms, provider: vault/kms, consumer: ceph/c1, state: wired}
dns: [...]
```

### Remote execution layer (new: `v2/remote/`)

The biggest functional gap. A small, injectable exec abstraction (the DIP
lesson from v1's `CephNode`-owns-paramiko):

```python
class RemoteHost(Protocol):
    def run(self, cmd: str, *, sudo: bool = False, timeout: int = 0) -> CommandResult: ...
    def upload(self, src: str, dst: str) -> None: ...
    def download(self, src: str, dst: str) -> None: ...
```

- Implemented over paramiko (new declared dependency in `v2/pyproject.toml`
  — still within the self-containment rule: stdlib + SDKs).
- Constructed from `VMRecord` + the inventory's `ssh` block; never
  instantiated inside product adapters (they receive `RemoteHost`s).
- Unit-testable behind a fake; adapters' deploy logic must be exercisable
  without real VMs.

## Product adapter notes

| product | entity model | deployment strategy | verification |
|---|---|---|---|
| Ceph | `CephCluster` (spec → fsid, hosts, services) | cephadm over SSH (port of v1 `ceph_admin` flow behind the adapter) | `ceph health` / `ceph orch ls` |
| Scale | `ScaleSystem` (gui/nsd/protocol node sets, filesystem name) | Storage Scale rpms + installer on VMs | `mmlsfs`, GUI health API; Ceph ↔ Scale interop scenarios (zipper) |
| OpenStack | `OpenStackCloud` (services, endpoints, admin creds) | ansible on VMs from internal OSP mirrors — Keystone, Cinder, Glance, Nova plus supporting mariadb/memcached/rabbitmq roles | `openstack token issue`; create/attach a Cinder volume and upload a Glance image against the Ceph backend; object PUT/GET via Keystone-authenticated Swift/S3 |
| Vault | `VaultDeployment` (address, seal state) | package install (HashiCorp repo) or helm; optional HA | `vault status` |
| GKLM | `GKLMSystem` (server, DB2, license state) | IBM installer over SSH; license/repo from secrets | REST admin/health endpoint |

Product entity models stay deliberately thin: state + product-specific
accessors only (SRP). All command execution goes through `RemoteHost`;
no product adapter opens a socket itself (DIP).

## Phasing

| phase | deliverable | notes |
|---|---|---|
| 0 | SUT registry + section validation; `ceph`/`clients`/`scale` registered; behavior unchanged | pure refactor of `expand_sut`; makes the free-form seam typed |
| 1 | `v2/remote/` exec layer + run-inventory v2 (`suts:` block) | unblocks everything deploy-related |
| 2 | Ceph `deploy`/`verify` (port cephadm flow from v1 `ceph_admin`) | **the milestone that makes v2 the default** for Ceph runs — detailed in [deploy-ceph.md](deploy-ceph.md) |
| 3 | wiring engine + Vault adapter and `kms` integration | simplest product; proves the wiring engine |
| 4 | OpenStack entity: Cinder/Glance `rbd-backend` + RGW `object-store` integration (block **and** object) | the classic cephci OpenStack integration suites become v2 consumers |
| 5 | Scale (Ceph interop for zipper) and GKLM adapters | gated on internal repos/licenses |
| 6 | v1 bridge: reconstruct the **full** `Ceph`/`CephNode` object model from the run inventory so existing suites run unmodified; then migrate suites incrementally | the preserved `CephVMNode` contract is the entry point |

## Decisions (2026-11-29)

1. **Deployment execution context** — runner-driven SSH via `v2/remote/`
   (no agents, no ansible-on-node). Keeps v2 self-contained.
2. **v1 bridge depth** — reconstruct the **full** `Ceph`/`CephNode` object
   model from the run inventory so existing suites run unmodified.
3. **OpenStack scope** — OpenStack is an integration-testing *entity*: a
   deployed cloud whose services consume Ceph as their storage backend.
   Both block (Cinder/Glance) and object (Swift/S3 via Keystone-
   authenticated RGW) integration are in scope. Keystone is a service
   *within* the OpenStack entity, not a standalone SUT.
4. **Scale scope** — a standalone SUT entity deployed on VMs (no OCP
   operator variant); Ceph ↔ Scale interoperability is required for
   zipper.

## Open questions

1. **OpenStack deployment method** — ansible from internal mirrors vs
   packstack; and the minimal service set the integration suites need
   beyond keystone/cinder/glance/nova.
2. **Object integration shape** — RGW behind a Swift proxy,
   Keystone-authenticated S3, or both?
3. **zipper interop scenarios** — which Ceph ↔ Scale interactions must the
   framework support (e.g., S3 cloud tiering, data mobility, shared
   access)?
4. **Media and licensing** — internal mirrors for OpenStack repos, Scale
   rpms, GKLM installer + license: credentials in secrets, mirror topology
   in the profile, repo selection in the SUT config (same split as
   compute today) — confirm.
5. **GKLM availability** — image/repo/license source and whether a
   containerized GKLM exists for lab use.
