# cephci v2 — provisioning

## Intention

The current node-creation flow in `ceph/utils.py` grew organically: provider
logic, credentials handling, and test-suite intent are interleaved, and
every new requirement (placement, multi-network, image pinning) touches the
same monolith. v2 is a clean-slate rewrite of the **environment provisioning**
step with three goals:

1. **Declarative systems under test.** A suite describes *what* it needs —
   node groups, counts, roles, flavors, storage, placement — not *how* to
   create it. The same SUT config deploys on any supported provider because
   provider-specific fields are provider-keyed.
2. **One driver protocol, many providers.** Providers differ only in a thin
   adapter that translates a fully resolved `VMSpec` into provider API
   calls. Adding a provider means adding an adapter, not editing an
   orchestrator.
3. **Fail fast, clean up reliably.** All configuration is validated before
   a single resource is created; every `create` emits an inventory that
   `delete` consumes, so environments never leak.

v2 intentionally has **no backward compatibility** with the current flow —
it is a parallel module (`v2/`) that builds on the proven low-level
drivers from `compute/` (carried as extended copies under `v2/compute/`).
The legacy entry points are untouched while v2 matures.

## Scope

The drivers create virtual machines, block storage, and attach **existing**
networks. They do **not** create networks, VPCs, subnets, or DNS zones.
DNS records (IBM Cloud only) are created in an existing zone. One provider
per run; delete support for everything created.

## Architecture

```
                 configuration (validated, then expanded)
 .------------.  .---------------------------.  .------------------.
 | secrets    |  | provider profile          |  | SUT config       |
 | (who)      |  | conf/compute/<name>.yaml  |  | (--sut <path>)   |
 |            |  | (where)                   |  | (what)           |
 '-----+------'  '-------------+-------------'  '--------+---------'
       |                       |                         |
       '-------.               |               .---------'
               v               v               v
            v2/config.py  —  load, validate, expand into VMSpec list
               |
               v
            v2/provision.py  —  thin CLI orchestrator (no provider calls)
               |                 parallel create, inventory write,
               |                 inventory/pattern-based delete
               v
            v2/compute/  —  ComputeDriver protocol + registry
               |                    |
               +-- ibm_vpc.py       +-- openshift.py
               |   IBMVPCDriver     |   OpenShiftDriver
               |   (cloud-ibm)      |   (openshift-rh)
               v                    v
            CephVMNodeIBM        CephVMNodeOCP
            (low-level drivers carried in v2/compute/;
             the compute/ facade re-export is pending)
```

| module            | responsibility |
|-------------------|----------------|
| `provision.py`    | CLI (`create` / `delete`), parallel VM creation, inventory emission |
| `config.py`       | loading + validation of secrets/profile/SUT; SUT expansion into `VMSpec`s |
| `compute/`        | `VMSpec`/`VMRecord` models, `ComputeDriver` protocol, provider registry |
| `compute/ibm_vpc.py`, `compute/openshift.py` | per-provider adapter + low-level driver (`IBMVPCDriver`/`CephVMNodeIBM`, `OpenShiftDriver`/`CephVMNodeOCP`) |
| `log.py`, `retry.py`, `utils.py`, `exceptions.py` | logging facade, retry-with-backoff, `WaitUntil`, typed errors |

Key data flow: `expand_sut()` turns the SUT config into a flat list of
fully resolved `VMSpec` objects (names, zones, images, networks, flavors,
storage, cloud-init all decided). The orchestrator hands each spec to the
driver selected by the profile's `provider:` field and collects
`VMRecord`s into `runs/<run-id>/inventory.yaml`.

Design decisions worth knowing:

- **Deterministic naming.** `<run-id>-<cluster>-<node-group>-<index>`
  makes every resource of a run identifiable by prefix, which powers the
  pattern-based delete fallback.
- **Provider-keyed SUT fields.** `flavor`, `placement`, `networks` are maps
  keyed by canonical provider name; only the active provider's entries are
  read.
- **Image precedence.** node group → CLI `--image` → profile
  `images.default`. A suite-pinned image is never silently overridden.
- **Cloud-init injection.** SUT configs never embed SSH keys; the
  orchestrator injects the keypair from the secrets file into the
  cloud-config `users` section.
- **Self-contained.** v2 imports only the standard library and provider
  SDKs (ibm-vpc, kubernetes, requests, yaml); it does not import cephci
  v1 modules. The low-level drivers are carried as extended copies under
  `v2/compute/`; the top-level `compute/` modules still hold the v1
  implementations and will become facades re-exporting the v2 drivers
  (**pending**).

## Roadmap

Provisioning is phase 0/1 of a larger plan: v2 becomes the default
framework and grows into a multi-product SUT model where IBM Storage
Scale, OpenStack, Vault, and GKLM are peer entities alongside Ceph.
Designs: [docs/v2-sut-plan.md](../docs/v2-sut-plan.md) (overall) and
[docs/deploy-ceph.md](../docs/deploy-ceph.md) (phase 2 — Ceph cephadm
deploy). Planned modules: `v2/remote/` (remote exec), `v2/suts/` (SUT
adapters), a cross-SUT wiring engine, and `deploy`/`verify`/`wire`/`all`
CLI subcommands.

## Concurrency and logging

Parallelism in v2 is **thread-based**. `provision.py` creates VMs through
a `ThreadPoolExecutor` (5 workers by default) and the provider drivers
issue blocking I/O against cloud SDKs, so threads are the right primitive.

The logging mechanism in `log.py` is designed around that model:

- All modules log through the shared `cephci` logger hierarchy, so records
  from concurrent threads interleave consistently in one place.
- Standard-library handlers are thread-safe, and `configure()` is guarded
  by a lock — `Log` instances may be created from any thread.
- Every record carries `%(threadName)s`, so output from worker threads is
  attributable to the create call that produced it.

**Multiprocessing is deliberately not supported.** The handlers behind
`configure()` are process-local: the `_configured` flag and its lock mean
nothing across processes, a `fork`ed child inherits the parent's open file
descriptors (a child that closes or reconfigures a handler breaks the
parent's writes), and a `spawn`ed child re-runs `configure()` and opens
*duplicate* handlers on the same files — records lose process attribution,
and the console/`.err` mirroring multiplies. If a future feature genuinely
needs worker processes, keep a single writer: emit records from children
through a `logging.handlers.QueueHandler` to a `QueueListener` in the main
process, and never call `configure()` in a child.

## Installation

v2 is packaged as its own distributable (`cephci2`) using
[hatchling](https://hatch.pypa.io/) and requires **Python 3.12+**. It is
self-contained: no cephci v1 modules are needed at runtime.

```console
# from the repository root
python -m venv .venv && source .venv/bin/activate

# runtime only (IBM Cloud / OpenShift drivers + CLI)
pip install -e ./v2

# runtime + development tools (pytest, coverage, mock, tox,
# black, isort, pylint, flake8, yamllint)
pip install --group test --group lint -e ./v2
```

Notes:

- **Always install by path (`./v2`)** — the distribution name and the
  import package are different things, and a bare `pip install v2` would
  fetch an unrelated PyPI package.
- The editable install resolves `import v2...` to this source tree, so CLI
  changes take effect without reinstalling.
- Development tools live in [dependency-groups](pyproject.toml) (PEP 735);
  they are never installed by a plain `pip install cephci2` and do not
  appear in the published wheel metadata. Requires pip ≥ 25.1 (or uv).
- Installing provides the `cephci-provision` console script in addition to
  `python -m v2.provision`.

Building a wheel/sdistribution:

```console
pip wheel --no-deps -w dist ./v2    # or: python -m build ./v2
```

Running the tests (they live at the repository root, not under `v2/`):

```console
pytest unittests/v2                 # from the repository root
```

## Usage

```console
python -m v2.provision --profile <name> --sut <path> create
python -m v2.provision --profile <name> --run-id <id> delete
```

Configuration templates for secrets, provider profiles, and SUT configs
live in [v2/examples/](examples/). Full schemas, validation rules, and
design rationale: [docs/provision.md](../docs/provision.md).

Working with an AI coding assistant? [AGENTS.md](AGENTS.md) carries the
project context (packaging quirks, conventions, verification steps) that
assistants need before changing this module.
