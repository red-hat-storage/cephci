# AGENTS.md — context for AI coding assistants working in v2/

Read this before changing anything under `v2/`. Human-oriented docs:
[README.md](README.md) (intention, architecture),
[docs/provision.md](../docs/provision.md) (full config schemas),
[docs/v2-sut-plan.md](../docs/v2-sut-plan.md) (multi-SUT roadmap) and
[docs/deploy-ceph.md](../docs/deploy-ceph.md) (phase-2 Ceph deploy).

## What v2 is

A clean-slate rewrite of the environment-provisioning step of the cephci
framework. It has **no backward compatibility** with the v1 node-creation
flow in `ceph/utils.py`; the legacy entry points are untouched. When v2
matures it is intended to replace the v1 flow, but until then both live in
parallel in this repository.

**Hard rule:** v2 must stay self-contained — it may import only the Python
standard library and external provider SDKs (`ibm-vpc`,
`ibm-cloud-networking-services`, `ibm-cloud-sdk-core`, `kubernetes`,
`requests`, `pyyaml`; `paramiko` is planned for the phase-1 remote-exec
layer — see the roadmap below). It must **not** import cephci v1 modules. The
dependency direction is the reverse: the top-level `compute/` modules are
*planned* to become facades re-exporting drivers *from* `v2.compute` —
that conversion is still **pending**; today those modules hold the full
v1 driver implementations.

## Layout and packaging (non-obvious)

- `v2/` is both the project root (pyproject.toml lives here) and the
  import package itself (`import v2.provision`). There is no `v2/v2/`.
- Because of that, the hatchling wheel build uses `force-include` to map
  each module into `v2/` inside the wheel. **A new top-level module added
  to `v2/` must also get a line in `[tool.hatch.build.targets.wheel.force-include]`
  in `pyproject.toml`**, or it will silently be missing from builds. New
  files inside `v2/compute/` are picked up automatically.
- Distribution name is `cephci2`; the import package is `v2`. Always
  install by path (`pip install -e ./v2` from the repo root) — never
  `pip install v2` (unrelated PyPI package).
- Runtime deps and dev tooling are separate: dev tools are PEP 735
  dependency groups (`test`, `lint`) and never ship in the wheel.
- Build backend is hatchling (not setuptools — the root `setup.py` belongs
  to v1 and is unrelated).

## Roadmap — planned modules (not yet implemented)

v2 grows from provisioning into a multi-product SUT framework where
Ceph, IBM Storage Scale, OpenStack, Vault, and GKLM are peer systems
under test. Designs: [docs/v2-sut-plan.md](../docs/v2-sut-plan.md)
(overall) and [docs/deploy-ceph.md](../docs/deploy-ceph.md) (phase 2 —
Ceph cephadm deploy). Planned, all under `v2/`:

- `v2/remote/` — injectable `RemoteHost` exec protocol (SSH over
  paramiko; a new declared dependency).
- `v2/suts/` — SUT adapter registry (`get_sut()`) with per-product
  adapters (`ceph/` first; then openstack, vault, scale, gklm).
- A wiring engine for cross-SUT integrations; the CLI in `provision.py`
  grows `deploy` / `verify` / `wire` / `all` subcommands.

Packaging note for when these land: a new package directory (e.g.
`suts/`) needs one `force-include` line mapping it into the wheel (like
`"compute" = "v2/compute"`); files inside it are then picked up
automatically.

## Commands

Run from the **repository root** (not from `v2/`), with the repo venv or
any Python ≥ 3.12 that has the deps installed:

```console
python -m v2.provision --help                 # CLI smoke test
pytest unittests/v2                           # unit tests (live at repo root!)
pip wheel --no-deps -w dist ./v2              # build wheel; inspect contents after
```

Unit tests for v2 live in `unittests/v2/` at the repository root — not
under `v2/` — because they run with the repo-wide pytest/tox setup.

## Conventions

- Python ≥ 3.12; use modern typing (`X | None`, dataclasses).
- Formatting: `black`; import sorting: `isort --profile black`; linting:
  `pylint` (config at the repository root). The repo-wide tox gate also
  runs `flake8` and `yamllint` — keep new YAML in `v2/examples/` clean.
- Errors: raise the typed exceptions from `v2/exceptions.py`
  (`ConfigError`, `ProvisionError`) or `v2/compute/exceptions.py`
  (`NodeError`, ...) — never bare `Exception`.
- Parallelism is thread-based (`ThreadPoolExecutor`) and the logging
  design in `log.py` assumes **one process**. Do not introduce
  `multiprocessing` casually; if a change truly needs worker processes,
  logs must flow from children via `QueueHandler` to a `QueueListener` in
  the main process — never call `configure()` in a child. See
  "Concurrency and logging" in [README.md](README.md).
- Every `create` must emit an inventory that `delete` can consume;
  resource names follow `<run-id>-<cluster>-<node-group>-<index>` so
  pattern-based cleanup works. Preserve both properties in any change.

## After making changes

Verify at minimum:

1. `pytest unittests/v2` passes.
2. `python -m v2.provision --help` still runs.
3. If packaging files changed: build the wheel and check its contents —
   it must contain exactly `v2/*.py` and `v2/compute/*.py` (no `build/`,
   `__pycache__`, examples, or pyproject.toml).
