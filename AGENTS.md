# AGENTS.md — repository-wide context for AI coding assistants

This repository is **cephci**, the Ceph QE test framework. It contains two
parallel generations of code:

- **v1 (legacy)** — everything at the repository root except `v2/`:
  `ceph/`, `compute/`, `cli/`, `tests/`, `suites/`, etc. Packaged by the
  root `setup.py` (`cephci` 0.1). The node-creation flow lives in
  `ceph/utils.py`.
- **v2** — the clean-slate provisioning rewrite under `v2/`, packaged
  independently by `v2/pyproject.toml` (`cephci2`). No backward
  compatibility with v1; the v1 entry points are untouched.

**If your change touches anything under `v2/` (or `unittests/v2/`), read
[v2/AGENTS.md](v2/AGENTS.md) first** — it carries the packaging quirks,
self-containment rules, and verification steps for that module.

## Design docs (docs/)

- [provision.md](docs/provision.md) — v2 provisioning: config schemas, CLI
- [v2-sut-plan.md](docs/v2-sut-plan.md) — v2 roadmap: multi-product SUTs
  (Ceph, Scale, OpenStack, Vault, GKLM as peer entities)
- [deploy-ceph.md](docs/deploy-ceph.md) — phase 2: the Ceph cephadm
  deploy adapter
- [classes.md](docs/classes.md) — v1/v2 class models, implemented and
  planned
- [solid-assessment.md](docs/solid-assessment.md) — v1 SOLID review; the
  design lessons feeding the v2 plans

## Repo-wide commands

```console
pytest unittests                     # all unit tests (run from repo root)
tox                                  # full gate: pytest + flake8 + isort + black + yamllint
```

The tox gate and tool config (`tox.ini`, `pytest.ini`) live at the repo
root and apply to v1 and v2 alike.

## Things that trip up assistants here

- Two Python projects share this tree: root `setup.py` (v1) and
  `v2/pyproject.toml` (v2). They are unrelated build-wise — don't "fix"
  one to match the other.
- The top-level `compute/` modules still hold the full v1 driver
  implementations; converting them into facades that re-export from
  `v2.compute` is **pending work**. The v2 drivers live under
  `v2/compute/`.
- `unittests/v2/` holds v2's tests at the repo root (not under `v2/`) so
  they run with the repo-wide pytest/tox setup.
- Follow existing style per area: v2 code is modern-typed Python ≥ 3.12
  (`X | None`, dataclasses); v1 code is older — match its local style
  rather than modernizing it opportunistically.
