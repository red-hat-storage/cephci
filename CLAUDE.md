# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

CephCI is a distributed test automation framework (Python) for evaluating Red Hat Ceph Storage (and upstream Ceph) deployments. It provisions VMs on a cloud (OpenStack, IBM Cloud, AWS, baremetal, OneCloud, OpenShift Virt), deploys a Ceph cluster on them, then runs test modules driven by YAML suite files.

## Commands

```bash
# Setup (use a virtualenv)
python3 -m venv venv && source venv/bin/activate
pip install -r requirements.txt   # includes `pip install -e .`

# Full CI check (what .github/workflows/tests.yml runs)
tox                              # pytest unittests + flake8 + isort + black + yamllint

# Unit tests only
pytest unittests
pytest unittests/ceph/test_install_prereq_throttle.py   # single test file

# Lint/format individually (match the tox env)
flake8
isort --profile black -c .
black --check --diff .
yamllint -d relaxed --no-warnings .

# Coverage
tox -e py312-coverage
```

CI parity is tox's python3.12 env: `.tox/py312/bin/python -m pytest unittests`. If pytest collection fails with `ModuleNotFoundError` for repo packages (e.g. `cephci.utils`, `kubernetes`), the venv's editable install is stale — typically after the repo directory moved — refresh it with `python3 -m pip install --no-deps --no-build-isolation -e .`.

Code style: `black` formatting, `isort` with `--profile black`, flake8 max line length 120. Unit tests live in `unittests/` (mirrors top-level package layout: `unittests/ceph/`, `unittests/utility/`, ...).

To execute an actual test suite you need cloud credentials and a run like:

```bash
python run.py --rhbuild <version> --platform rhel-<ver> \
  --global-conf conf/<release>/... --inventory conf/inventory/... \
  --osp-cred <cred_file> --suite suites/<release>/...yaml
```

Local configuration: copy `cephci.yaml.template` to `~/.cephci.yaml` (credentials for report portal, polarion, CDN, registries). Only needed for full runs; unit tests don't require it.

## Architecture

The execution flow is: `run.py` (docopt CLI) → `init_suite.py` (parse/merge suite YAML + overrides) → `ceph/utils.py` `create_*_ceph_nodes()` (provision VMs per `--cloud`) → deploy via installer (`ceph/ceph_admin/` for cephadm, `tests/ceph_ansible/` for ansible) → run each test module in the suite.

Key layers:

- **`run.py`** — main entry point. Parses args, provisions nodes, deploys the cluster, executes tests, collects logs/sosreport, reports results (xunit, polarion). `--store`/`--reuse` pickle cluster state under `rerun/<instances-name>-<run-id>` (relative to the working directory where `run.py` is invoked) to re-run suites against an existing cluster. `--skip-cluster` runs tests against an already-deployed cluster. Run logs go to `/tmp/cephci-run-<id>` unless `--log-dir` is given (on CI hosts with `/ceph/cephci-jenkins`, that path takes precedence).
- **`suites/<release>/`** — YAML suites per Ceph release (jewel, luminous, nautilus, pacific, quincy, reef, squid, tentacle, umbrella, onecloud, compaction). A suite is a list of tests; each entry names a `module` (a file under `tests/<subdir>/`; `run.py` appends those dirs to `sys.path`), plus `name`, `desc`, `config` (passed to the test), `abort-on-fail`, etc. Suite overrides are handled by `init_suite.process_override()` (`overrides.yaml` merged into `<suite>.yaml`).
- **`tests/<area>/`** — test modules. Convention: each module exposes `def run(ceph_cluster, **kw)` and is executed by the framework, not by pytest directly. Test code uses `utility.log.Log` for logging and `ceph.ceph_admin.CephAdmin` / `fetch_method()` for cluster operations.
- **`ceph/`** — framework-level cluster abstractions. `ceph/ceph.py` defines `Ceph`, `CephNode` (SSH connection management, roles), `CommandFailed`, `TimeoutException`. `ceph/ceph_admin/` wraps cephadm operations (bootstrap, host, osd, mon, rgw, ...) using Jinja templates in `jinja_templates/`. `ceph/rados_utils.py`, `ceph/rbd/`, `ceph/parallel.py` are shared helpers for tests.
- **`cephci/`** — newer orchestration/provisioning internals (`provision.py`, `cleanup.py`, `cluster_conf.py`, `providers/`).
- **`compute/`** — cloud provider implementations (openstack, aws_ec2, ibmc, onecloud, openshift/ocpvirt, baremetal). `utility/utils.py` `create_*_ceph_nodes()` / `cleanup_*()` dispatch to these.
- **`cli/`** — CLI helpers built on docopt for cluster ops (`cluster/`, `ops/`, `cephadm/`, `io/`, `reports/`, `vault/`).
- **`conf/`** — node/cluster topology YAMLs per release and per cloud (e.g. `conf/pacific/...`, `conf/inventory/`); templates and package-list configs.
- **`utility/`** — cross-cutting helpers: `log.py` (custom `Log`), `utils.py`, `polarion.py`, `retry.py`, `sosreport`, etc.

Conventions worth knowing:

- New test suites go in `suites/<release>/<area>/`, named `<qe-tier>_<suite_name>.yaml` (lowercase, `-`/`_` separated, `.yaml` not `.yml`). Use symlinks rather than copying files between release folders.
- Suite YAMLs must pass `yamllint -d relaxed`.
- Docs live in `docs/` (Sphinx, published to cephci.readthedocs.io); update them when user-facing behavior changes.

## Commit Rules

- Before any commit, run the tox gate: `pytest unittests` + flake8 + isort + black + yamllint (the same set the tox env runs). Never commit if lint or tests fail.
- Explicit pre-commit checklist, every time: (1) flake8 on changed files, (2) import-check every changed Python module (e.g. `python -c "import <module>"`) to catch rename/import breakage, (3) run the new/related unit tests, (4) proofread the commit message for typos.
- Sign all commits (`git config commit.gpgsign true`) and include DCO `Signed-off-by:` trailers (see DCO.md; `git commit -s`). Verify signing works before the first push.
- Split changes into logical commits, one concern per commit, and maintain a PR description doc per branch.

## Review Workflow

- Branch reviews follow the review-then-fix loop: present findings as a numbered list with severity and `file:line` references, wait for approval, then fix each finding in its own commit with the full tox gate passing before each commit.

## Communication

- Always respond in English regardless of input language.

## Assumptions and Verification

- Do not assume environment facts — cluster shape (e.g. 30 OSD *hosts* vs 30 OSDs), build channel (GA "released" vs "latest"), or service topology (external VM vs colocated). State assumptions explicitly or probe the environment first.
- Verify CLI syntax against the actual tool's help output (`ceph orch ps --help`) rather than from memory.
- For bug fixes, provide empirical before/after evidence (timings, memory profiles) rather than reasoning alone.

## Testing

- Before documenting test scenarios or config defaults, verify against the exact Ceph source checkout or umbrella commit referenced; do not assume defaults or multisite topology.
