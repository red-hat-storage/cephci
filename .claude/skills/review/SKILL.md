---
name: review
description: Review branch changes vs main as a numbered findings list with severity, then after approval fix each finding in its own gated commit. Use when asked to review a branch or PR.
---

# /review

Follow the review-then-fix loop for this repo.

**Phase 1 — Review**

1. Determine the diff to review: all commits on the current branch vs `main` (or the PR/branch the user names).
2. Review the changed files for correctness bugs, broken CLAUDE.md rules, and cleanups. Verify claims against the actual code (and against the Ceph source tree when a finding depends on Ceph behavior — check the exact source checkout or umbrella commit referenced; do not assume defaults or multisite topology).
3. For large diffs, dispatch parallel review agents per subsystem (e.g. suites/YAML configs, test modules, helpers/utils, deployment code) and merge findings into one deduplicated report.
4. Present findings as a **numbered list**, each with:
   - severity (blocker / major / minor)
   - `file:line` reference
   - a one-line statement of the defect
   - a concrete failure scenario (inputs/state → wrong output)

**Phase 2 — Fix (only after user approval)**

5. Wait for the user to approve the findings (all or a subset).
6. Fix each approved finding in a **separate commit** (one concern per commit), running the full tox gate before each: `pytest unittests`, `python3 -m flake8`, `python3 -m isort --profile black -c .`, `python3 -m black --check --diff .` and `python3 -m yamllint -d relaxed --no-warnings .` must pass, and changed modules must import cleanly.
7. Commit with `git commit -s` (DCO trailer; GPG signing is on). Keep `git add` and `git commit` as separate commands so the pre-commit hook sees the staged files.
8. Report the final state: findings fixed/skipped, commit hashes, test results.
