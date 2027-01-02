---
name: commit
description: Run the pre-commit gate (flake8, import checks, pytest) and create logically split, GPG-signed commits with DCO trailers. Use when asked to commit changes in this repo.
---

# /commit

Commit staged (or given) changes following the repo's commit rules. Never commit if a gate fails — fix first.

1. **Tox gate**: run `python3 -m flake8` on all changed Python files, then `pytest unittests` (full suite). Fix all failures before proceeding.
2. **Import check**: verify every changed Python module imports cleanly — `python3 -c "import <module>"` with the repo root on `sys.path` (packages only; `python3 -m py_compile` for scripts). A PreToolUse hook enforces this on `git commit`, but catch failures before staging.
3. **Split staged changes into logical commits**, one concern per commit. Do not mix unrelated changes.
4. **Sign and sign off**: commits are GPG-signed (`commit.gpgsign` is already true) and must include the DCO trailer — use `git commit -s`.
5. **Verify**: `git log --show-signature -n <count>` to confirm signatures and `Signed-off-by:` trailers. Proofread commit messages for typos (e.g. "Ceph", not "Cech").
6. **Update the branch PR description doc** if one exists for this branch (or create one when asked).

Note: `git add` and `git commit` must be separate commands — the pre-commit hook inspects the index at commit time, so a compound `git add X && git commit` bypasses the check.
