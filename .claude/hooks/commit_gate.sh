#!/usr/bin/env bash
# PreToolUse(Bash) hook: gate `git commit` on staged Python files.
#
# Receives the hook payload as JSON on stdin. When the pending Bash command
# is a git commit, every staged .py file is checked:
#   - a real import (importlib) when the file lives in a package, which
#     catches rename/import breakage at commit time
#   - py_compile for scripts and dash-named files that cannot be imported
#   - flake8 (project tox.ini config applies)
# Blocks (exit 2) with the failure on stderr, which feeds back to the agent.
# Exits 0 for non-commit commands, no staged Python files, or when no
# project-capable interpreter is found (the gate degrades silently instead
# of blocking commits on machines without a working environment).
#
# Note: `git add` and `git commit` must be separate tool calls — the gate
# inspects the index when the commit call starts, so a compound
# `git add X && git commit` stages nothing in time and bypasses the check.

payload=$(cat)

cmd=$(printf '%s' "$payload" | python3 -c "
import json, sys
print((json.load(sys.stdin).get('tool_input') or {}).get('command') or '')
" 2>/dev/null)

case "$cmd" in
  *git\ commit*) ;;
  *) exit 0 ;;
esac

# Resolve an interpreter with flake8 and the project dependencies
# (paramiko as the proxy for ceph.ceph's import chain): the active
# python3 first, then the tox environments.
py=""
for c in python3 .tox/py312/bin/python .tox/py312-coverage/bin/python; do
  command -v "$c" >/dev/null 2>&1 || [ -x "$c" ] || continue
  "$c" -c "import flake8, paramiko" >/dev/null 2>&1 || continue
  py="$c"
  break
done
[ -n "$py" ] || exit 0

files=$(git diff --cached --name-only --diff-filter=ACM 2>/dev/null | grep '\.py$')
[ -z "$files" ] && exit 0

for f in $files; do
  [ -f "$f" ] || continue
  mod=$(printf '%s' "${f%.py}" | tr / .)
  case "$mod" in
    *-*)
      err=$("$py" -m py_compile "$f" 2>&1) || {
        printf 'COMPILE CHECK FAILED: %s\n%s\n' "$f" "$err" >&2
        exit 2
      }
      ;;
    *)
      if [ -f "$(dirname "$f")/__init__.py" ]; then
        err=$("$py" -c "import importlib,sys; sys.path.insert(0,'.'); importlib.import_module(sys.argv[1])" "$mod" 2>&1) || {
          printf 'IMPORT CHECK FAILED: %s\n%s\n' "$f" "$err" >&2
          exit 2
        }
      else
        err=$("$py" -m py_compile "$f" 2>&1) || {
          printf 'COMPILE CHECK FAILED: %s\n%s\n' "$f" "$err" >&2
          exit 2
        }
      fi
      ;;
  esac
  err=$("$py" -m flake8 "$f" 2>&1) || {
    printf 'flake8 findings in %s:\n%s\n' "$f" "$err" >&2
    exit 2
  }
done
exit 0
