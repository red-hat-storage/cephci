#!/usr/bin/env bash
# PostToolUse(Write|Edit) hook: flake8 the edited Python file.
#
# Receives the hook payload as JSON on stdin. Blocks (exit 2) with the
# findings when the edited .py file has flake8 violations, so they are fed
# back to the agent immediately. Exits 0 for non-Python files, files that
# no longer exist, or when no interpreter with flake8 is available (the
# gate degrades silently instead of blocking edits on machines without a
# lint-capable environment).

payload=$(cat)

f=$(printf '%s' "$payload" | python3 -c "
import json, sys
d = json.load(sys.stdin)
print((d.get('tool_response') or {}).get('filePath')
      or (d.get('tool_input') or {}).get('file_path')
      or '')
" 2>/dev/null)

case "$f" in
  *.py) ;;
  *) exit 0 ;;
esac
[ -f "$f" ] || exit 0

# Resolve an interpreter that has flake8: the active python3 first, then
# the tox environments (CI parity).
py=""
for c in python3 .tox/py312/bin/python .tox/py312-coverage/bin/python; do
  command -v "$c" >/dev/null 2>&1 || [ -x "$c" ] || continue
  "$c" -m flake8 --version >/dev/null 2>&1 || continue
  py="$c"
  break
done
[ -n "$py" ] || exit 0

out=$("$py" -m flake8 "$f" 2>&1) || {
  printf 'flake8 findings in %s:\n%s\n' "$f" "$out" >&2
  exit 2
}
exit 0
