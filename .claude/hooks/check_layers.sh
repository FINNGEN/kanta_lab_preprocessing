#!/usr/bin/env bash
# PostToolUse (Edit|Write): after a Python file under src/kanta/ or scripts/ changes, check the dependency rule
# (tests/test_layers.py, ~2 s). A broken rule goes back to Claude (exit 2) at once; the edit itself stays.
set -u
input=$(cat)
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
file=$(printf '%s' "$input" | python3 -c 'import json, sys; print(json.load(sys.stdin).get("tool_input", {}).get("file_path", ""))' 2>/dev/null)
case "$file" in
  "$root"/src/kanta/*.py | "$root"/scripts/*.py) ;;
  *) exit 0 ;;
esac
. "$root/.claude/hooks/python.sh"
out=$(cd "$root" && "${PY[@]}" -m pytest -q -p no:cacheprovider tests/test_layers.py 2>&1)
if [ $? -ne 0 ]; then
  {
    echo "This edit breaks the dependency rule (tests/test_layers.py; README, Repository layout):"
    printf '%s\n' "$out" | grep -E '^(E  |FAILED)' | head -20
    echo "Move code two tools need into the core (config, runs, privacy, sp), or pass results as files."
  } >&2
  exit 2
fi
exit 0
