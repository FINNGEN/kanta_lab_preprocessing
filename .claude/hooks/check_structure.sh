#!/usr/bin/env bash
# Stop: before Claude ends a turn with uncommitted changes to code, WDLs, tests or data, run the quick structural checks
# (tests/test_layers.py, tests/test_structure.py, tests/test_privacy_scan.py, ~25 s). A failure goes back to Claude
# (exit 2) so it fixes it first. Skipped when nothing relevant changed since the last pass, outside a git checkout, and
# when Claude is already continuing because of this hook (no loops).
set -u
input=$(cat)
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
active=$(printf '%s' "$input" | python3 -c 'import json, sys; print(json.load(sys.stdin).get("stop_hook_active", False))' 2>/dev/null)
[ "$active" = "True" ] && exit 0
gitdir=$(git -C "$root" rev-parse --absolute-git-dir 2>/dev/null) || exit 0
paths=(src/kanta wdl scripts tests published)
state=$(cd "$root" && {
  git diff HEAD -- "${paths[@]}"
  git ls-files -o --exclude-standard -- "${paths[@]}" | while IFS= read -r f; do sha1sum "$f"; done
} | sha1sum | cut -d' ' -f1)
stamp="$gitdir/claude_structure_ok"
[ "$state" = "$(cat "$stamp" 2>/dev/null)" ] && exit 0
if [ -z "$(cd "$root" && git status --porcelain -- "${paths[@]}")" ]; then
  echo "$state" > "$stamp"
  exit 0
fi
. "$root/.claude/hooks/python.sh"
out=$(cd "$root" && "${PY[@]}" -m pytest -q -p no:cacheprovider tests/test_layers.py tests/test_structure.py tests/test_privacy_scan.py 2>&1)
if [ $? -ne 0 ]; then
  {
    echo "Structural checks fail on the current changes (test_layers / test_structure / test_privacy_scan):"
    printf '%s\n' "$out" | grep -E '^(E  |FAILED|ERROR)' | head -25
  } >&2
  exit 2
fi
echo "$state" > "$stamp"
exit 0
