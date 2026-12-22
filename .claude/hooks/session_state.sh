#!/usr/bin/env bash
# SessionStart: where the repository stands, at the start of every session and again after /clear, a resume or a
# compaction: git, the reference files and their freezes, the latest engine run on this machine, and a review left
# open. Each module prints its own summary (`kanta.refs verify --brief`, `review.py --status --quiet`); this only calls
# them. Reads git, the refs lock, file hashes, folder names and the reviews' answer counts: never individual-level data.
# Never fails the session: a step that can't run says so in one line, and the script exits 0.
set -u
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
cd "$root" 2>/dev/null || exit 0
. "$root/.claude/hooks/python.sh"
t() { if command -v timeout >/dev/null; then timeout "$@"; else shift; "$@"; fi; }

echo "## Repository state at session start ($(date +%F))"

if branch=$(git rev-parse --abbrev-ref HEAD 2>/dev/null); then
  line="- branch \`$branch\`"
  if up=$(git rev-parse --abbrev-ref --symbolic-full-name '@{u}' 2>/dev/null); then
    read -r ahead behind <<< "$(git rev-list --left-right --count 'HEAD...@{u}' 2>/dev/null)"
    line="$line, ${ahead:-?} ahead and ${behind:-?} behind \`$up\` (as of the last fetch)"
  fi
  echo "$line; $(git status --porcelain | wc -l | tr -d ' ') uncommitted files"
  echo "- last commit: $(git log -1 --format='%h %s (%cr)')"
else
  echo "- git: no checkout here"
fi

out=$(t 60 "${PY[@]}" -m kanta.refs verify --brief 2>&1)
if printf '%s\n' "$out" | grep -q '^refs lock:'; then
  echo "- reference files (\`python -m kanta.refs verify\`):"
  printf '%s\n' "$out" | sed 's/^/    /'
else
  echo "- reference files: \`python -m kanta.refs verify --brief\` didn't run here"
fi

run=$(t 20 "${PY[@]}" -c 'from kanta.runs import latest_engine_output as f; p = f(); print(p.parent.name if p else "")' \
  2>/dev/null)
if [ -n "$run" ]; then echo "- latest engine run on this machine: \`$run\`"
else echo "- no engine run on this machine"; fi

for spec in .claude/skills/*/spec.py; do
  [ -f "$spec" ] || continue
  skill=$(basename "$(dirname "$spec")")
  if out=$(t 30 "${PY[@]}" .claude/skills/_shared/review.py --spec "$spec" --status --quiet 2>&1); then
    [ -n "$out" ] && { echo "- \`/$skill\`: a review is open (\`review.py --status\`):"; printf '%s\n' "$out" | sed 's/^/    /'; }
  else
    echo "- \`/$skill\`: its review status didn't run"
  fi
done
exit 0
