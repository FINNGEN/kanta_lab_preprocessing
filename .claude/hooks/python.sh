# Sourced by the hooks: PY = the Python that has kanta and pytest installed.
# $KANTA_PYTHON (set it in .claude/settings.local.json "env"), else the repository's .venv, else `uv run`.
root="${CLAUDE_PROJECT_DIR:-$(pwd)}"
if [ -n "${KANTA_PYTHON:-}" ]; then
  PY=("$KANTA_PYTHON")
elif [ -x "$root/.venv/bin/python" ]; then
  PY=("$root/.venv/bin/python")
else
  PY=(uv run --quiet --locked python)
fi
export PYTHONDONTWRITEBYTECODE=1
