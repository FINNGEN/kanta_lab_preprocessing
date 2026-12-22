@AGENTS.md

# Claude Code
- Golden files are written only by `pytest --update-goldens`, after the user approved the reported diff. When a golden
  test fails: report the column diff, label each difference expected or unexpected, and stop.
- Machine-specific setup (paths, venv, data environment) goes in `CLAUDE.local.md`, which is not in git.
