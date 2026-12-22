@AGENTS.md

# Claude Code
- Engine changes go through `/engine-change`; the pos/neg table (`pos_text_mapping.tsv`) through `/update-posneg`;
  the reference-limits table (`ref_text_limits.tsv`) through `/update-ref`; external reference files through
  `/refs-update` (`.claude/skills/`). A table a learner proposes whole (`abnormality`) follows
  `src/kanta/learn/AGENTS.md`.
- Golden files are written only by `pytest --update-goldens`, after the user approved the reported diff. When a golden
  test fails: report the column diff, label each difference expected or unexpected, and stop.
- Machine-specific setup (paths, venv, data environment) goes in `CLAUDE.local.md`, which is not in git.
