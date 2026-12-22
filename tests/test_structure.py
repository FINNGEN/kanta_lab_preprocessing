"""Tripwires for moves and renames: every path the code, the WDLs and the agent docs name exists, every command answers
--help, and the external reference files match their lock."""
import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from kanta import config
from kanta.refs import __main__ as refs_cli
from kanta.refs import lock

REPO = Path(__file__).resolve().parents[1]


def repo_paths_in_config():
    """The config paths inside the repository (the data-side ones under DATA_ROOT exist only in the data environment)."""
    for name in dir(config):
        value = getattr(config, name)
        if name.isupper() and isinstance(value, Path) and value.is_relative_to(REPO):
            yield name, value


@pytest.mark.parametrize("name,path", list(repo_paths_in_config()), ids=lambda x: x if isinstance(x, str) else "")
def test_config_path_exists(name, path):
    assert path.exists(), f"config.{name} = {path} does not exist"


def test_refs_match_their_lock(capsys):
    """python -m kanta.refs verify passes: the committed reference files are the ones pinned in refs.lock.tsv, the
    built ones are up to date with their inputs, and the freeze dates are in chain order."""
    assert lock.read_lock(), "refs.lock.tsv is empty"
    assert refs_cli.main(["verify"]) == 0, capsys.readouterr().out


def test_engine_checks_every_locked_table_it_reads():
    """Every lock row whose file is one of the engine's tables (engine/data/) is in the engine's start check."""
    from kanta.engine import ENGINE_REFS
    engine_tables = {n for n, e in lock.read_lock().items() if e["path"].startswith("engine/data/")}
    assert engine_tables <= set(ENGINE_REFS), f"not checked at engine start: {sorted(engine_tables - set(ENGINE_REFS))}"


def wdl_modules():
    """Every `python -m kanta.<module>` the WDLs run."""
    found = set()
    for wdl in sorted((REPO / "wdl").glob("*.wdl")):
        found |= set(re.findall(r"python3? -m (kanta(?:\.[A-Za-z_]\w*)*)", wdl.read_text(encoding="utf-8")))
    return sorted(found)


def package_commands():
    """Every module of the package with a command line: a __main__.py, an `if __name__ == "__main__"` block, or (the
    older scripts that run at import: report.summaries, report.unit_review) a module-level
    parse_args()."""
    src = REPO / "src"
    mods = set()
    for path in (src / "kanta").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        parts = path.relative_to(src).with_suffix("").parts
        if path.name == "__main__.py":
            mods.add(".".join(parts[:-1]))
        elif re.search(r"""^if __name__ == ['"]__main__['"]:|^\S.*\.parse_args\(""", text, re.M):
            mods.add(".".join(parts))
    return sorted(mods)


def test_wdls_run_package_modules():
    assert wdl_modules(), "no `python -m kanta...` in wdl/*.wdl: the scan is broken"


@pytest.mark.parametrize("module", sorted(set(package_commands()) | set(wdl_modules())))
def test_command_help(module, tmp_path):
    """Every command of the package, and every one the WDLs run (one that doesn't exist, or has no command line, fails
    here), answers --help."""
    env = {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "MPLCONFIGDIR": str(tmp_path),
           "KANTA_DATA_ROOT": str(tmp_path)}  # no data environment: the defaults that look for runs find none
    r = subprocess.run([sys.executable, "-m", module, "--help"], capture_output=True, text=True, env=env,
                       cwd=tmp_path, timeout=120)
    assert r.returncode == 0, f"python -m {module} --help exited {r.returncode}:\n{r.stderr[-2000:]}"
    assert "usage" in (r.stdout + r.stderr).lower() or module.endswith(("qc_portal", "kanta.refs")), r.stdout[:500]


@pytest.mark.parametrize("inputs", sorted((REPO / "wdl").glob("*.json")), ids=lambda p: p.name)
def test_wdl_inputs_parse_and_match(inputs):
    """wdl/<workflow>.json is strict JSON (no comments) and names only inputs its workflow declares."""
    import json
    data = json.loads(inputs.read_text(encoding="utf-8"))
    wdl = REPO / "wdl" / f"{inputs.stem}.wdl"
    if not wdl.exists():  # e.g. google_inputs.json: workflow options, not inputs
        return
    block = re.search(r"workflow\s+\w+\s*\{\s*input\s*\{(.*?)\n\s*\}", wdl.read_text(encoding="utf-8"), re.S).group(1)
    declared = set(re.findall(r"^\s*\w+[?]?(?:\[[^\]]*\])*[?]?\s+(\w+)", block, re.M))
    unknown = [k for k in data if k.split(".", 1)[1] not in declared]
    assert not unknown, f"{inputs.name}: not inputs of {wdl.name}: {unknown}"


def agent_docs():
    """The documents agents load: every AGENTS.md and CLAUDE.md, the skills, and the root README they point to."""
    src = REPO / "src"
    return ([REPO / "AGENTS.md", REPO / "CLAUDE.md", REPO / "README.md"] + sorted(src.rglob("AGENTS.md"))
            + sorted(src.rglob("CLAUDE.md")) + sorted((REPO / ".claude" / "skills").glob("*/SKILL.md")))


def md_anchors(md):
    """The section links of a Markdown file: its headings as GitHub makes them, and its <a name> tags."""
    text = md.read_text(encoding="utf-8")
    heads = (re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", h).strip().lower() for h in re.findall(r"^#+\s+(.+)$", text, re.M))
    return {re.sub(r"[^\w\- ]", "", h).replace(" ", "-") for h in heads} | set(re.findall(r'<a name="([^"]+)"', text))


def gitignored(path):
    """True for a path git ignores (local files such as `.claude/settings.local.json`): a fresh checkout lacks it."""
    return subprocess.run(["git", "check-ignore", "-q", path], cwd=REPO).returncode == 0


def test_agent_docs_name_what_exists():
    """Every skill (`/name`), repository path in backticks (placeholders and globs aside) and section link
    (file.md#anchor) that the agent docs name exists, so a rename or a dropped skill fails here, not in a session."""
    skills = {p.parent.name for p in (REPO / ".claude" / "skills").glob("*/SKILL.md")}
    tops = ("src/", "tests/", "wdl/", "scripts/", "published/", "docker/", ".claude/", ".githooks/")
    problems, n_paths = [], 0
    for doc in agent_docs():
        text, rel = doc.read_text(encoding="utf-8"), doc.relative_to(REPO)
        problems += [f"{rel}: no skill /{s}" for s in sorted(set(re.findall(r"`/([a-z][a-z-]+)[ `]", text)) - skills)]
        for p in sorted(set(re.findall(r"`([^`\s]+)`", text))):
            if p.startswith(tops) and not re.search(r"[*<>{}|]", p):
                n_paths += 1
                if not (REPO / p).exists() and not (doc.parent / p).exists() and not gitignored(p):
                    problems.append(f"{rel}: no path {p}")
        for target, anchor in re.findall(r"\]\(([^)#\s]*)#([^)\s]+)\)", text):
            if "://" in target:
                continue
            md = doc if not target else REPO / target.lstrip("/") if target.startswith("/") else doc.parent / target
            if not md.is_file() or anchor not in md_anchors(md):
                problems.append(f"{rel}: no section {target}#{anchor}")
    assert skills and n_paths, "found no skills or no paths to check: the doc scan is broken"
    assert not problems, "\n".join(problems)
