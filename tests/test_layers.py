"""The code's dependency rule (README, Repository layout), checked on the source, without importing anything.

  core      config, runs, privacy, sp, log_utils, output, refs.lock      import only the core
  pipeline  engine, intake                                              core; never each other
  tools     learn, report, products, qc_portal, refs                    core and pipeline; never each other
  scripts/  dev tooling, research                                       the package; never each other
  .claude/skills/  the skills' code (review runner and specs)           only the core
  nothing in the package imports scripts/, and nobody edits sys.path

Code two tools need moves down into the core; results pass between steps as files.
"""
import ast
import subprocess
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
SRC = REPO / "src" / "kanta"
SCRIPTS = REPO / "scripts"
SKILLS = REPO / ".claude" / "skills"

CORE = {"config", "runs", "privacy", "sp", "log_utils", "output", "refs.lock"}
PIPELINE = {"engine", "intake"}
TOOLS = {"learn", "report", "products", "qc_portal", "refs"}
ENTRY = {"kanta"}  # kanta/__init__.py, kanta/__main__.py: the intake + engine command line
ALLOWED = {
    **{u: CORE for u in CORE},
    **{u: CORE for u in PIPELINE},
    **{u: CORE | PIPELINE for u in TOOLS},
    "kanta": CORE | PIPELINE,
}


def unit_of_module(module: str) -> str:
    """kanta.engine.filters.x -> engine; kanta.refs.lock -> refs.lock (the lock is core, the refs tool is not)."""
    parts = module.split(".")
    if parts[0] != "kanta":
        return ""
    if len(parts) == 1:
        return "kanta"
    if parts[1] == "refs" and len(parts) > 2 and parts[2] == "lock":
        return "refs.lock"
    if parts[1] in ("__init__", "__main__"):
        return "kanta"
    return parts[1]


def unit_of_file(path: Path) -> str:
    return unit_of_module(".".join(("kanta", *path.relative_to(SRC).with_suffix("").parts)))


def kanta_imports(path: Path):
    """(line, module) for every kanta import in a file: `from kanta import x` counts as kanta.x."""
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
        if isinstance(node, ast.Import):
            for a in node.names:
                if a.name.split(".")[0] == "kanta":
                    yield node.lineno, a.name
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
            if node.module.split(".")[0] == "kanta":  # from kanta.refs import lock: the submodule kanta.refs.lock
                for a in node.names:
                    yield node.lineno, f"{node.module}.{a.name}"
        elif isinstance(node, ast.ImportFrom) and node.level > 0:
            yield node.lineno, "." * node.level + (node.module or "")


def tracked(root: Path) -> list[Path]:
    """The .py files under root that git tracks or would track (new files, not yet added): local, gitignored folders
    (e.g. scripts/test/) aren't the code's."""
    try:
        out = subprocess.run(["git", "-C", str(REPO), "ls-files", "-z", "--cached", "--others", "--exclude-standard",
                              "--", str(root.relative_to(REPO))],
                             capture_output=True, text=True, check=True).stdout
        return sorted(REPO / f for f in out.split("\0") if f.endswith(".py"))
    except (OSError, subprocess.CalledProcessError):  # no git (a synced copy without .git, a source tarball)
        return sorted(f for f in root.rglob("*.py") if not ignored_folder(f.relative_to(REPO)))


def ignored_folder(rel: Path) -> bool:
    """Whether rel is inside a folder .gitignore excludes: `dir/`, `/dir/` and `/a/**/name/` patterns (enough for this
    repo's; what git would say when it's there)."""
    parts = rel.parts
    for line in (REPO / ".gitignore").read_text(encoding="utf-8").splitlines():
        pat = line.strip()
        if not pat.endswith("/") or pat.startswith(("#", "!")):
            continue
        pat = pat.strip("/")
        if "**/" in pat:
            prefix, name = pat.split("**/", 1)
            pre = tuple(Path(prefix).parts)
            if parts[:len(pre)] == pre and name in parts[len(pre):-1]:
                return True
        elif "/" not in pat and "*" not in pat:  # a bare name: that folder anywhere
            if pat in parts[:-1]:
                return True
        elif parts[:len(Path(pat).parts)] == Path(pat).parts:
            return True
    return False


def src_files():
    return tracked(SRC)


def script_files():
    return tracked(SCRIPTS)


def skill_files():
    return tracked(SKILLS)


@pytest.mark.parametrize("path", src_files(), ids=lambda p: str(p.relative_to(SRC)))
def test_package_imports_point_down(path):
    unit = unit_of_file(path)
    assert unit in ALLOWED, f"{path}: unit {unit!r} has no layer; add it to tests/test_layers.py and the README"
    bad = []
    for line, module in kanta_imports(path):
        if module.startswith("."):
            bad.append(f"{line}: relative import {module} (write it out: from kanta.<...> import ...)")
            continue
        target = unit_of_module(module)
        if target != unit and target not in ALLOWED[unit]:
            bad.append(f"{line}: {unit} imports {module} ({target})")
    assert not bad, f"{path.relative_to(REPO)}:\n  " + "\n  ".join(bad)


@pytest.mark.parametrize("path", src_files() + script_files() + skill_files(), ids=lambda p: str(p.relative_to(REPO)))
def test_no_sys_path_edits(path):
    text = path.read_text(encoding="utf-8")
    assert "sys.path" not in text, f"{path.relative_to(REPO)} edits sys.path: import from the kanta package instead"


@pytest.mark.parametrize("path", script_files(), ids=lambda p: str(p.relative_to(REPO)))
def test_scripts_import_only_the_package(path):
    """A script may import kanta and third-party packages, never another script (nor its own folder's modules)."""
    siblings = {p.stem for p in script_files()}
    bad = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
        names = []
        if isinstance(node, ast.Import):
            names = [a.name.split(".")[0] for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            names = ["." if node.level else (node.module or "").split(".")[0]]
        bad += [f"{node.lineno}: {n}" for n in names if n == "." or n in siblings]
    assert not bad, f"{path.relative_to(REPO)} imports other scripts: {bad}"


@pytest.mark.parametrize("path", skill_files(), ids=lambda p: str(p.relative_to(REPO)))
def test_skill_code_imports_only_the_core(path):
    """The skills' code (the review runner, its specs) runs next to a conversation, on aggregates: it may read the
    core (config, paths, privacy, the refs lock), never the pipeline or another tool."""
    bad = [f"{line}: {module}" for line, module in kanta_imports(path)
           if module.startswith(".") or unit_of_module(module) not in CORE]
    assert not bad, f"{path.relative_to(REPO)} imports beyond the core: {bad}"


def test_layer_table_covers_the_package():
    """Every top-level module or subpackage of kanta is in exactly one layer."""
    units = {unit_of_file(p) for p in src_files()}
    layered = CORE | PIPELINE | TOOLS | ENTRY
    assert units <= layered, f"not in a layer: {sorted(units - layered)}"
    assert not (CORE & PIPELINE or CORE & TOOLS or PIPELINE & TOOLS)
