#!/usr/bin/python3
"""Build (and push) the kanta image: the package from src/, for intake.wdl and engine.wdl, built from a commit.

  python docker/build_docker.py [BRANCH or COMMIT] [--version v4] [--push] [--registry refinery|sandbox]

The image is always a commit, never the working copy. Where git works (the clone), it is HEAD, or the BRANCH / COMMIT
given: the build context is `git archive` of INPUTS, and uncommitted edits are listed as "not in the image". Where git
doesn't (a copy of the files without .git, e.g. a synced folder), the commit comes from GitHub: by default the branch
whose latest commit has exactly the files here (compared by git's content hashes, no git needed); none matching stops
the build with the files that differ (commit and push first). BRANCH / COMMIT builds that one from GitHub instead.
The tag is the commit, then the branch it was built from (when it was), then --version, joined by "_" (a "/" or "_"
inside a branch or version becomes "-", so "_" only ever separates): `kanta:9e2018c_harm-update_portal`,
`kanta:9e2018c_harm-update`, or `kanta:9e2018c` for a commit named by its sha. The branch is also the image's label
kanta.branch.

Inside the build the reference tables are checked against the refs lock (docker/Dockerfile: RUN python -m kanta.refs
verify); a mismatch stops the build, so nothing unverified is pushed. What changed upstream is a question for an
update (`python -m kanta.refs check`, /refs-update), not for the build.
Then put the printed image in wdl/engine.json and wdl/intake.json.
"""
import argparse
import hashlib
import io
import json
import os
import re
import shlex
import subprocess
import tarfile
import urllib.request
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
INPUTS = ["src", "pyproject.toml", "uv.lock", "README.md", "docker"]  # what the image is built from (docker/Dockerfile)
GITHUB = "FINNGEN/kanta_lab_preprocessing"
REGISTRIES = {"refinery": "europe-west1-docker.pkg.dev/finngen-refinery-dev/fg-refinery-registry/",
              "sandbox": "eu.gcr.io/finngen-sandbox-v3-containers/"}
DOCKER_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")  # Docker's rule for a tag
JUNK = re.compile(r"(^|/)(__pycache__|\.pytest_cache|\.ipynb_checkpoints)(/|$)|\.py[cod]$|~$|(^|/)\.?#[^/]*$")


def git(*args) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], check=True, capture_output=True, text=True).stdout.rstrip()


def has_git() -> bool:
    try:
        git("rev-parse", "--verify", "HEAD")
        return True
    except (OSError, subprocess.CalledProcessError):  # no git installed, or no .git here
        return False


def run(cmd: list[str], **kw):
    print("Running: " + shlex.join(cmd), flush=True)
    return subprocess.run(cmd, **kw)


# --- without git: the commit from GitHub ------------------------------------------------------------------------------

def github(path: str, raw=False):
    """GitHub's REST API (or codeload with raw), anonymous unless GITHUB_TOKEN is set."""
    url = path if path.startswith("https://") else f"https://api.github.com/repos/{GITHUB}/{path}"
    req = urllib.request.Request(url, headers={"User-Agent": "kanta-build-docker"})
    if os.environ.get("GITHUB_TOKEN"):
        req.add_header("Authorization", f"Bearer {os.environ['GITHUB_TOKEN']}")
    with urllib.request.urlopen(req, timeout=120) as r:
        data = r.read()
    return data if raw else json.loads(data)


def local_blobs(root: Path | None = None) -> dict:
    """path -> git blob hash of the INPUTS files here, as git would hash them (sha1 of "blob <size>\\0" + content)."""
    root, out = root or REPO, {}
    for name in INPUTS:
        top = root / name
        for f in ([top] if top.is_file() else sorted(p for p in top.rglob("*") if p.is_file())):
            rel = f.relative_to(root).as_posix()
            if not JUNK.search(rel):
                data = f.read_bytes()
                out[rel] = hashlib.sha1(b"blob %d\0" % len(data) + data).hexdigest()
    return out


def commit_blobs(sha: str) -> dict:
    """path -> blob hash of the INPUTS files in a GitHub commit."""
    tree = github(f"git/trees/{sha}?recursive=1")
    if tree.get("truncated"):
        raise SystemExit(f"GitHub's file list of {sha[:7]} is truncated: can't compare")
    return {e["path"]: e["sha"] for e in tree["tree"]
            if e["type"] == "blob" and any(e["path"] == n or e["path"].startswith(n + "/") for n in INPUTS)}


def differences(here: dict, there: dict) -> list[str]:
    return sorted([f"changed      {p}" for p in here.keys() & there.keys() if here[p] != there[p]]
                  + [f"not here     {p}" for p in there.keys() - here.keys()]
                  + [f"not in it    {p}" for p in here.keys() - there.keys()])


def github_commit(ref: str | None) -> tuple[str, str | None]:
    """The full sha to build and its branch (None for a commit named by its sha): REF resolved on GitHub, or the
    branch whose latest commit equals the files here."""
    here = local_blobs()
    if ref:
        sha = github(f"commits/{ref}")["sha"]
        diff = differences(here, commit_blobs(sha))
        if diff:
            print(f"NOTE: the files here differ from {ref} @ {sha[:7]}; building {sha[:7]} as asked:\n"
                  + "\n".join(f"  {d}" for d in diff[:20]) + (f"\n  … {len(diff) - 20} more" if len(diff) > 20 else ""))
        return sha, (None if sha.startswith(ref) else ref)
    branches = github("branches?per_page=100")
    found = {b["name"]: (b["commit"]["sha"], differences(here, commit_blobs(b["commit"]["sha"]))) for b in branches}
    same = {name: sha for name, (sha, diff) in found.items() if not diff}
    if same:
        print("The files here are " + ", ".join(f"{n} @ {s[:7]}" for n, s in same.items()) + " on GitHub")
        return next(iter(same.values())), next(iter(same))  # several: the same files, so the same image
    name, (sha, diff) = min(found.items(), key=lambda kv: len(kv[1][1]))
    raise SystemExit(f"No branch on GitHub has exactly the files here (no git here, so the image must be a pushed "
                     f"commit). Closest: {name} @ {sha[:7]}, {len(diff)} file(s) differ:\n"
                     + "\n".join(f"  {d}" for d in diff[:20]) + (f"\n  … {len(diff) - 20} more" if len(diff) > 20 else "")
                     + "\nCommit and push them, then build again; or name a branch or commit to build that one.")


def github_context(sha: str) -> bytes:
    """The commit's INPUTS as a tar for docker build, from GitHub's tarball of that commit (checked to be that commit)."""
    tgz = github(f"https://codeload.github.com/{GITHUB}/tar.gz/{sha}", raw=True)
    out = io.BytesIO()
    with tarfile.open(fileobj=io.BytesIO(tgz), mode="r:gz") as src, tarfile.open(fileobj=out, mode="w", format=tarfile.GNU_FORMAT) as dst:
        if src.pax_headers.get("comment") != sha:
            raise SystemExit(f"GitHub's tarball is commit {src.pax_headers.get('comment')}, not {sha}")
        for m in src.getmembers():
            rel = m.name.split("/", 1)[1] if "/" in m.name else ""
            if any(rel == n or rel.startswith(n + "/") for n in INPUTS):
                m.name, m.pax_headers = rel, {}  # plain GNU tar: docker build takes stdin as a context only then
                dst.addfile(m, src.extractfile(m) if m.isfile() else None)
    return out.getvalue()


# ----------------------------------------------------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog="\n".join(__doc__.splitlines()[2:]),
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("ref", nargs="?", help="branch or commit to build (default: HEAD; without git, the branch on "
                                           "GitHub whose latest commit has exactly the files here)")
    ap.add_argument("--version", help="appended to the tag for bookkeeping: kanta:<short sha>_<branch>_<version>, e.g. "
                                      "portal")
    ap.add_argument("--image", default="kanta", help="image name (default: kanta)")
    ap.add_argument("--registry", choices=list(REGISTRIES), default="refinery",
                    help="the registry to push to (default: refinery)")
    ap.add_argument("--push", action="store_true", help="push the image after a successful build")
    ap.add_argument("--args", default="", help="extra arguments for docker build, e.g. '--args=--no-cache'")
    args = ap.parse_args()

    use_git = has_git()
    if use_git:
        sha = git("rev-parse", "--verify", f"{args.ref or 'HEAD'}^{{commit}}")
        is_branch = args.ref and any(
            subprocess.run(["git", "-C", str(REPO), "show-ref", "--verify", "--quiet", r]).returncode == 0
            for r in (f"refs/heads/{args.ref}", f"refs/remotes/origin/{args.ref}"))
        branch = (args.ref if is_branch else None) if args.ref else (git("branch", "--show-current") or None)
    else:
        print(f"No git here: the commit comes from GitHub ({GITHUB})")
        sha, branch = github_commit(args.ref)
    rev = sha[:7]
    part = lambda s: re.sub(r"[/_]", "-", s)  # noqa: E731  "_" only separates the parts
    tag = "_".join([rev] + [part(s) for s in (branch, args.version) if s])
    if not DOCKER_TAG.fullmatch(tag):
        raise SystemExit(f"Not a valid Docker tag: {tag!r} (letters, digits, '.', '_', '-'; at most 128 characters)")
    image = f"{REGISTRIES[args.registry]}{args.image}:{tag}"

    # the commit's files as the build context; the Dockerfile verifies the reference tables against the lock
    cmd = ["docker", "build", "-t", image, "-f", "docker/Dockerfile", "--build-arg", f"GIT_REV={rev}",
           *(["--label", f"kanta.branch={branch}"] if branch else []), *shlex.split(args.args), "-"]
    if use_git:
        print(f"Building commit {rev} ({git('log', '-1', '--format=%s', sha)}) → {image}")
        dirty = git("status", "--porcelain", "--", *INPUTS)
        if dirty and not args.ref:
            print("NOTE: uncommitted changes, NOT in the image (it is built from the commit):\n"
                  + "\n".join(f"  {line}" for line in dirty.splitlines()))
        archive = subprocess.Popen(["git", "-C", str(REPO), "archive", "--format=tar", sha, *INPUTS],
                                   stdout=subprocess.PIPE)
        build = run(cmd, stdin=archive.stdout)
        archive.stdout.close()
        ok = archive.wait() == 0 and build.returncode == 0
    else:
        print(f"Building commit {rev} from GitHub → {image}")
        build = run(cmd, input=github_context(sha))
        ok = build.returncode == 0
    if not ok:
        raise SystemExit(f"Not built (exit {build.returncode}; a reference table that doesn't match the refs lock "
                         f"stops the build at `kanta.refs verify`, above): nothing pushed")
    if args.push:
        run(["docker", "push", image], check=True)

    print(f"\n{'Pushed' if args.push else 'Built (not pushed)'}: {image}\n"
          f"In wdl/engine.json and wdl/intake.json, every kanta image:\n  \"{image}\"")


if __name__ == "__main__":
    main()
