#!/usr/bin/python3
"""Build (and push) the kanta image: the package from src/, for intake.wdl and engine.wdl, built from a commit.

  python docker/build_docker.py [--version v4] [--push] [--registry refinery|sandbox]

The image is the committed state of HEAD, never the working copy: the build context is `git archive HEAD` of INPUTS, so
uncommitted edits and untracked files can't reach it (they are listed as "not in the image"). Its tag is the commit,
`kanta:<short sha>`, with --version appended for bookkeeping (`kanta:<short sha>-v4`). Inside the build the reference
tables are checked against the refs lock (docker/Dockerfile: RUN python -m kanta.refs verify); a mismatch stops the
build, so nothing unverified is pushed. After the build the image compares its references with upstream (kanta.refs
check, run in the image): information only, it never stops the build or the push. Then put the printed image in
wdl/engine.json and wdl/intake.json.
"""
import argparse
import re
import shlex
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
INPUTS = ["src", "pyproject.toml", "uv.lock", "README.md", "docker"]  # what the image is built from (docker/Dockerfile)
REGISTRIES = {"refinery": "europe-west1-docker.pkg.dev/finngen-refinery-dev/fg-refinery-registry/",
              "sandbox": "eu.gcr.io/finngen-sandbox-v3-containers/"}
DOCKER_TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")  # Docker's rule for a tag


def git(*args) -> str:
    return subprocess.run(["git", "-C", str(REPO), *args], check=True, capture_output=True, text=True).stdout.rstrip()


def run(cmd: list[str], **kw):
    print("Running: " + shlex.join(cmd), flush=True)
    return subprocess.run(cmd, **kw)


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0], epilog="\n".join(__doc__.splitlines()[2:]),
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--version", help="appended to the tag for bookkeeping: kanta:<short sha>-<version>, e.g. v4")
    ap.add_argument("--image", default="kanta", help="image name (default: kanta)")
    ap.add_argument("--registry", choices=list(REGISTRIES), default="refinery",
                    help="the registry to push to (default: refinery)")
    ap.add_argument("--push", action="store_true", help="push the image after a successful build")
    ap.add_argument("--args", default="", help="extra arguments for docker build, e.g. '--no-cache'")
    args = ap.parse_args()

    rev = git("rev-parse", "--short", "HEAD")
    tag = f"{rev}-{args.version}" if args.version else rev
    if not DOCKER_TAG.fullmatch(tag):
        raise SystemExit(f"Not a valid Docker tag: {tag!r} (letters, digits, '.', '_', '-'; at most 128 characters)")
    image = f"{REGISTRIES[args.registry]}{args.image}:{tag}"

    print(f"Building commit {rev} ({git('log', '-1', '--format=%s', rev)}) → {image}")
    dirty = git("status", "--porcelain", "--", *INPUTS)
    if dirty:
        print("NOTE: uncommitted changes, NOT in the image (it is built from the commit):\n"
              + "\n".join(f"  {line}" for line in dirty.splitlines()))

    # the commit's files as the build context; the Dockerfile verifies the reference tables against the lock
    archive = subprocess.Popen(["git", "-C", str(REPO), "archive", "--format=tar", rev, *INPUTS], stdout=subprocess.PIPE)
    build = run(["docker", "build", "-t", image, "-f", "docker/Dockerfile", "--build-arg", f"GIT_REV={rev}",
                 *shlex.split(args.args), "-"], stdin=archive.stdout)
    archive.stdout.close()
    if archive.wait() != 0 or build.returncode != 0:
        raise SystemExit(f"Not built (exit {build.returncode}; a reference table that doesn't match the refs lock "
                         f"stops the build at `kanta.refs verify`, above): nothing pushed")
    if args.push:
        run(["docker", "push", image], check=True)

    # what moved upstream since the lock: information only (kanta.refs fetch, via /refs-update, takes a change)
    run(["docker", "run", "--rm", image, "python", "-m", "kanta.refs", "check", "--show", "0"])

    print(f"\n{'Pushed' if args.push else 'Built (not pushed)'}: {image}\n"
          f"In wdl/engine.json and wdl/intake.json, every kanta image:\n  \"{image}\"")


if __name__ == "__main__":
    main()
