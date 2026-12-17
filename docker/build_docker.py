#!/usr/bin/python3
import shlex, os, argparse, subprocess, sys
from pathlib import Path

path = Path(__file__).parent.absolute()

# Path Constants
REFINERY_PATH = "europe-west1-docker.pkg.dev/finngen-refinery-dev/fg-refinery-registry/"
SB_PATH = "eu.gcr.io/finngen-sandbox-v3-containers/"

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build (and push) the kanta image: the package from src/, for intake.wdl and engine.wdl")

    parser.add_argument("--image", type=str, help="name of image", default='kanta')
    parser.add_argument("--version", type=str, required=True,
                        help="image tag, e.g. v4-restructure: put the same tag in wdl/intake.json and wdl/engine.json")
    parser.add_argument("--push", action='store_true')
    parser.add_argument("--args", type=str, default='')
    parser.add_argument("--skip-refs-check", action="store_true",
                        help="build without checking the reference tables against the lock and upstream (injection, harmonisation)")
    
    # New argument for choosing the registry path
    parser.add_argument("--registry", 
                        choices=['refinery', 'sandbox'], 
                        default='refinery', 
                        help="Choose the destination registry (default: refinery)")

    args = parser.parse_args()

    # Determine which base path to use
    base_path = REFINERY_PATH if args.registry == 'refinery' else SB_PATH
    full_image_tag = f"{base_path}{args.image}:{args.version}"

    # Before building: the reference tables in the repo (what the image copies) must match the refs lock (verify), and
    # upstream must have nothing newer for the tables that carry the mapping (check: the injection results and the
    # harmonisation table with the OMOP mapping, on GitHub). check never writes; a failed download is only a warning.
    # Run with the kanta venv as the kpy alias does (README); without it, a warning. Update with /refs-update.
    def refs(*a):
        env = {**os.environ, "UV_PROJECT_ENVIRONMENT": os.environ.get("UV_PROJECT_ENVIRONMENT",
                                                                       os.path.expanduser("~/.venvs/kanta"))}
        cmd = ["uv", "run", "--locked", "--project", str(path.parent), "python", "-m", "kanta.refs", *a]
        print("Running: " + " ".join(cmd), flush=True)
        try:
            rc = subprocess.run(cmd, env=env).returncode
        except OSError as e:
            rc = f"not run: {e}"
        if rc not in (0, 1):  # 1: a mismatch or an upstream change; anything else: kanta.refs didn't run
            print(f"WARNING: kanta.refs {a[0]} did not run ({rc}): reference tables not checked")
        return rc
    if not args.skip_refs_check:
        if refs("verify") == 1:
            raise SystemExit("The reference tables don't match the refs lock (above): not built")
        if refs("check", "--strict", "--show", "10", "injection", "harmonisation") == 1:
            print("Upstream has newer reference tables (above): update them with /refs-update first, or build with "
                  "the current ones.")
            try:
                answer = input("Build anyway with the current ones? [y/N] ") if sys.stdin.isatty() else ""
            except EOFError:
                answer = ""
            if answer.strip().lower() not in ("y", "yes"):
                raise SystemExit("Not built (--skip-refs-check builds without asking)")

    # Build Command
    build_cmd = f"docker build -t {full_image_tag} -f {os.path.join(path, 'Dockerfile')} {path.parent} {args.args}"
    print(f"Running: {build_cmd}")
    subprocess.run(shlex.split(build_cmd), check=True)  # a failed build stops here: nothing is pushed

    # Push Command
    if args.push:
        push_cmd = f"docker push {full_image_tag}"
        print(f"Running: {push_cmd}")
        subprocess.run(shlex.split(push_cmd), check=True)
