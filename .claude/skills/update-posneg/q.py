#!/usr/bin/env python3
"""This skill's review runner: ../_shared/review.py with this folder's spec.py (see q.py --help and spec.py)."""
import runpy
import sys
from pathlib import Path

here = Path(__file__).resolve().parent
sys.argv[1:1] = ["--spec", str(here / "spec.py")]
runpy.run_path(str(here.parent / "_shared" / "review.py"), run_name="__main__")
