"""The QC portal's commands.

  python -m kanta.qc_portal run   [run_qc_all.sh options]   sp_qc and audit over every OMOP with >= MIN_ROWS rows, in
                                                           parallel, scheduled by memory (prepare, then the jobs)
  python -m kanta.qc_portal sp    [options]                 sp_qc: OMOPs by Service Provider (python -m kanta.qc_portal.sp_qc)
  python -m kanta.qc_portal audit [options]                 the reference-range audit (python -m kanta.qc_portal.audit)
  python -m kanta.qc_portal site  [options]                 the portal: gated tables, then the static site
                                                           (python -m kanta.qc_portal.portal)

Each command's --help gives its options. Every output of a run goes into one folder per input
(config.QC_ROOT/<input name>/, or --run-dir).
"""
import os
import sys
from pathlib import Path

COMMANDS = {"sp": "kanta.qc_portal.sp_qc", "audit": "kanta.qc_portal.audit", "site": "kanta.qc_portal.portal"}


def main(argv=None):
    argv = list(sys.argv[1:] if argv is None else argv)
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 0 if argv else 2
    cmd, rest = argv[0], argv[1:]
    if cmd == "run":
        script = Path(__file__).with_name("run_qc_all.sh")
        os.environ.setdefault("PYTHON", sys.executable)  # the jobs run with this same interpreter
        os.execvp("bash", ["bash", str(script), *rest])
    if cmd not in COMMANDS:
        print(f"unknown command {cmd!r}: run, {', '.join(COMMANDS)}", file=sys.stderr)
        return 2
    import importlib
    module = importlib.import_module(COMMANDS[cmd])
    sys.argv = [f"python -m kanta.qc_portal {cmd}", *rest]
    return module.main()


if __name__ == "__main__":
    sys.exit(main())
