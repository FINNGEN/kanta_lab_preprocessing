import hashlib
import logging
import os
import platform
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from kanta import config
from kanta.refs import lock as refs_lock

logger = logging.getLogger(__name__)


def configure_logging(log_file: Path, *, level: int = logging.INFO) -> None:
    """Attach a console + file handler to the "kanta" logger, shared by all kanta.* loggers."""
    logger = logging.getLogger("kanta")
    logger.setLevel(level)

    formatter = logging.Formatter("%(asctime)s - %(levelname)-8s - %(message)s", "%Y-%m-%d %H:%M:%S")

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)

    file_handler = logging.FileHandler(log_file, mode="w")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)


def format_duration(seconds: float) -> str:
    """Format a duration in seconds as H:MM:SS, for logging step timings."""
    return str(timedelta(seconds=round(seconds)))


# The run's metadata at the top of the engine log (<prefix>.log), so the log says what made the output:
#     META start          2026-12-17T08:00:00+00:00
#     META input_file     /path/tidied.parquet
#     META output_prefix  finngen_R15_kanta
#     META args           chunk_size=… n_workers=… test=False release=True
#     META code           sha256 <hash of the package's .py files> (<n> files)
#     META python         3.14.0
#     META table          <path under the kanta package> sha256 <sha256>        one line per file in engine/data
#     META ref            <name> sha256 <sha256> fetched <date> commit <commit>  one line per refs lock entry
# One "META <key> <value>" per line, after the log's "<time> - INFO - " prefix; tools that read a run (the review
# skills: the table a tally was made with) read them back with parse_header.
META_LINE = re.compile(r"\bMETA (\S+)\s+(.*)$")


def code_files(package: Path | None = None) -> list[Path]:
    """The package's Python files (src/kanta/**/*.py), sorted; no caches."""
    package = package or Path(config.__file__).parent
    return sorted(p for p in package.rglob("*.py") if "__pycache__" not in p.parts)


def code_hash(package: Path | None = None) -> str:
    """sha256 over the package's Python files (each one's path under the package, then its bytes): the same in the
    image and in a checkout of the same code, with no git needed (the data side has none)."""
    package = package or Path(config.__file__).parent
    h = hashlib.sha256()
    for p in code_files(package):
        h.update(p.relative_to(package).as_posix().encode() + b"\0")
        h.update(p.read_bytes() + b"\0")
    return h.hexdigest()


def table_files() -> list[Path]:
    """Every file under engine/data (the tables the engine reads), sorted; no caches."""
    return sorted(p for p in config.DATA_DIR.rglob("*") if p.is_file() and "__pycache__" not in p.parts)


def header_lines(*, input_file, output_prefix, **args) -> list[tuple[str, str]]:
    """(key, value) for each META line, in order; args are the engine's other options (chunk_size, n_workers, ...)."""
    out = [("start", datetime.now(timezone.utc).isoformat(timespec="seconds")),
           ("input_file", str(input_file)),
           ("output_prefix", str(output_prefix)),
           ("args", " ".join(f"{k}={v}" for k, v in args.items())),
           ("code", f"sha256 {code_hash()} ({len(code_files())} files)"),
           # the commit of the kanta image (docker/Dockerfile sets KANTA_GIT_REV); empty outside an image
           ("image_commit", os.environ.get("KANTA_GIT_REV") or "-"),
           ("python", platform.python_version())]
    package = Path(config.__file__).parent
    out += [("table", f"{p.relative_to(package)} sha256 {refs_lock.sha256(p)}") for p in table_files()]
    for name, e in refs_lock.read_lock().items():
        out.append(("ref", f"{name} sha256 {e['sha256']} fetched {e['fetched'] or '-'} commit {e['commit'] or '-'}"))
    return out


def log_header(**kwargs) -> None:
    """Write the META lines at the top of the log (see META_LINE above)."""
    lines = header_lines(**kwargs)
    width = max(len(k) for k, _ in lines)
    for key, value in lines:
        logger.info(f"META {key:<{width}}  {value}")


def parse_header(log_text: str) -> list[tuple[str, str]]:
    """The META lines of a log, as (key, value), in order."""
    return [(m[1], m[2].strip()) for line in log_text.splitlines() if (m := META_LINE.search(line))]
