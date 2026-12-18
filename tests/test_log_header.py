"""The engine log's META header (kanta.log_utils): every key, the table hashes, the code hash."""
import logging
import shutil
from pathlib import Path

from kanta import config, log_utils
from kanta.refs import lock as refs_lock


def test_header_has_every_key_and_the_table_hashes(monkeypatch):
    monkeypatch.setenv("KANTA_GIT_REV", "a1b2c3d")  # set in the kanta image (docker/Dockerfile)
    lines = log_utils.header_lines(input_file="in.parquet", output_prefix="out/run", chunk_size=10, test=True)
    keys = [k for k, _ in lines]
    assert keys[:7] == ["start", "input_file", "output_prefix", "args", "code", "image_commit", "python"]
    d = dict(lines[:7])
    assert d["image_commit"] == "a1b2c3d"
    assert d["input_file"] == "in.parquet" and d["output_prefix"] == "out/run"
    assert d["args"] == "chunk_size=10 test=True"
    assert d["code"] == f"sha256 {log_utils.code_hash()} ({len(log_utils.code_files())} files)"

    tables = [v for k, v in lines if k == "table"]
    assert len(tables) == len(log_utils.table_files()) > 0
    pos = config.POS_TEXT_MAP_FILE
    assert f"engine/data/{pos.name} sha256 {refs_lock.sha256(pos)}" in tables
    assert len([k for k in keys if k == "ref"]) == len(refs_lock.read_lock())


def test_code_hash_follows_the_code_not_the_place_or_caches(tmp_path):
    package, copy = Path(config.__file__).parent, tmp_path / "elsewhere" / "kanta"
    for f in log_utils.code_files():                                 # the Python files only (what the hash reads)
        (copy / f.relative_to(package)).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(f, copy / f.relative_to(package))
    assert log_utils.code_hash(copy) == log_utils.code_hash()         # another folder, same code: same hash
    (copy / "__pycache__").mkdir(exist_ok=True)
    (copy / "__pycache__" / "x.py").write_text("cache")
    assert log_utils.code_hash(copy) == log_utils.code_hash()         # caches don't count
    (copy / "log_utils.py").write_text("# changed\n")
    assert log_utils.code_hash(copy) != log_utils.code_hash()         # a code change does


def test_log_header_round_trips_through_parse(caplog):
    with caplog.at_level(logging.INFO, logger="kanta.log_utils"):
        log_utils.log_header(input_file="in.parquet", output_prefix="out/run", release=True)
    # as written in the log file, behind the formatter's "<time> - INFO     - "
    text = "\n".join(f"2026-12-17 08:00:00 - INFO     - {r.getMessage()}" for r in caplog.records)
    expected = log_utils.header_lines(input_file="in.parquet", output_prefix="out/run", release=True)
    parsed = log_utils.parse_header(text)
    assert [kv for kv in parsed if kv[0] != "start"] == [kv for kv in expected if kv[0] != "start"]  # start: the clock
    assert [k for k, _ in parsed] == [k for k, _ in expected]
