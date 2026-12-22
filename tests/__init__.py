import datetime
import gzip
import json
import shutil
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest

from kanta import config


def fill_templates_with_mocks(
    filler_main: list[dict],
    filler_freetext: list[dict],
    filler_pheno_sex: list[dict],
    tmp_dir: Path,
) -> tuple[Path, Path, Path]:
    default_age = "12.34"
    default_day = "2000-01-23"
    default_time = "01:23"

    template_main = {
        "FINNGENID": None,
        "EVENT_AGE": default_age,
        "APPROX_EVENT_DAY": default_day,
        "TIME": default_time,
        "asiakirjaoid": "NA",
        "merkintaoid": "NA",
        "entryoid": "NA",
        "load_id": "NA",
        "file_name": "NA",
        "laboratoriotutkimusoid": "NA",
        "laboratoriotutkimusnimike": "NA",
        "paikallinentutkimusnimike_koodi": "NA",
        "paikallinentutkimusnimike_selite": "NA",
        "tutkimuskoodistonjarjestelma": "NA",
        "tiedonlahde": "NA",
        "tutkimusvastauksentila": "NA",
        "tutkimustulosarvo": "NA",
        "tutkimustulosyksikko": "NA",
        "tutkimuksennaytelaatu": "NA",
        "tutkimuksentekotapa": "NA",
        "tuloksenpoikkeavuus": "NA",
        "viitearvoryhma": "NA",
        "viitevalialkuarvo": "NA",
        "viitevalialkuyksikko": "NA",
        "viitevaliloppuarvo": "NA",
        "viitevaliloppuyksikko": "NA",
        "palvelutuottaja_organisaatio": "NA",
    }

    template_freetext = {
        "FINNGENID": None,
        "EVENT_AGE": default_age,
        "APPROX_EVENT_DAY": default_day,
        "TIME": default_time,
        "asiakirjaoid": "NA",
        "merkintaoid": "NA",
        "entryoid": "NA",
        "load_id": "NA",
        "file_name": "NA",
        "tutkimustulosteksti": None,
        "viitevaliteksti": "NA",
    }

    # NOTE(Vincent 2026-08-14) Inputs are TSV files which are untyped strings, so make sure we are
    # not setting typed-values here.
    check_values_all_strings(filler_main, "main")
    check_values_all_strings(filler_freetext, "freetext")
    check_values_all_strings(filler_pheno_sex, "pheno_sex")

    template_pheno_sex = {"FINNGENID": None, "SEX": None}

    lines_main = fill_template(template_main, filler_main, "main")
    lines_freetext = fill_template(template_freetext, filler_freetext, "freetext")
    lines_pheno_sex = fill_template(template_pheno_sex, filler_pheno_sex, "pheno_sex")

    path_main = tmp_dir / "main.txt.gz"
    path_freetext = tmp_dir / "freetext.txt.gz"
    path_pheno_sex = tmp_dir / "pheno_sex.txt.gz"

    lines_to_gzip(lines_main, path_main)
    lines_to_gzip(lines_freetext, path_freetext)
    lines_to_gzip(lines_pheno_sex, path_pheno_sex)

    return path_main, path_freetext, path_pheno_sex


def check_values_all_strings(filler: list[dict], filler_name: str):
    errors = []
    for ii, row in enumerate(filler):
        for col, val in row.items():
            if not isinstance(val, str):
                errors.append(f" {filler_name} [{ii}]: value for {col} is not a string (is {type(val)})")

    assert not errors, (
        "All values must be strings, but some are not:\n\n" +
        "\n".join(errors)
    )


def fill_template(template: dict, filler: list[dict], filler_name: str):
    lines = []

    for ii, fill in enumerate(filler):
        new_line = template | fill
        missing_vals = [col for col, val in new_line.items() if not val]
        assert not missing_vals, (
            f"Missing values for this required columns in {filler_name}[{ii}]: {missing_vals}"
        )
        lines.append(new_line)

    return lines


def lines_to_gzip(filled_lines: list[dict], output_path: str | Path):
    (
        pl.DataFrame(filled_lines).write_csv(
            file=output_path, separator="\t", compression="gzip"
        )
    )


def gzip_file(existing_file: Path, output_dir: Path) -> Path:
    output_file = output_dir / f"{existing_file.name}.gz"

    with open(existing_file, "rb") as f_in, gzip.open(output_file, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)

    return output_file


def run_module(module: str, *args, out_dir: Path) -> None:
    """python -m <module> <args> with this interpreter; fails the test with its output if it exits non-zero."""
    command = [sys.executable, "-m", module, *map(str, args)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=60)
    assert result.returncode == 0, (f"{' '.join(command)}\nfailed with exit code {result.returncode} (outputs kept in "
                                    f"{out_dir})\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}")


def run_pipeline(main_gz: Path, freetext_gz: Path, pheno: Path, out_dir: Path) -> Path:
    """python -m kanta.intake, then python -m kanta.engine (the commands the data environment runs; the engine's as the
    WDL runs it) on the inputs into out_dir. Checks the engine wrote every output the WDL takes, and returns the release
    file as JSON (parquet_to_ppjson)."""
    source_list = out_dir / "source_list.tsv"
    source_list.write_text(f"{main_gz}\t{freetext_gz}\n")
    run_module("kanta.intake", "--source-list-file", source_list, "--phenotype-file", pheno, "--output-dir", out_dir,
               "--prefix", "t", out_dir=out_dir)
    run_module("kanta.engine", "--input-file", out_dir / "t.parquet", "--output-prefix", out_dir / "t_engine",
               out_dir=out_dir)
    missing = [f.name for f in (out_dir / f"t_engine{s}" for s in (".parquet", "_errors.parquet", "_RELEASE.parquet",
                                                                     "_unit_lookup.tsv", ".log")) if not f.exists()]
    assert not missing, f"the engine did not write {missing}"
    # NOTE(Vincent 2026-08-26) The golden is JSON and the output parquet, which aren't directly compatible (JSON has
    # no datetime type), so the release is converted to JSON first and the two compared as JSON: a compromise.
    return parquet_to_ppjson(out_dir / "t_engine_RELEASE.parquet")


def run_mocks(mock_main: list[dict], mock_freetext: list[dict], mock_pheno_sex: list[dict], out_dir: Path) -> list[dict]:
    """run_pipeline on mock rows (fill_templates_with_mocks); returns the release rows."""
    main_gz, freetext_gz, pheno_gz = fill_templates_with_mocks(mock_main, mock_freetext, mock_pheno_sex, out_dir)
    return json.loads(run_pipeline(main_gz, freetext_gz, pheno_gz, out_dir).read_text(encoding="utf-8"))


def parquet_to_ppjson(file: Path) -> Path:
    output_ppjson = file.with_suffix(".json")

    rows = pl.read_parquet(file).to_dicts()
    with open(output_ppjson, "x") as ff:
        json.dump(
            rows,
            ff,
            indent=2,
            # Convert non-native JSON types to strings
            default=to_json_compatible
        )

    return output_ppjson


def to_json_compatible(val) -> str:
    if isinstance(val, datetime.datetime):
        return val.strftime(config.DATE_TIME_FORMAT)
    return str(val)


# --- Golden files ------------------------------------------------------------------------------------------------
# A golden test compares the engine's release output (as JSON, see parquet_to_ppjson) with an output_GOLDEN.json next to
# its inputs. The only way to write a golden is `pytest --update-goldens` (tests/conftest.py); goldens are never edited
# by hand, and an update is a commit of its own (`goldens: <reason>`, the diff below in its body).

def _short(val, width: int = 60) -> str:
    text = repr(val)
    return text if len(text) <= width else text[: width - 1] + "…"


def diff_rows(golden: list[dict], actual: list[dict]) -> list[str]:
    """Column-level differences between two lists of rows, compared by position:
    `row 3: MEASUREMENT_UNIT 'g/l' → 'g/L'`. Empty when they are equal."""
    out = []
    for ii in range(max(len(golden), len(actual))):
        old = golden[ii] if ii < len(golden) else None
        new = actual[ii] if ii < len(actual) else None
        if old == new:
            continue
        if new is None:
            out.append(f"row {ii + 1}: missing (in the golden, not in the output)")
            continue
        if old is None:
            out.append(f"row {ii + 1}: extra (in the output, not in the golden)")
            continue
        changes = []
        for col in list(old) + [c for c in new if c not in old]:
            if col not in new:
                changes.append(f"{col} {_short(old[col])} → (column gone)")
            elif col not in old:
                changes.append(f"{col} (new column) → {_short(new[col])}")
            elif old[col] != new[col]:
                changes.append(f"{col} {_short(old[col])} → {_short(new[col])}")
        out.append(f"row {ii + 1}: " + "\n        ".join(changes))
    return out


def check_golden(actual_file: Path, golden_file: Path, update: bool, max_lines: int = 30):
    """Compare the JSON output `actual_file` with `golden_file` and fail with the column-level differences.

    With update (pytest --update-goldens): print the differences, copy the output over the golden byte for byte (the
    same JSON writer, so an unchanged output leaves the file unchanged) and report the test as skipped, so a run that
    rewrote goldens never looks like a clean pass. A missing golden counts as empty: a new golden test is written by
    running it once with --update-goldens."""
    actual = json.loads(Path(actual_file).read_text(encoding="utf-8"))
    golden = json.loads(golden_file.read_text(encoding="utf-8")) if golden_file.exists() else []
    diffs = diff_rows(golden, actual)
    if update:
        if diffs or not golden_file.exists():
            shutil.copyfile(actual_file, golden_file)
            pytest.skip(f"{golden_file}: rewritten, {len(diffs)} row(s) changed:\n" + "\n".join(diffs[:max_lines]))
        return
    if not golden_file.exists():
        raise AssertionError(f"{golden_file} not found: write it with `pytest <this test> --update-goldens`")
    if diffs:
        more = f"\n… and {len(diffs) - max_lines} more row(s)" if len(diffs) > max_lines else ""
        raise AssertionError(
            f"Output differs from {golden_file} in {len(diffs)} row(s):\n\n" + "\n".join(diffs[:max_lines]) + more +
            f"\n\nFull diff: diff {golden_file} {actual_file}\n"
            "If every difference is intended: report them, get approval, then `pytest <this test> --update-goldens` "
            "and commit the golden on its own (`goldens: <reason>`)."
        )
