version 1.0

workflow engine {
  input {
    File tidied_parquet
    # Separate images so a rebuild for the downstream tasks doesn't invalidate run_engine's call
    # cache (the docker image is part of the cache key): keep engine_docker (and the other
    # run_engine inputs, incl. prefix) unchanged and only the downstream tasks rerun.
    # qc_docker defaults to engine_docker.
    String engine_docker
    String? qc_docker
    String prefix = "finngen_R14_kanta_laboratory_responses_1.0"
    Boolean test = false
    Int chunk_size = 200000
    # the earlier run to compare this one with (release_diff): its engine main output <run>.parquet; its errors file
    # defaults to <run>_errors.parquet next to it (the engine's naming)
    File old_engine_parquet
    File? old_errors_parquet
  }

  String downstream_docker = select_first([qc_docker, engine_docker])
  File old_errors = select_first([old_errors_parquet, sub(old_engine_parquet, "\\.parquet$", "_errors.parquet")])

  call run_engine {
    input:
    tidied_parquet = tidied_parquet,
    docker = engine_docker,
    prefix = prefix,
    test = test,
    chunk_size = chunk_size
  }

  # QC tables built from this run's output, for curating the engine's reference data
  call abnormality {
    input:
    release_parquet = run_engine.release_parquet,
    docker = downstream_docker
  }

  call pos_tables {
    input:
    engine_parquet = run_engine.engine_parquet,
    docker = downstream_docker
  }

  # Reference tables for the next run, built from this run's output:
  # - reference-range texts -> numeric limits, checked against the rows; LIMITS feeds the next run's reference
  #   extraction (approved + final limits), UNDECIDED (still to decide on) and REJECTED (out for good) split the pairs
  #   not approved
  # - coding system -> organisation and maakunta from THL's sote register (coding_system_map.tsv, to copy into
  #   src/kanta/engine/data/ for the next run)
  call extract_regions_limits {
    input:
    engine_parquet = run_engine.engine_parquet,
    docker = downstream_docker
  }

  # Service provider -> name (coding-system organisation, or its region for private / multi-region labs), the naming
  # the QC reports use (python -m kanta.qc_portal ... --sp-names takes this table; region_people reads it too)
  call sp_names {
    input:
    engine_parquet = run_engine.engine_parquet,
    docker = downstream_docker
  }

  # Nightingale metabolomics panel + risk scores, unpacked from free text into their own tables
  call metabolomics {
    input:
    engine_parquet = run_engine.engine_parquet,
    docker = downstream_docker
  }

  # What changed since the earlier run, and why: one self-contained HTML report (figures and tables embedded)
  call release_diff {
    input:
    new_parquet = run_engine.engine_parquet,
    new_errors_parquet = run_engine.errors_parquet,
    old_parquet = old_engine_parquet,
    old_errors_parquet = old_errors,
    docker = downstream_docker
  }

  # Javier's summary tables per test name x unit (for the OMOP mapping), every row > 5 people
  call summaries {
    input:
    engine_parquet = run_engine.engine_parquet,
    # the dated run name for upstreamSettings.yaml: get_date is volatile, so summaries reruns on each new day
    run_name = get_date.release_name,
    docker = downstream_docker
  }

  # unit_mapping.txt rule by rule, with what each rule changed in this run (for reviewing the unit rules)
  call unit_review {
    input:
    engine_parquet = run_engine.engine_parquet,
    docker = downstream_docker
  }

  call get_date { input: prefix = prefix }
  call release {
    input:
    prefix = prefix,
    release_name = get_date.release_name,
    engine_parquet_path = "~{run_engine.engine_parquet}",
    errors_parquet_path = "~{run_engine.errors_parquet}",
    unit_lookup_path = "~{run_engine.unit_lookup}",
    release_parquet_path = "~{run_engine.release_parquet}",
    log_path = "~{run_engine.log}",
    metabolomics_biomarkers_path = "~{metabolomics.biomarkers}",
    metabolomics_risks_path = "~{metabolomics.risks}",
    unit_mapping_review_path = "~{unit_review.unit_mapping_review}",
    # every copied file lands on the local disk
    disk_gb = ceil(size([run_engine.engine_parquet, run_engine.errors_parquet,
                         run_engine.unit_lookup, run_engine.release_parquet, run_engine.log,
                         metabolomics.biomarkers, metabolomics.risks,
                         unit_review.unit_mapping_review], "GB")) + 20
  }

  output {
    String release_name = get_date.release_name
    File engine_parquet = release.engine_parquet
    File errors_parquet = release.errors_parquet
    File unit_lookup = release.unit_lookup
    File unit_mapping_review = release.unit_mapping_review
    File release_parquet = release.release_parquet
    File log = release.log
    File abnormality_table = abnormality.table
    File pos_neg_summary = pos_tables.pos_neg_summary
    File pos_neg_summary_pasteable = pos_tables.pos_neg_summary_pasteable
    File plusplus_summary = pos_tables.plusplus_summary
    File plusplus_summary_pasteable = pos_tables.plusplus_summary_pasteable
    File ref_text_table = extract_regions_limits.table
    File ref_text_limits = extract_regions_limits.limits
    File ref_text_limits_full = extract_regions_limits.limits_full
    File ref_text_undecided = extract_regions_limits.undecided
    File ref_text_rejected = extract_regions_limits.rejected
    File coding_system_map = extract_regions_limits.coding_system_map
    File service_provider_names = sp_names.names
    File metabolomics_biomarkers = release.metabolomics_biomarkers
    File metabolomics_risks = release.metabolomics_risks
    File release_diff_report = release_diff.report
    File summary_test = summaries.test
    File summary_unit_source = summaries.unit_source
    File summary_values_source = summaries.values_source
    File summary_values = summaries.values
    File summary_outcomes = summaries.outcomes
    File summary_reference = summaries.reference
    File summary_settings = summaries.settings
  }
}


task run_engine {
  input {
    File tidied_parquet
    String docker
    String prefix
    Boolean test
    Int chunk_size
  }

  Int cpus = 64
  command <<<
    set -euxo pipefail
    echo "cpus: $(nproc) ~{cpus}"
    # The reference tables (injection results, harmonisation table, THL list) are the snapshots in the image, pinned in
    # src/kanta/refs/refs.lock.tsv: no download during the run. Update them with python -m kanta.refs fetch, then rebuild.
    # The engine writes its chunk files under tempfile.mkdtemp(), i.e. /tmp by default,
    # which lives on the boot disk in Cromwell. Point it at the sized local disk instead.
    mkdir -p tmp
    export TMPDIR="$(pwd)/tmp"
    python3 -m kanta.engine \
      --input-file ~{tidied_parquet} \
      --output-prefix ~{prefix} \
      --chunk-size ~{chunk_size} \
      ~{if test then "--test" else ""}
  >>>

  output {
    File engine_parquet = "~{prefix}.parquet"
    File errors_parquet = "~{prefix}_errors.parquet"
    # every unit spelling of >= 5 people and what the unit cleaning makes of it
    File unit_lookup = "~{prefix}_unit_lookup.tsv"
    File release_parquet = "~{prefix}_RELEASE.parquet"
    File log = "~{prefix}.log"
  }

  runtime {
    noAddress: false
    docker: docker
    cpu: "~{cpus}"
    memory: "64 GB"
    disks: "local-disk ~{ceil(size(tidied_parquet, 'GB') * 10) + 50} SSD"
    maxRetries: 2
  }
}


task abnormality {
  input {
    File release_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # Per-OMOP_ID abnormality limits (engine's abnormality_estimation.table.tsv), estimated
    # from TEST_OUTCOME on QC_PASS > 0 rows. DuckDB spills to the working directory.
    python3 -m kanta.learn.abnormality --parquet_file ~{release_parquet}
    # the table is committed: fail the task on any count under the privacy threshold (people, low_people, high_people)
    python3 -m kanta.privacy scan abnormality_estimation.table.tsv
  >>>

  output {
    File table = "abnormality_estimation.table.tsv"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(release_parquet, 'GB') * 3) + 20} HDD"
  }
}


task pos_tables {
  input {
    File engine_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # Free-text pos/neg and "+" summaries vs. the engine's negpos_mapping.tsv /
    # kanta_plusplus_abnormality.tsv. Needs the main output: _RELEASE has no free text.
    python3 -m kanta.learn.posneg ~{engine_parquet}
    # the tables are curated into committed ones: fail the task on any count under the privacy threshold
    python3 -m kanta.privacy scan pos_neg_summary.tsv pos_neg_summary_pasteable.tsv plusplus_summary.tsv plusplus_summary_pasteable.tsv
  >>>

  output {
    File pos_neg_summary = "pos_neg_summary.tsv"
    File pos_neg_summary_pasteable = "pos_neg_summary_pasteable.tsv"
    File plusplus_summary = "plusplus_summary.tsv"
    File plusplus_summary_pasteable = "plusplus_summary_pasteable.tsv"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 2) + 20} HDD"
  }
}


task extract_regions_limits {
  input {
    File engine_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # Rows per test name x reference text, the limits parsed from each text, and the value/sex/age checks.
    # Step 1 is one duckdb pass; its cache and spill files go to ./tmp on the local disk.
    python3 -m kanta.learn.ref_text_limits --input ~{engine_parquet} --out . --tmp tmp
    # Coding systems seen in >= 5 people -> organisation and maakunta, from THL's sote register (bundled in the
    # image, kanta/refs/data): coding_system_map.tsv (the engine's table, no counts)
    python3 -m kanta.learn.coding_system_map --input ~{engine_parquet} --out .
    # the tables to commit: fail the task on any count under the privacy threshold (LIMITS_FULL stays on the data side)
    python3 -m kanta.privacy scan ref_text_table_LIMITS.tsv coding_system_map.tsv
  >>>

  output {
    File table = "ref_text_table.tsv"
    File limits = "ref_text_table_LIMITS.tsv"
    File limits_full = "ref_text_table_LIMITS_FULL.tsv"
    File undecided = "ref_text_table_UNDECIDED.tsv"
    File rejected = "ref_text_table_REJECTED.tsv"
    File coding_system_map = "coding_system_map.tsv"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 2) + 20} HDD"
  }
}


task sp_names {
  input {
    File engine_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # One group-by (SP x organisation x maakunta) over the engine output: few groups, little memory
    python3 -m kanta.report.sp_names --input ~{engine_parquet} --out . --memory-limit 12GB
  >>>

  output {
    File names = "kanta_sp_names.tsv"
  }

  runtime {
    docker: docker
    cpu: 4
    memory: "16 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB')) + 20} HDD"
  }
}


task metabolomics {
  input {
    File engine_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # Nightingale panel (S-NGMuut) and the 8 disease-risk scores, parsed out of free text.
    # Needs the main output: _RELEASE has no free text. Single-threaded, streams in batches.
    python3 -m kanta.products.metabolomics --input ~{engine_parquet} --out .
  >>>

  output {
    File biomarkers = "nightingale_results_metabolomics.tsv.gz"
    File risks = "nightingale_results_risks.tsv.gz"
  }

  runtime {
    docker: docker
    cpu: 2
    memory: "16 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 3 / 2) + 20} HDD"
  }
}


task release_diff {
  input {
    File new_parquet
    File new_errors_parquet
    File old_parquet
    File old_errors_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # One report of what changed since the earlier run, and why: per OMOP concept (rows, people, values, outcomes,
    # failed QC, reference limits), per test x unit its mapping (OMOP, unit, harmonised unit, conversion factor) and
    # the reference limits by source. The errors files are passed explicitly (each input is in a folder of its own).
    export MPLCONFIGDIR="$(pwd)/mpl"
    python3 -m kanta.report.release_diff --old ~{old_parquet} --new ~{new_parquet} \
      --new-errors ~{new_errors_parquet} --old-errors ~{old_errors_parquet} --out release_diff
    ls -l release_diff
  >>>

  output {
    File report = "release_diff/release_diff.html"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    # both inputs, plus duckdb's spill (people per concept and per pair)
    disks: "local-disk ~{ceil(size(new_parquet, 'GB') + size(old_parquet, 'GB')) * 2 + 50} HDD"
  }
}


task summaries {
  input {
    File engine_parquet
    String run_name
    String docker
  }

  command <<<
    set -euxo pipefail
    # Per test name x unit: counts, unit and value sources, value deciles, outcomes, median reference limits per side,
    # sex and age (summaryReference, with the limits filled from text), and upstreamSettings.yaml. Needs the main
    # output (post-injection unit). Ends with an independent privacy check (kanta.report.summaries_check) and fails
    # when it finds a problem.
    python3 -m kanta.report.summaries --input ~{engine_parquet} --run-name ~{run_name} --out . --out-cache cache
  >>>

  output {
    File test = "summaryTest.tsv"
    File unit_source = "summaryUnitSource.tsv"
    File values_source = "summaryValuesSource.tsv"
    File values = "summaryValues.tsv"
    File outcomes = "summaryOutcomes.tsv"
    File reference = "summaryReference.tsv"
    File settings = "upstreamSettings.yaml"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 2) + 40} HDD"
  }
}


task unit_review {
  input {
    File engine_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # unit_mapping.txt rule by rule, plus the spellings only the regexes (UNIT_REPLACEMENTS) change: records, people,
    # test names, OMOP IDs and share harmonised per rule in this run (each row's unit as sent, source::MEASUREMENT_UNIT,
    # run through the unit cleaning). Appended spellings of < 5 people are left out, as in _unit_lookup.tsv.
    python3 -m kanta.report.unit_review --input ~{engine_parquet} \
      --out unit_mapping_review.tsv --tmp cache --drop-below-threshold
  >>>

  output {
    File unit_mapping_review = "unit_mapping_review.tsv"
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB')) + 20} HDD"
  }
}


# <prefix>_<today>. Volatile: never call-cached, so the date is always today's even when every other task is cached.
# Runtime from the workflow options' defaults (google_inputs.json).
task get_date {
  input { String prefix }
  command <<< date -u +%Y_%m_%d | tr -d '\n' >>>
  output { String release_name = prefix + "_" + read_string(stdout()) }
  meta { volatile: true }
}


task release {
  input {
    String prefix
    String release_name
    # gs:// paths (String, not File): nothing is localized, the files are read through the gcsfuse mount
    String engine_parquet_path
    String errors_parquet_path
    String unit_lookup_path
    String release_parquet_path
    String log_path
    # Unprefixed downstream outputs, published with the release name in front: the metabolomics tables and the unit
    # mapping review
    String metabolomics_biomarkers_path
    String metabolomics_risks_path
    String unit_mapping_review_path
    Int disk_gb
  }

  command <<<
    set -euxo pipefail
    name="~{release_name}"
    #gcsfuze trick to avoide localization (very slow with HDD and pointless in this case)
    to_fuse() { echo "$1" | sed 's|gs://[^/]*/|/mnt/disks/gcs/|'; }
    for f in ~{engine_parquet_path} ~{errors_parquet_path} ~{unit_lookup_path} ~{release_parquet_path} ~{log_path}; do
      base=$(basename "$f")
      cp "$(to_fuse "$f")" "./${base/~{prefix}/$name}"
    done
    # These names have no prefix to replace: the release name goes in front
    for f in ~{metabolomics_biomarkers_path} ~{metabolomics_risks_path} ~{unit_mapping_review_path}; do
      cp "$(to_fuse "$f")" "./${name}_$(basename "$f")"
    done
    ls -l
  >>>

  output {
    File engine_parquet = "~{release_name}.parquet"
    File errors_parquet = "~{release_name}_errors.parquet"
    File unit_lookup = "~{release_name}_unit_lookup.tsv"
    File release_parquet = "~{release_name}_RELEASE.parquet"
    File log = "~{release_name}.log"
    File metabolomics_biomarkers = "~{release_name}_nightingale_results_metabolomics.tsv.gz"
    File metabolomics_risks = "~{release_name}_nightingale_results_risks.tsv.gz"
    File unit_mapping_review = "~{release_name}_unit_mapping_review.tsv"
  }

  runtime { disks: "local-disk ~{disk_gb} HDD" }
}
