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

  # The tables the review skills turn into src/kanta/engine/data for the next run: per-OMOP abnormality limits
  # (/learn-update), the pos/neg and "+" texts (/update-posneg) and the reference texts with their checks (/update-ref)
  call learn {
    input:
    engine_parquet = run_engine.engine_parquet,
    release_parquet = run_engine.release_parquet,
    docker = downstream_docker
  }

  call get_date { input: prefix = prefix }

  # The reports on the engine output: summaries, SP names, unit review, release diff.
  # Volatile through release_name (get_date), so it reruns on each new day and names its files with it itself.
  call report {
    input:
    engine_parquet = run_engine.engine_parquet,
    errors_parquet = run_engine.errors_parquet,
    old_parquet = old_engine_parquet,
    old_errors_parquet = old_errors,
    release_name = get_date.release_name,
    docker = downstream_docker
  }

  # The data products unpacked from the engine output: the metabolomics tables. Takes release_name like report (so it
  # also reruns on each new day) and names its files with it, so release need not wait for it.
  call products {
    input:
    engine_parquet = run_engine.engine_parquet,
    release_name = get_date.release_name,
    docker = downstream_docker
  }

  # Only the engine outputs: it starts as soon as run_engine is done, side by side with learn, report and products
  call release {
    input:
    prefix = prefix,
    release_name = get_date.release_name,
    engine_parquet_path = "~{run_engine.engine_parquet}",
    errors_parquet_path = "~{run_engine.errors_parquet}",
    unit_lookup_path = "~{run_engine.unit_lookup}",
    release_parquet_path = "~{run_engine.release_parquet}",
    log_path = "~{run_engine.log}",
    # every copied file lands on the local disk
    disk_gb = ceil(size([run_engine.engine_parquet, run_engine.errors_parquet,
                         run_engine.unit_lookup, run_engine.release_parquet, run_engine.log], "GB")) + 20
  }

  output {
    String release_name = get_date.release_name
    # each array is one subfolder of the release folder (scripts/release/copy_outputs.py, LAYOUTS)
    File engine_parquet = release.engine_parquet
    File release_parquet = release.release_parquet
    File errors_parquet = release.errors_parquet
    File log = release.log
    File release_diff_report = report.release_diff_report
    Array[File] summaries = report.summaries
    Array[File] metabolomics = products.metabolomics
    Array[File] units = [release.unit_lookup, report.unit_mapping_review]
    Array[File] tallies = learn.tallies
    File abnormality_table = learn.abnormality_table
    File service_provider_names = report.sp_names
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
    # The reference tables (injection results, harmonisation table, THL list, organisation codes) are the snapshots in
    # the image, pinned in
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


task learn {
  input {
    File engine_parquet
    File release_parquet
    String docker
  }

  command <<<
    set -euxo pipefail
    # Per-OMOP_ID abnormality limits (engine's abnormality_estimation.table.tsv), estimated from TEST_OUTCOME on
    # QC_PASS > 0 rows of the release file. DuckDB spills to the working directory.
    python3 -m kanta.learn.abnormality --parquet_file ~{release_parquet}
    # The tallies the review skills read (nothing here is copied into the engine as is):
    # - the free texts pos_text_mapping.tsv can map (pos/neg on any test, "+" per test), for /update-posneg
    python3 -m kanta.learn.posneg ~{engine_parquet}
    # - per test name x reference text: the limits parsed from each text, the value/sex/age checks and their
    #   people-gated evidence, for /update-ref. Step 1 is one duckdb pass; its cache (row-level, never an output) and
    #   spill files go to ./tmp on the local disk.
    python3 -m kanta.learn.ref_text_limits --input ~{engine_parquet} --out . --tmp tmp
    # all three leave the data side (the abnormality table is committed): fail the task on any count under the
    # privacy threshold
    python3 -m kanta.privacy scan abnormality_estimation.table.tsv pos_text_tally.tsv ref_text_tally.tsv
  >>>

  output {
    File abnormality_table = "abnormality_estimation.table.tsv"
    Array[File] tallies = ["pos_text_tally.tsv", "ref_text_tally.tsv"]
  }

  runtime {
    docker: docker
    cpu: 8
    memory: "32 GB"
    disks: "local-disk ~{ceil(size(release_parquet, 'GB') * 3 + size(engine_parquet, 'GB') * 2) + 20} HDD"
  }
}


task report {
  input {
    File engine_parquet
    File errors_parquet
    File old_parquet
    File old_errors_parquet
    String release_name
    String docker
  }

  Int cpus = 16
  command <<<
    set -euxo pipefail
    name="~{release_name}"
    export MPLCONFIGDIR="$(pwd)/mpl"
    # Two lanes side by side, each duckdb step with half the cores and 20GB of the 64GB, so they fit together.
    half=$(( $(nproc) / 2 ))
    # Lane 1, the longest step: per test name x unit, counts, unit and value sources, value deciles, outcomes, pos/neg
    # and below/above readings of the free text (summaryPosNeg), median reference limits per side, sex and age
    # (summaryReference, with the limits filled from text), and upstreamSettings.yaml. Needs the main output
    # (post-injection unit). Ends with an independent privacy check (kanta.report.summaries_check) and fails when it
    # finds a problem. Its log goes to summaries.log, printed when it ends.
    python3 -m kanta.report.summaries --input ~{engine_parquet} --run-name "$name" --out . --out-cache cache/summaries \
      --memory-limit 20GB --threads "$half" > summaries.log 2>&1 &
    summaries_pid=$!

    # Lane 2, one step after the other:
    # - what changed since the earlier run, and why: per OMOP concept (rows, people, values, outcomes, failed QC,
    #   reference limits), per test x unit its mapping (OMOP, unit, harmonised unit, conversion factor) and the
    #   reference limits by source. The errors files are passed explicitly (each input is in a folder of its own).
    python3 -m kanta.report.release_diff --old ~{old_parquet} --new ~{engine_parquet} \
      --new-errors ~{errors_parquet} --old-errors ~{old_errors_parquet} --out release_diff \
      --memory-limit 20GB --threads "$half"
    mv release_diff/release_diff.html "${name}_release_diff.html"
    # - unit_mapping.txt rule by rule, plus the spellings only the regexes (UNIT_REPLACEMENTS) change: records, people,
    #   test names, OMOP IDs and share harmonised per rule (each row's unit as sent, source::MEASUREMENT_UNIT, run
    #   through the unit cleaning). Appended spellings of < 5 people are left out, as in _unit_lookup.tsv.
    python3 -m kanta.report.unit_review --input ~{engine_parquet} --out "${name}_unit_mapping_review.tsv" \
      --tmp cache/unit_review --drop-below-threshold --memory-limit 20GB --threads "$half"
    # - Service provider -> name (coding-system organisation, or its region for private / multi-region labs), the
    #   naming the QC reports use (python -m kanta.qc_portal ... --sp-names; region_people reads it too)
    python3 -m kanta.report.sp_names --input ~{engine_parquet} --out . --memory-limit 12GB

    status=0
    wait "$summaries_pid" || status=$?
    cat summaries.log
    exit "$status"
  >>>

  output {
    Array[File] summaries = ["summaryTest.tsv", "summaryUnitSource.tsv", "summaryValuesSource.tsv",
                             "summaryValues.tsv", "summaryOutcomes.tsv", "summaryPosNeg.tsv",
                             "summaryReference.tsv", "upstreamSettings.yaml"]
    File release_diff_report = "~{release_name}_release_diff.html"
    File unit_mapping_review = "~{release_name}_unit_mapping_review.tsv"
    File sp_names = "kanta_sp_names.tsv"
  }

  runtime {
    docker: docker
    cpu: "~{cpus}"
    memory: "64 GB"
    # the inputs, plus duckdb's spill and caches of the steps (summaries, release diff and unit review)
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 4 + size(old_parquet, 'GB') * 2) + 80} HDD"
  }
}


task products {
  input {
    File engine_parquet
    String release_name
    String docker
  }

  command <<<
    set -euxo pipefail
    name="~{release_name}"
    # Nightingale panel (S-NGMuut) and the 8 disease-risk scores, parsed out of free text.
    # Needs the main output: _RELEASE has no free text. Single-threaded, streams in batches.
    python3 -m kanta.products.metabolomics --input ~{engine_parquet} --out .
    for f in nightingale_results_metabolomics.tsv.gz nightingale_results_risks.tsv.gz; do mv "$f" "${name}_${f}"; done
  >>>

  output {
    Array[File] metabolomics = ["~{release_name}_nightingale_results_metabolomics.tsv.gz",
                                "~{release_name}_nightingale_results_risks.tsv.gz"]
  }

  runtime {
    docker: docker
    cpu: 2
    memory: "16 GB"
    disks: "local-disk ~{ceil(size(engine_parquet, 'GB') * 3 / 2) + 20} HDD"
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
    ls -l
  >>>

  output {
    File engine_parquet = "~{release_name}.parquet"
    File errors_parquet = "~{release_name}_errors.parquet"
    File unit_lookup = "~{release_name}_unit_lookup.tsv"
    File release_parquet = "~{release_name}_RELEASE.parquet"
    File log = "~{release_name}.log"
  }

  runtime { disks: "local-disk ~{disk_gb} HDD" }
}
