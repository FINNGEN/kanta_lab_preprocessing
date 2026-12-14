#!/usr/bin/env bash
# sp_qc.py and audit.py over every OMOP with at least MIN_ROWS rows, in parallel, with a progress bar.
#
# 1. prepare  sp_qc.py --all --min-rows MIN_ROWS --prepare: the OMOPs' rows extracted into the shared row cache, in
#             one pass over the input (and the SP names), then the list of OMOPs
# 2. jobs     one job per OMOP and script, largest OMOPs first, at most JOBS at a time, by memory: each job has an
#             estimated peak memory (from its rows: see MEM_POINTS) and starts when the memory available now, less what
#             the running jobs may still grow by (each one's estimate less its current memory, when positive), covers
#             its estimate plus MIN_FREE_MB (the first queued job that fits, so small ones fill the gaps next to a
#             large one; one larger than the RAM less MEM_RESERVE_MB runs alone); its estimate is also its duckdb
#             memory limit; then the failed ones again, with fewer at once and larger estimates (see --jobs).
#             In the first pass the small OMOPs (under GROUP_ROWS rows) go in groups (--omop a,b,c; at most GROUP_SIZE OMOPs and about GROUP_ROWS rows each), so
#             the start-up (imports, names, duckdb) is paid once per group; its memory estimate is its largest
#             member's. Each member still gets its own log, exit code and time (from the script's RESULT lines), so
#             everything below counts OMOPs, not jobs; a member that fails is re-run on its own in the next pass
# Each job's output goes to RUN_DIR/<script>_<omop>.log (a group's own lines, before and after its OMOPs, to
# RUN_DIR/<script>_group_<first omop>.log); failed jobs are printed above the bar. The bar and its ETA
# count each job by its expected run time (interpolated from the measured times, as the memory; a running job by
# how long it has run so far), not by rows or jobs.
#
# Usage
#   python -m kanta.qc_portal run [--input FILE] [--only sp_qc|audit] [--skip-done | --resume RUN_DIR] [--jobs N] [--pdf] [MIN_ROWS] [LOG_DIR]
#     --only S     run one script's jobs only (sp_qc or audit), e.g. to redo every audit after a change to
#                  audit.py without the (much longer) sp_qc jobs; without --skip-done they all run again
#     --input FILE engine output (or release) parquet; default: the latest run in $KANTA_DATA_ROOT/engine, resolved
#                  once here. This one file is passed to prepare and to every job (--input), with prepare's run folder
#                  (--run-dir, $KANTA_DATA_ROOT/qc/<input name>/): every output of the run goes there. Don't put
#                  --input in SP_QC_ARGS / AUDIT_ARGS (the run stops)
#     MIN_ROWS     default 12000000
#     LOG_DIR      default $KANTA_DATA_ROOT/tmp; this run's logs in LOG_DIR/qc_all_<date>_<time>/
#     --skip-done  skip the OMOPs whose reports are already there (newer than their cached rows), as the scripts'
#                  own --skip-done: e.g. lower MIN_ROWS and only the new OMOPs run (after code or parameter changes,
#                  run without it)
#     --resume D   after a stopped run: skip the jobs that run finished (ok, or skipped on purpose), from its logs in
#                  D (LOG_DIR/qc_all_<date>_<time>), with that run's input (unless --input); unlike --skip-done right after a code change, it doesn't skip the
#                  OMOPs whose reports are from before it. Their logs are copied into the new run's folder
#     --pdf        also write the PDF / PNG reports. By default the jobs write the TSVs only (both scripts' --no-pdf):
#                  enough for the portal, which draws its own. For one OMOP's PDF, run sp_qc.py / audit.py
#                  --omop ID (they write it by default)
#     --jobs N     at most N jobs at once (default: the number of CPUs); the jobs that fail (an error, or out of
#                  memory) are re-run in a second pass with half as many at once and 1.5x the memory estimates, then
#                  a third (16: 16, 8, 4), with --skip-done
#   MEM_POINTS=... measured peak memory per script and rows (measure_qc_mem.sh's measurements.tsv; default the newest
#                  LOG_DIR/qc_mem_*/measurements.tsv, else built-in measurements of 2026-11-25 on the 16 GB VM): a job's
#                  estimate is the peak interpolated at its rows (log scale, never below a smaller concept's), x
#                  MEM_SAFETY (default 1.3)
#   MEM_RESERVE_MB=... a job whose estimate is above the RAM less this (default 3000) runs alone. Each start is logged
#                  in RUN_DIR/schedule.log, with the memory available and the running jobs' possible growth
#   MIN_FREE_MB=... the memory watchdog (default 1500): when the VM's available memory drops below this, the largest
#                  running job is stopped (and re-run in the next pass with fewer at once), so the VM doesn't freeze
#   GROUP_ROWS=... OMOPs with fewer rows than this go in groups in the first pass (default 20000); a group closes at
#                  GROUP_SIZE OMOPs (default 20; 1: one job per OMOP, as before) or at GROUP_ROWS rows in all
#   Extra arguments per script (not --input: see --input above), e.g. another run folder for that input:
#     SP_QC_ARGS="--run-dir $KANTA_DATA_ROOT/qc/my_test" python -m kanta.qc_portal run --input X.parquet
#   PYTHON=... picks the interpreter (default python3).
# Long runs: start it inside tmux / screen, so closing the terminal does not stop it.
set -uo pipefail

JOBS=${JOBS:-$(nproc)}
SKIP_DONE=""
RESUME=""
INPUT=""
ONLY=""
NO_PDF=1
POS=()
while (($#)); do
  case "$1" in
    --skip-done) SKIP_DONE=1 ;;
    --pdf) NO_PDF="" ;;
    --jobs) JOBS=${2:?--jobs needs a number}; shift ;;
    --resume) RESUME=${2:?--resume needs the folder of the stopped run}; shift ;;
    --resume=*) RESUME=${1#*=} ;;
    --jobs=*) JOBS=${1#*=} ;;
    --input) INPUT=${2:?--input needs a parquet file}; shift ;;
    --only) ONLY=${2:?--only needs sp_qc or audit}; shift ;;
    --only=*) ONLY=${1#*=} ;;
    --input=*) INPUT=${1#*=} ;;
    -h | --help) sed -n '2,/^set -uo/p' "$0" | sed '$d; s/^# \{0,1\}//'; exit 0 ;;
    -*) echo "unknown option $1 (see --help)" >&2; exit 2 ;;
    *) POS+=("$1") ;;
  esac
  shift
done
[[ $JOBS =~ ^[1-9][0-9]*$ ]] || { echo "--jobs: not a number: $JOBS" >&2; exit 2; }
[[ -z $ONLY || $ONLY == sp_qc || $ONLY == audit ]] || { echo "--only: sp_qc or audit, not $ONLY" >&2; exit 2; }
[[ -z $RESUME || -d $RESUME ]] || { echo "--resume: no such folder: $RESUME" >&2; exit 2; }
[[ -n $RESUME && -n $SKIP_DONE ]] && { echo "--resume and --skip-done: pick one" >&2; exit 2; }
N_ROWS=${POS[0]:-12000000}
PY=${PYTHON:-python3}
# the steps it runs: python -m kanta.qc_portal.sp_qc / .audit, from the kanta package PY sees
"$PY" -B -c "import kanta.qc_portal.sp_qc, kanta.qc_portal.audit" 2>/dev/null ||
  { echo "$PY can't import kanta.qc_portal (set PYTHON to the kanta environment's python)" >&2; exit 2; }
# the data folders come from kanta.config (KANTA_DATA_ROOT), as in the Python steps
LOG_DIR=${POS[1]:-$("$PY" -B -c "from kanta import config; print(config.TMP_ROOT)")}
# the input: one file for prepare and every job (a script left to pick its own default could pick a newer run)
for a in ${SP_QC_ARGS:-} ${AUDIT_ARGS:-}; do
  [[ $a == --input || $a == --input=* ]] && { echo "--input in SP_QC_ARGS / AUDIT_ARGS: give it to run_qc_all.sh (--input FILE)" >&2; exit 2; }
done
if [[ -z $INPUT && -n $RESUME && -s $RESUME/input.txt ]]; then
  INPUT=$(<"$RESUME/input.txt")  # --resume: the stopped run's input, not whatever is the latest run now
fi
if [[ -z $INPUT ]]; then
  INPUT=$("$PY" -B -c "from kanta.runs import latest_engine_output; print(latest_engine_output() or '')" 2>/dev/null)
  [[ -n $INPUT ]] || { echo "no engine output found in $("$PY" -B -c "from kanta import config; print(config.ENGINE_RUNS_DIR)"): pass --input FILE" >&2; exit 2; }
fi
[[ -f $INPUT ]] || { echo "--input: no such file: $INPUT" >&2; exit 2; }
INPUT=$(realpath "$INPUT")
# the shell's own directory may be gone (deleted or replaced while the shell sat in it): python would fail on it
pwd -P >/dev/null 2>&1 || cd "$HOME" || exit 1

RUN_DIR="$LOG_DIR/qc_all_$(date +%Y%m%d_%H%M%S)"
mkdir -p "$RUN_DIR" || exit 1
echo "$INPUT" >"$RUN_DIR/input.txt"  # for --resume
RAM_MB=$(awk '/MemTotal/ {printf "%d", $2 / 1024}' /proc/meminfo)

hms() { printf '%02d:%02d:%02d' $(($1 / 3600)) $(($1 % 3600 / 60)) $(($1 % 60)); }
start=$SECONDS

# --- 1. prepare: rows into the cache, the OMOP list -----------------------------------------------------------------
echo "== $(date '+%F %T'): input $INPUT"
echo "== $(date '+%F %T'): OMOPs with >= $N_ROWS rows${ONLY:+, $ONLY jobs only}; at most $JOBS jobs at first${SKIP_DONE:+; skipping the OMOPs done already}; logs in $RUN_DIR"
cols=$(tput cols 2>/dev/null || echo 120)
# shellcheck disable=SC2086  # the extra arguments are meant to split
"$PY" -u -m kanta.qc_portal.sp_qc --all --min-rows "$N_ROWS" --prepare --input "$INPUT" ${SP_QC_ARGS:-} 2>&1 | tee "$RUN_DIR/prepare.log" |
  while IFS= read -r line; do
    [[ $line == "["*"s] "* ]] || continue
    text="prepare $(hms $((SECONDS - start)))  ${line#*] }"
    printf '\r\033[K%s' "${text:0:cols-1}"
  done
echo
read -r -a OMOPS <<<"$(sed -n 's/^OMOPS //p' "$RUN_DIR/prepare.log" | tail -1)"
if ((${#OMOPS[@]} == 0)); then
  echo "== prepare found no OMOP (or failed): see $RUN_DIR/prepare.log"
  tail -5 "$RUN_DIR/prepare.log"
  exit 1
fi
declare -A OROWS=()  # rows per OMOP (every row), for the ETA
for kv in $(sed -n 's/^OMOP_ROWS //p' "$RUN_DIR/prepare.log" | tail -1); do OROWS[${kv%%:*}]=${kv#*:}; done
all_rows=0
for o in "${OMOPS[@]}"; do all_rows=$((all_rows + ${OROWS[$o]:-0})); done
# the run folder prepare used (sp_qc.resolve_run_dir): every job gets it, so all of them read the rows prepare cached
# and write next to each other (a job given another input stops: the folder belongs to one input file)
QC_RUN=$(sed -n 's/^QC_RUN //p' "$RUN_DIR/prepare.log" | tail -1)
echo "== ${#OMOPS[@]} OMOP(s) ($all_rows rows), rows cached in $(hms $((SECONDS - start)))${QC_RUN:+; outputs in $QC_RUN}"

# --- 2. the jobs, in passes: JOBS at a time, then the failed ones again with half as many at a time, and again ------
job() {  # job <sp_qc|audit> <omop[,omop ...]> <duckdb MB> <threads>: one OMOP (or a group), per OMOP its log, its exit
  # code and its wall time (s)
  local kind=$1 omop=$2 MEM_MB=$3 THREADS=$4 script extra t0=$SECONDS
  if [[ $kind == sp_qc ]]; then script=kanta.qc_portal.sp_qc; extra=${SP_QC_ARGS:-}; else script=kanta.qc_portal.audit; extra=${AUDIT_ARGS:-}; fi
  if [[ $omop == *,* ]]; then
    group_job "$kind" "$omop" "$MEM_MB" "$THREADS" "$script" "$extra"
    return
  fi
  echo "$EPOCHSECONDS" >"$RUN_DIR/${kind}_$omop.start"  # for the progress bar: how long it has run
  # shellcheck disable=SC2086
  "$PY" -u -m "$script" --omop "$omop" --memory-limit "${MEM_MB}MB" --threads "$THREADS" ${JOB_SKIP:+--skip-done} ${NO_PDF:+--no-pdf} --input "$INPUT" \
    $extra ${QC_RUN:+--run-dir "$QC_RUN"} >"$RUN_DIR/${kind}_$omop.log" 2>&1
  local rc=$?
  echo $((SECONDS - t0)) >"$RUN_DIR/${kind}_$omop.time"
  echo $rc >"$RUN_DIR/${kind}_$omop.rc"
}

# group_job <kind> <omop,omop,...> <MB> <threads> <script> <extra args>: one process for the group; its output split as
# it comes, by the script's "PROGRESS i/n OMOP x" and "RESULT OMOP x ok|skipped|failed" lines, into each OMOP's own
# .start / .log / .rc / .time, as a single job's (rc: ok 0, skipped 2, failed 1). Its lines outside the OMOPs (start-up,
# the stage times) go to <kind>_group_<first>.log. When the process dies inside an OMOP (killed: out of memory, the
# watchdog), that OMOP gets the process's exit code; the ones it never reached get nothing and run in the next pass;
# when it dies before the first one, every OMOP gets its exit code and the group's log
group_job() {
  local kind=$1 omops=$2 MEM_MB=$3 THREADS=$4 script=$5 extra=$6
  local -a list
  IFS=, read -r -a list <<<"$omops"
  local glog="$RUN_DIR/${kind}_group_${list[0]}.log" rcf="$RUN_DIR/${kind}_group_${list[0]}.exit"
  : >"$glog"
  # shellcheck disable=SC2086
  { "$PY" -u -m "$script" --omop "$omops" --memory-limit "${MEM_MB}MB" --threads "$THREADS" ${JOB_SKIP:+--skip-done} ${NO_PDF:+--no-pdf} \
      --input "$INPUT" $extra ${QC_RUN:+--run-dir "$QC_RUN"} 2>&1; echo $? >"$rcf"; } |
    {
      local line cur="" t_prev=$EPOCHSECONDS started=0 o rc
      while IFS= read -r line; do
        if [[ $line =~ \]\ PROGRESS\ [0-9]+/[0-9]+\ OMOP\ ([0-9]+)$ ]]; then
          cur=${BASH_REMATCH[1]}; started=1
          echo "$EPOCHSECONDS" >"$RUN_DIR/${kind}_$cur.start"
          : >"$RUN_DIR/${kind}_$cur.log"
        fi
        if [[ -n $cur ]]; then printf '%s\n' "$line" >>"$RUN_DIR/${kind}_$cur.log"; else printf '%s\n' "$line" >>"$glog"; fi
        if [[ -n $cur && $line =~ \]\ RESULT\ OMOP\ $cur\ (ok|skipped|failed)$ ]]; then
          # its time: since the previous OMOP ended (the first one carries the start-up)
          echo $((EPOCHSECONDS - t_prev)) >"$RUN_DIR/${kind}_$cur.time"; t_prev=$EPOCHSECONDS
          case ${BASH_REMATCH[1]} in ok) rc=0 ;; skipped) rc=2 ;; *) rc=1 ;; esac
          echo $rc >"$RUN_DIR/${kind}_$cur.rc"
          cur=""
        fi
      done
      rc=$(<"$rcf"); ((rc == 0)) && rc=1  # an OMOP without a RESULT line did not finish, whatever the exit code
      if [[ -n $cur ]]; then  # died inside an OMOP
        echo "!! the group's process ended inside OMOP $cur (exit code $(<"$rcf"))" >>"$RUN_DIR/${kind}_$cur.log"
        echo $((EPOCHSECONDS - t_prev)) >"$RUN_DIR/${kind}_$cur.time"
        echo "$rc" >"$RUN_DIR/${kind}_$cur.rc"
      elif ((!started)); then  # died before the first OMOP (e.g. the row cache locked): each OMOP ends as the job did
        for o in "${list[@]}"; do
          cp "$glog" "$RUN_DIR/${kind}_$o.log"
          echo 0 >"$RUN_DIR/${kind}_$o.time"
          echo "$rc" >"$RUN_DIR/${kind}_$o.rc"
        done
        echo $((EPOCHSECONDS - t_prev)) >"$RUN_DIR/${kind}_${list[0]}.time"
      fi
      rm -f "$rcf"
    }
}

NPROC=$(nproc)
MEM_RESERVE_MB=${MEM_RESERVE_MB:-3000}
MEM_BUDGET=$((RAM_MB - MEM_RESERVE_MB))  # a job estimated above this runs alone; threads: a job's share of it
MEM_SAFETY=${MEM_SAFETY:-1.3}
avail_mb() { awk '/MemAvailable/ {printf "%d", $2 / 1024}' /proc/meminfo; }
# grow_mb <pid:est_MB> ...: what the running jobs may still grow by: per job (its shell's pid) its estimate less the
# current memory (RSS) of its processes (the python under the job's shell), when positive; one ps for all of them
grow_mb() {
  ps -eo ppid=,rss= | awk -v list="$*" '
    BEGIN { n = split(list, a, " "); for (i = 1; i <= n; i++) { split(a[i], b, ":"); est[b[1]] = b[2] } }
    ($1 in est) { rss[$1] += $2 }
    END { for (p in est) { g = est[p] - rss[p] / 1024; if (g > 0) t += g }; printf "%d", t }'
}

# the measured peaks and times (script rows peak_MB seconds): MEM_POINTS, else the newest measure_qc_mem.sh run, else
# these (the 16 GB VM, 2026-11-25: 11 concepts from ~1k to ~12M rows, each job alone with 45% of the RAM as duckdb
# memory; sp_qc with --scale all; 3021601, the nitrite strip test, mostly pos / neg)
MEM_POINTS=${MEM_POINTS:-$(ls -t "$LOG_DIR"/qc_mem_*/measurements.tsv 2>/dev/null | head -1)}
DEFAULT_POINTS="sp_qc 977 312 20.9
sp_qc 3008 376 26.2
sp_qc 9881 397 25.8
sp_qc 29722 313 17.8
sp_qc 100316 463 31.4
sp_qc 296598 457 29.6
sp_qc 1023038 403 37.1
sp_qc 1088047 1153 73.6
sp_qc 2159165 2118 194.7
sp_qc 5872602 2471 339.1
sp_qc 12123729 3558 598.0
audit 977 265 3.0
audit 3008 330 7.1
audit 9881 342 7.7
audit 29722 273 2.8
audit 100316 367 7.9
audit 296598 367 7.4
audit 1023038 296 3.3
audit 1088047 498 10.0
audit 2159165 731 18.2
audit 5872602 1065 27.7
audit 12123729 882 19.9"

# estimates <pass>: "<script> <omop> <MB> <seconds>" for every OMOP and script: the measured peaks and times of that
# script, each made rising (the largest so far, by rows), interpolated on log10(rows), flat beyond the ends; the
# memory x MEM_SAFETY x 1.5^pass, the time as it is (the weight of the job in the progress bar and the ETA); a script
# with fewer than 2 points in MEM_POINTS takes the built-in ones
estimates() {
  { if [[ -n $MEM_POINTS && -f $MEM_POINTS ]]; then
      awk -F'\t' 'NR > 1 && $6 == 0 && $3 > 0 {print "P", $1, $3, $4, $5}' "$MEM_POINTS"
    fi
    while read -r k r m t; do echo "D $k $r $m $t"; done <<<"$DEFAULT_POINTS"
    for o in "${OMOPS[@]}"; do echo "Q sp_qc $o ${OROWS[$o]:-0}"; echo "Q audit $o ${OROWS[$o]:-0}"; done
  } | awk -v safety="$MEM_SAFETY" -v pass="$1" '
    $1 == "P" { n[$2]++; px[$2, n[$2]] = $3; py[$2, n[$2]] = $4; pz[$2, n[$2]] = $5; next }
    $1 == "D" { d[$2]++; dx[$2, d[$2]] = $3; dy[$2, d[$2]] = $4; dz[$2, d[$2]] = $5; next }
    $1 == "Q" { q++; qk[q] = $2; qo[q] = $3; qr[q] = $4 }
    END {
      for (k in d) {  # the points of each script: measured when there are >= 2, else the built-in ones
        m = (n[k] >= 2) ? n[k] : d[k]
        for (i = 1; i <= m; i++) {
          x[k, i] = (n[k] >= 2) ? px[k, i] : dx[k, i]; y[k, i] = (n[k] >= 2) ? py[k, i] : dy[k, i]
          z[k, i] = (n[k] >= 2) ? pz[k, i] : dz[k, i] }
        cnt[k] = m
        for (i = 2; i <= m; i++) for (j = i; j > 1 && x[k, j] < x[k, j - 1]; j--) {  # sort by rows
          t = x[k, j]; x[k, j] = x[k, j - 1]; x[k, j - 1] = t; t = y[k, j]; y[k, j] = y[k, j - 1]; y[k, j - 1] = t
          t = z[k, j]; z[k, j] = z[k, j - 1]; z[k, j - 1] = t }
        for (i = 2; i <= m; i++) {  # rising: never below a smaller one
          if (y[k, i] < y[k, i - 1]) y[k, i] = y[k, i - 1]
          if (z[k, i] < z[k, i - 1]) z[k, i] = z[k, i - 1] }
      }
      f = safety * 1.5 ^ pass
      for (i = 1; i <= q; i++) {
        k = qk[i]; r = (qr[i] > 1) ? qr[i] : 1; m = cnt[k]
        if (r <= x[k, 1]) { e = y[k, 1]; s = z[k, 1] }
        else if (r >= x[k, m]) { e = y[k, m]; s = z[k, m] }
        else for (j = 2; j <= m; j++) if (r <= x[k, j]) {
          a = log(x[k, j - 1]); b = log(x[k, j]); w = (log(r) - a) / (b - a)
          e = y[k, j - 1] + (y[k, j] - y[k, j - 1]) * w; s = z[k, j - 1] + (z[k, j] - z[k, j - 1]) * w; break }
        printf "%s %s %d %d\n", k, qo[i], e * f + 0.5, (s > 1 ? s : 1) + 0.5
      }
    }'
}

# schedule <jobs file> <max jobs> <pass>: the jobs in the file's order (largest first); each second, the first queued
# jobs whose estimate fits start: the memory available, less what the running jobs may still grow by (grow_mb: a
# just-started job counts with nearly all of its estimate, one at its peak with nothing), at least its estimate plus
# START_FREE_MB (the watchdog's MIN_FREE_MB + 1000); a job estimated above MEM_BUDGET starts only when nothing else runs. Its duckdb memory limit: its
# estimate; its threads: its share of MEM_BUDGET (1..8). Every start goes to RUN_DIR/schedule.log.
schedule() {
  local file=$1 maxj=$2 pass=$3 i j e p thr started avail grow big
  local -a queue=()
  local -A run_mem=() EST=()
  local -A ROWS=()
  while read -r k o e _; do EST["$k $o"]=$e; done < <(estimates "$pass")
  mapfile -t queue <"$file"
  for j in "${queue[@]}"; do  # a group (sp_qc a,b,c): its largest member's estimate, its members' rows
    [[ $j == *,* ]] || continue
    e=0 r=0
    IFS=, read -r -a members <<<"${j#* }"
    for o in "${members[@]}"; do
      ((${EST["${j% *} $o"]:-1000} > e)) && e=${EST["${j% *} $o"]:-1000}
      r=$((r + ${OROWS[$o]:-0}))
    done
    EST[$j]=$e; ROWS[$j]=$r
  done
  while ((${#queue[@]} || ${#run_mem[@]})); do
    for p in "${!run_mem[@]}"; do
      if ! kill -0 "$p" 2>/dev/null; then
        wait "$p" 2>/dev/null
        unset "run_mem[$p]"
      fi
    done
    started=1
    while ((started && ${#queue[@]} && ${#run_mem[@]} < maxj)); do
      started=0
      avail=$(avail_mb)
      grow=0
      if ((${#run_mem[@]})); then
        local -a pairs=()
        for p in "${!run_mem[@]}"; do pairs+=("$p:${run_mem[$p]}"); done
        grow=$(grow_mb "${pairs[@]}")
      fi
      big=0  # a job estimated above the budget runs alone: nothing starts next to it
      for p in "${!run_mem[@]}"; do ((run_mem[$p] > MEM_BUDGET)) && big=1; done
      ((big)) && break
      for i in "${!queue[@]}"; do
        j=${queue[$i]}; e=${EST[$j]:-1000}
        if ((${#run_mem[@]} == 0 || (e <= MEM_BUDGET && avail - grow >= e + START_FREE_MB))); then
          thr=$((NPROC * e / MEM_BUDGET)); ((thr < 1)) && thr=1; ((thr > 8)) && thr=8; ((thr > NPROC)) && thr=$NPROC
          job "${j% *}" "${j#* }" "$e" "$thr" &
          run_mem[$!]=$e; unset "queue[$i]"; started=1
          printf '%s start %-5s %-10s %12s rows, est %5s MB, %s threads; running %d job(s); %s MB available, the running ones may grow by %s MB\n' \
            "$(date +%T)" "${j% *}" "${j#* }" "${ROWS[$j]:-${OROWS[${j#* }]:-0}}" "$e" "$thr" "${#run_mem[@]}" "$avail" "$grow" \
            >>"$RUN_DIR/schedule.log"
          break
        fi
      done
    done
    sleep 0.25  # a freed slot is filled within a quarter second (each second: ~0.5 s idle per job on average)
  done
}

# kill_tree <pid>: a process and everything under it (the scheduler, its job shells and their python processes)
kill_tree() {
  local c
  for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done
  kill "$1" 2>/dev/null
}

# how a finished job ended: ok, skipped (the script stopped that OMOP on purpose, e.g. no canonical range), failed (a
# traceback, or the row cache locked by another run's extraction), killed (out of memory, by the kernel or by the
# watchdog below): failed and killed are re-run
outcome() {
  local name=$1 rc
  rc=$(<"$RUN_DIR/$name.rc")
  if [[ $rc == 0 ]]; then echo ok
  elif ((rc >= 128)) || grep -qE 'MemoryError|Out of Memory|OutOfMemoryException' "$RUN_DIR/$name.log"; then echo killed
  elif grep -qE '^Traceback|is extracting into this cache|Could not set lock on file' "$RUN_DIR/$name.log"; then echo failed
  else echo skipped; fi
}

# job counts per pass: JOBS, then halves (8: 8, 4, 2; 2: 2, 1)
PASSES=("$JOBS")
for r in 2 4; do x=$((JOBS / r)); ((x >= 1 && x < PASSES[${#PASSES[@]} - 1])) && PASSES+=("$x"); done
MIN_FREE_MB=${MIN_FREE_MB:-1500}  # the watchdog: below this much available memory, stop the largest running job
START_FREE_MB=$((MIN_FREE_MB + 1000))  # a job starts only if this much stays free at its (and the others') peak
GROUP_ROWS=${GROUP_ROWS:-20000}  # first pass: OMOPs under this many rows go in groups (GROUP_SIZE OMOPs or GROUP_ROWS rows)
GROUP_SIZE=${GROUP_SIZE:-20}
[[ $GROUP_ROWS =~ ^[0-9]+$ && $GROUP_SIZE =~ ^[1-9][0-9]*$ ]] || { echo "GROUP_ROWS / GROUP_SIZE: not a number" >&2; exit 2; }

JOBLIST=()  # both scripts of every OMOP, largest OMOP first (sp_qc before the audit of the same OMOP)
while read -r _ o k; do JOBLIST+=("$k $o"); done < <(
  for o in "${OMOPS[@]}"; do printf '%s %s sp_qc\n%s %s audit\n' "${OROWS[$o]:-0}" "$o" "${OROWS[$o]:-0}" "$o"; done |
    awk -v only="$ONLY" 'only == "" || $3 == only' | sort -k1,1nr -k2,2 -k3,3r -s)
if [[ -n $RESUME ]]; then  # the jobs the stopped run finished: kept (their logs copied over), not run again
  KEEP=()
  n_res=0
  for j in "${JOBLIST[@]}"; do
    name="${j% *}_${j#* }"
    if [[ -e $RESUME/$name.rc ]] && RUN_DIR=$RESUME outcome "$name" | grep -qE '^(ok|skipped)$'; then
      cp "$RESUME/$name".{log,rc,time,start} "$RUN_DIR/" 2>/dev/null
      n_res=$((n_res + 1))
    else
      KEEP+=("$j")
    fi
  done
  JOBLIST=("${KEEP[@]}")
  echo "== resuming $RESUME: $n_res job(s) done there, ${#JOBLIST[@]} to run"
fi
declare -A EST_S=()  # expected seconds per job: its weight in the progress bar and the ETA
while read -r k o _ t; do EST_S["$k $o"]=$t; done < <(estimates 0)
t_all=$SECONDS
declare -A watched=()
n_pass=0
for pi in "${!PASSES[@]}"; do
  NJ=${PASSES[$pi]}
  ((${#JOBLIST[@]} == 0)) && break
  n_pass=$((pi + 1))
  JOB_SKIP=$SKIP_DONE
  ((pi > 0)) && JOB_SKIP=1  # a re-run: whatever finished meanwhile (or before) is not done again
  # the jobs file: one line per job; in the first pass the small OMOPs in groups (per script, in the list's order)
  {
    declare -A gbuf=() gcnt=() grows=()
    for j in "${JOBLIST[@]}"; do
      k=${j% *} o=${j#* }
      if ((pi == 0 && GROUP_SIZE > 1 && ${OROWS[$o]:-0} < GROUP_ROWS)); then
        # a group closes at GROUP_SIZE OMOPs or GROUP_ROWS rows in all, so none takes much longer than one large OMOP
        gbuf[$k]+=",$o"; gcnt[$k]=$((${gcnt[$k]:-0} + 1)); grows[$k]=$((${grows[$k]:-0} + ${OROWS[$o]:-0}))
        if ((gcnt[$k] >= GROUP_SIZE || grows[$k] >= GROUP_ROWS)); then
          echo "$k ${gbuf[$k]#,}"; gbuf[$k]=""; gcnt[$k]=0; grows[$k]=0
        fi
      else
        echo "$j"
      fi
    done
    for k in "${!gbuf[@]}"; do [[ -n ${gbuf[$k]} ]] && echo "$k ${gbuf[$k]#,}"; done
    unset gbuf gcnt grows
  } >"$RUN_DIR/jobs_pass$((pi + 1)).txt"
  total=${#JOBLIST[@]}
  pass_w=0  # the pass's expected seconds (summed over its jobs, not wall time: they run in parallel)
  for j in "${JOBLIST[@]}"; do pass_w=$((pass_w + ${EST_S[$j]:-30})); done
  echo "== pass $((pi + 1)) of ${#PASSES[@]}: $total job(s), at most $NJ at a time, by memory available (estimates x$MEM_SAFETY$( ((pi)) && echo " x1.5^$pi"); ${MEM_POINTS:-built-in measurements})${JOB_SKIP:+, skipping the OMOPs done already}"
  echo "== pass $((pi + 1)): at most $NJ jobs, $MIN_FREE_MB MB kept free; points ${MEM_POINTS:-built-in}" >>"$RUN_DIR/schedule.log"
  schedule "$RUN_DIR/jobs_pass$((pi + 1)).txt" "$NJ" "$pi" &
  pid=$!
  trap 'kill_tree "$pid"; echo; echo "== stopped: logs in $RUN_DIR"; exit 130' INT TERM
  t1=$SECONDS w=30 calm=0
  declare -A shown=()
  while :; do
    alive=0; kill -0 "$pid" 2>/dev/null && alive=1
    done_n=0 failed=0 skipped=0 killed=0 running="" n_run=0 done_w=0 now=$EPOCHSECONDS
    for j in "${JOBLIST[@]}"; do
      name="${j% *}_${j#* }"
      if [[ -e $RUN_DIR/$name.rc ]]; then
        done_n=$((done_n + 1)); done_w=$((done_w + ${EST_S[$j]:-30}))
        kind=$(outcome "$name")
        case $kind in failed) failed=$((failed + 1)) ;; skipped) skipped=$((skipped + 1)) ;; killed) killed=$((killed + 1)) ;; esac
        if [[ $kind != ok && -z ${shown[$name]:-} ]]; then
          shown[$name]=1
          printf '\r\033[K%s %s OMOP %s %s: %s\n' "$([[ $kind == skipped ]] && echo '--' || echo '!!')" "${j% *}" "${j#* }" \
            "$kind$([[ $kind != skipped && $pi -lt $((${#PASSES[@]} - 1)) ]] && echo ' (re-run in the next pass)')" \
            "$(grep -v '^\s*$' "$RUN_DIR/$name.log" | tail -1 | cut -c1-140)"
        fi
      elif [[ -e $RUN_DIR/$name.log ]]; then
        running+=" ${j% *} ${j#* }"; n_run=$((n_run + 1))
        if [[ -s $RUN_DIR/$name.start ]]; then  # a running job: the time it has run, up to its expected time
          el=$((now - $(<"$RUN_DIR/$name.start"))); ((el > ${EST_S[$j]:-30})) && el=${EST_S[$j]:-30}
          ((el > 0)) && done_w=$((done_w + el))
        fi
      fi
    done
    # the watchdog: on a 16 GB VM a few large concepts at once can freeze the machine rather than fail a process; below
    # MIN_FREE_MB available, stop the largest running job (it counts as killed and is re-run with fewer at once)
    avail=$(avail_mb)
    if ((avail < MIN_FREE_MB && n_run > 1 && SECONDS >= calm)); then
      read -r kpid _ kcmd < <(ps -eo pid=,rss=,args= | grep -E "kanta\.qc_portal\.(sp_qc|audit) --omop" | grep -v grep |
        sort -k2 -nr | head -1)
      if [[ -n ${kpid:-} ]]; then
        kill -9 "$kpid" 2>/dev/null
        ko=$(sed -E 's/.*--omop ([0-9]+).*/\1/' <<<"$kcmd"); kk=$([[ $kcmd == *qc_portal.sp_qc* ]] && echo sp_qc || echo audit)
        watched["${kk}_$ko"]=1
        printf '\r\033[K!! memory low (%s MB available): stopped %s OMOP %s, the largest running job\n' "$avail" "$kk" "$ko"
        calm=$((SECONDS + 15))  # let the memory come back before judging again
      fi
    fi
    # progress and ETA in expected seconds (EST_S): elapsed x (expected seconds left) / (expected seconds done); the
    # parallelism and any common error of the expected times cancel out in the ratio
    ((done_w > pass_w)) && done_w=$pass_w
    fill=$((pass_w > 0 ? done_w * w / pass_w : 0)); frac="$((pass_w > 0 ? 100 * done_w / pass_w : 0))%, "
    printf -v hashes '%*s' "$fill" ''; printf -v dashes '%*s' $((w - fill)) ''
    eta=""
    if ((done_w > 0 && done_n < total)); then
      eta=" ETA ~$(hms $(((SECONDS - t1) * (pass_w - done_w) / done_w)))"
    fi
    text="pass $((pi + 1)) [${hashes// /#}${dashes// /-}] ${frac}$done_n/$total jobs, $failed failed, $killed killed, $skipped skipped  $(hms $((SECONDS - start)))$eta  running:${running:- -}"
    printf '\r\033[K%s' "${text:0:cols-1}"
    ((alive)) || break
    sleep 2
  done
  echo
  wait "$pid" 2>/dev/null
  unset shown
  # the next pass: the failed and killed jobs (their logs kept as .pass<k>.log)
  NEXT=()
  for j in "${JOBLIST[@]}"; do
    name="${j% *}_${j#* }"
    [[ -e $RUN_DIR/$name.rc ]] || { NEXT+=("$j"); continue; }
    case $(outcome "$name") in
      failed | killed)
        NEXT+=("$j")
        if ((pi < ${#PASSES[@]} - 1)); then
          mv "$RUN_DIR/$name.log" "$RUN_DIR/$name.pass$((pi + 1)).log"; rm -f "$RUN_DIR/$name.rc"
        fi ;;
    esac
  done
  JOBLIST=("${NEXT[@]}")
  ((${#JOBLIST[@]})) && ((pi < ${#PASSES[@]} - 1)) && echo "== ${#JOBLIST[@]} job(s) to re-run with fewer at once"
done

# where the time went: per script, and the slowest jobs (with their rows); each job's log ends with its time per stage
{
  echo "== time per script (sum of job wall times, last run of each job):"
  for k in sp_qc audit; do
    tot=0 n=0
    for f in "$RUN_DIR"/${k}_*.time; do [[ -e $f ]] && { tot=$((tot + $(<"$f"))); n=$((n + 1)); }; done
    printf '  %-6s %5d jobs  %s\n' "$k" "$n" "$(hms "$tot")"
  done
  echo "== the 15 slowest jobs (seconds, rows of the concept; the stage times are at the end of each job's log):"
  for f in "$RUN_DIR"/*_[0-9]*.time; do
    [[ -e $f ]] || continue
    b=$(basename "$f" .time); o=${b##*_}
    printf '%s %s %s\n' "$(<"$f")" "${b%_*}" "$o"
  done | sort -rn | head -15 | while read -r sec k o; do printf '  %6ss  %-6s OMOP %-10s %12s rows\n' "$sec" "$k" "$o" "${OROWS[$o]:-?}"; done
} | tee "$RUN_DIR/timing_summary.txt"
cat "$RUN_DIR"/sp_qc_[0-9]*[0-9].log >"$RUN_DIR/sp_qc_all.log" 2>/dev/null
cat "$RUN_DIR"/audit_[0-9]*[0-9].log >"$RUN_DIR/audit_all.log" 2>/dev/null
n_ok=0 n_skip=0 n_fail=0
for o in "${OMOPS[@]}"; do
  for k in sp_qc audit; do
    [[ -e $RUN_DIR/${k}_$o.rc ]] || { n_fail=$((n_fail + 1)); continue; }
    case $(outcome "${k}_$o") in ok) n_ok=$((n_ok + 1)) ;; skipped) n_skip=$((n_skip + 1)) ;; *) n_fail=$((n_fail + 1)) ;; esac
  done
done
echo "== finished in $(hms $((SECONDS - start))): $n_ok ok, $n_skip skipped on purpose, $n_fail failed after $n_pass pass(es)$( ((${#watched[@]})) && echo ", ${#watched[@]} stopped by the memory watchdog")$( ((n_fail)) && echo ": see the logs of the failed ones")"
echo "   logs in $RUN_DIR (all of sp_qc in sp_qc_all.log, of the audit in audit_all.log; earlier passes' logs as *.pass<k>.log)"
((n_fail == 0))
