#!/usr/bin/env bash
# Flush decoupling measurement driver (proposal §6.2).
#
# Runs db_bench for every combination of
#   workload        x  memtable/SSTable size  x  repetition  x
#   flush mode {upstream, shared, decoupled}  x
#   compaction mode {single-thread, key-range}   (2x2 experiment)
# and keeps the LevelDB LOG of every run, then summarizes all runs with
# analyze_log.py into summary.csv.  compare.py turns summary.csv into
# mean / 95% CI / Welch t-test tables.
#
# Flush modes:
#   upstream   original LevelDB (commit bb74ef7) binary, BASELINE_DB_BENCH.
#              "A0": upstream vs shared measures the cost of the new code
#              itself with decoupling off.  Skipped if BASELINE_DB_BENCH is
#              unset; build it with build_baseline.sh.  Its LOG has no
#              FlushDecouplingStats / "Flush #" lines, so the counter columns
#              are empty for it.
#   shared     this branch, --decouple_flush=0 ("A1")
#   decoupled  this branch, --decouple_flush=1 ("B")
# Within a repetition the modes run back to back (interleaved), so slow drift
# of the device affects all modes alike.
#
# Key-range compaction (§3.1) is not part of this branch.  Pass the db_bench
# argument(s) that turn it on with KEYRANGE_ARGS, e.g.
#   KEYRANGE_ARGS="--key_range_workers=4" scripts/flush_decoupling/run_2x2.sh
# If KEYRANGE_ARGS is empty, only the single-thread compaction column runs.
#
# Environment variables (defaults in brackets):
#   DB_BENCH      path to db_bench                   [build/db_bench]
#   DB_DIR        database directory (on the SSD under test) [/tmp/leveldb-flush-2x2]
#   OUT_DIR       results directory                  [results/flush-2x2-<timestamp>]
#   WORKLOADS     db_bench workloads                 ["fillrandom overwrite"]
#   SIZES         "memtableMiB:sstMiB" pairs          ["1:2 4:2 64:64"]
#   REPS          repetitions                        [3]
#   NUM           number of entries                  [10000000]
#   VALUE_SIZE    value size in bytes                [100]
#   KEYRANGE_ARGS db_bench args enabling key-range compaction  [""]
#   EXTRA_ARGS    extra db_bench args for every run  [""]
#   BASELINE_DB_BENCH  db_bench built from bb74ef7     [""]  (enables "upstream")
#   FLUSH_MODES   subset/order of flush modes         ["upstream shared decoupled"]
#   HISTOGRAM     1 = db_bench --histogram=1 (P50/P99/P99.9 latency)  [1]
#   DROP_CACHES   1 = sync + drop the page cache before every run (needs
#                 root and a writable /proc/sys/vm; skipped with a warning
#                 otherwise)  [1]
#   CPU_LIST      run db_bench under "taskset -c CPU_LIST", e.g. the P-cores
#                 of a hybrid CPU, so the writer, flush and compaction threads
#                 do not land on slower cores by chance  [""]
#   MONITOR       1 = record iostat/pidstat if installed  [1]
#   FIO           1 = measure the device's sequential write / random read
#                 bandwidth in DB_DIR with fio once, before the runs  [1]
#
# "overwrite" runs as a separate db_bench invocation on top of the database
# left by "fillrandom" (--use_existing_db=1), so its LOG only covers the
# overwrite phase.  It therefore requires fillrandom to be listed first.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
DB_BENCH="${DB_BENCH:-$REPO_DIR/build/db_bench}"
DB_DIR="${DB_DIR:-/tmp/leveldb-flush-2x2}"
OUT_DIR="${OUT_DIR:-$REPO_DIR/results/flush-2x2-$(date +%Y%m%d-%H%M%S)}"
WORKLOADS="${WORKLOADS:-fillrandom overwrite}"
SIZES="${SIZES:-1:2 4:2 64:64}"
REPS="${REPS:-3}"
NUM="${NUM:-10000000}"
VALUE_SIZE="${VALUE_SIZE:-100}"
KEYRANGE_ARGS="${KEYRANGE_ARGS:-}"
EXTRA_ARGS="${EXTRA_ARGS:-}"
MONITOR="${MONITOR:-1}"
BASELINE_DB_BENCH="${BASELINE_DB_BENCH:-}"
FLUSH_MODES_IN="${FLUSH_MODES:-upstream shared decoupled}"
HISTOGRAM="${HISTOGRAM:-1}"
DROP_CACHES="${DROP_CACHES:-1}"
FIO="${FIO:-1}"
CPU_LIST="${CPU_LIST:-}"
PIN=()
[ -n "$CPU_LIST" ] && PIN=(taskset -c "$CPU_LIST")
ANALYZE="$SCRIPT_DIR/analyze_log.py"

[ -x "$DB_BENCH" ] || { echo "db_bench not found: $DB_BENCH" >&2; exit 1; }
"$DB_BENCH" --decouple_flush=1 --benchmarks= --num=1 --db="$DB_DIR.check" \
  >/dev/null 2>&1 || { echo "$DB_BENCH does not accept --decouple_flush" >&2; exit 1; }
rm -rf "$DB_DIR.check"

have() { command -v "$1" >/dev/null 2>&1; }
if [ "$MONITOR" = 1 ]; then
  have iostat  || echo "note: iostat not installed (sysstat); skipping device stats" >&2
  have pidstat || echo "note: pidstat not installed (sysstat); skipping thread stats" >&2
fi

FLUSH_MODES=()
for m in $FLUSH_MODES_IN; do
  case "$m" in
    upstream)
      if [ -z "$BASELINE_DB_BENCH" ]; then
        echo "note: BASELINE_DB_BENCH not set; skipping the upstream (A0) mode" >&2
        continue
      fi
      [ -x "$BASELINE_DB_BENCH" ] || {
        echo "baseline db_bench not found: $BASELINE_DB_BENCH" >&2; exit 1; } ;;
    shared|decoupled) ;;
    *) echo "unknown flush mode: $m" >&2; exit 1 ;;
  esac
  FLUSH_MODES+=("$m")
done
[ "${#FLUSH_MODES[@]}" -gt 0 ] || { echo "no flush modes to run" >&2; exit 1; }

COMPACTION_MODES=("single")
[ -n "$KEYRANGE_ARGS" ] && COMPACTION_MODES+=("keyrange")

drop_caches() {
  [ "$DROP_CACHES" = 1 ] || return 0
  sync
  if ! { echo 3 > /proc/sys/vm/drop_caches; } 2>/dev/null &&
     ! sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches' 2>/dev/null; then
    echo "warning: cannot drop the page cache (not root, or /proc/sys is" \
         "read-only in this container); set DROP_CACHES=0 to silence" >&2
    DROP_CACHES=0
  fi
}

mkdir -p "$OUT_DIR" "$DB_DIR"
drop_caches  # Probe once so config.txt records whether it works.
SUMMARY="$OUT_DIR/summary.csv"
{
  echo "# db_bench=$DB_BENCH num=$NUM value_size=$VALUE_SIZE"
  echo "# baseline_db_bench=$BASELINE_DB_BENCH flush_modes=${FLUSH_MODES[*]}"
  echo "# keyrange_args=$KEYRANGE_ARGS extra_args=$EXTRA_ARGS"
  echo "# histogram=$HISTOGRAM drop_caches=$DROP_CACHES reps=$REPS sizes=$SIZES"
  echo "# git=$(git -C "$REPO_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "# kernel=$(uname -r) cpus=$(nproc)"
  echo "# cpu=$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ //')"
  echo "# mem=$(grep -m1 MemTotal /proc/meminfo 2>/dev/null | awk '{print $2 " kB"}')"
  echo "# db_dir_fs=$(df -PT "$DB_DIR" 2>/dev/null | awk 'NR==2 {print $1, $2}')"
  echo "# cpu_list=${CPU_LIST:-all}"
  echo "# cpufreq_governor=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
} > "$OUT_DIR/config.txt"

if [ "$FIO" = 1 ]; then
  if have fio; then
    echo "fio: measuring device bandwidth in $DB_DIR ..."
    fio --name=seqwrite --directory="$DB_DIR" --rw=write --bs=1M --size=2G \
        --ioengine=psync --end_fsync=1 --direct=1 --numjobs=1 \
        --output="$OUT_DIR/fio_seqwrite.txt" >/dev/null 2>&1 ||
      echo "warning: fio seqwrite failed (O_DIRECT unsupported on this fs?)" >&2
    fio --name=randread --directory="$DB_DIR" --rw=randread --bs=4k --size=2G \
        --ioengine=psync --direct=1 --numjobs=1 --runtime=30 --time_based \
        --output="$OUT_DIR/fio_randread.txt" >/dev/null 2>&1 ||
      echo "warning: fio randread failed" >&2
    rm -f "$DB_DIR"/seqwrite.* "$DB_DIR"/randread.*
  else
    echo "note: fio not installed; skipping the device bandwidth baseline" >&2
  fi
fi

header_written=0

# run_one <run_dir> <label> <db_bench args...>
run_one() {
  local run_dir="$1" label="$2" bench="$3"; shift 3
  mkdir -p "$run_dir"
  local mon_pids=()
  drop_caches
  "${PIN[@]}" "$bench" "$@" > "$run_dir/db_bench.out" 2>&1 &
  local bench_pid=$!
  if [ "$MONITOR" = 1 ]; then
    if have iostat; then
      iostat -x -t 1 > "$run_dir/iostat.log" 2>&1 & mon_pids+=($!)
    fi
    if have pidstat; then
      pidstat -t -u -d -p "$bench_pid" 1 > "$run_dir/pidstat.log" 2>&1 & mon_pids+=($!)
    fi
  fi
  local rc=0
  wait "$bench_pid" || rc=$?
  for p in "${mon_pids[@]}"; do kill "$p" 2>/dev/null || true; done
  cp "$DB_DIR/LOG" "$run_dir/LOG"
  if [ "$rc" -ne 0 ]; then
    echo "db_bench failed ($rc) for $label, see $run_dir/db_bench.out" >&2
    return "$rc"
  fi
  local an=(--bench-out "$run_dir/db_bench.out")
  python3 "$ANALYZE" "${an[@]}" --l0-series "$run_dir/l0_series.csv" \
    "$run_dir/LOG" > "$run_dir/analysis.txt"
  if [ "$header_written" = 0 ]; then
    python3 "$ANALYZE" --csv "${an[@]}" --label "$label" "$run_dir/LOG" >> "$SUMMARY"
    header_written=1
  else
    python3 "$ANALYZE" --csv --no-header "${an[@]}" --label "$label" \
      "$run_dir/LOG" >> "$SUMMARY"
  fi
  echo "done: $label  $(grep -E 'fillrandom|overwrite' "$run_dir/db_bench.out" | tail -1)"
}

for rep in $(seq 1 "$REPS"); do
  for size in $SIZES; do
    mt="${size%%:*}"; sst="${size##*:}"
    for cmode in "${COMPACTION_MODES[@]}"; do
      cargs=""
      [ "$cmode" = keyrange ] && cargs="$KEYRANGE_ARGS"
      for fname in "${FLUSH_MODES[@]}"; do
        common=(--db="$DB_DIR" --num="$NUM" --value_size="$VALUE_SIZE"
                --write_buffer_size=$((mt << 20)) --max_file_size=$((sst << 20)))
        [ "$HISTOGRAM" = 1 ] && common+=(--histogram=1)
        case "$fname" in
          upstream)
            # The original db_bench knows neither --decouple_flush nor the
            # key-range options.
            [ "$cmode" = keyrange ] && continue
            bench="$BASELINE_DB_BENCH" ;;
          shared)    bench="$DB_BENCH"; common+=(--decouple_flush=0) ;;
          decoupled) bench="$DB_BENCH"; common+=(--decouple_flush=1) ;;
        esac
        # shellcheck disable=SC2206
        common+=($cargs $EXTRA_ARGS)
        for wl in $WORKLOADS; do
          label="${wl}_mt${mt}_sst${sst}_${cmode}_${fname}_r${rep}"
          case "$wl" in
            overwrite)
              run_one "$OUT_DIR/$label" "$label" "$bench" "${common[@]}" \
                --benchmarks=overwrite --use_existing_db=1 ;;
            *)
              rm -rf "$DB_DIR"
              run_one "$OUT_DIR/$label" "$label" "$bench" "${common[@]}" \
                --benchmarks="$wl" ;;
          esac
        done
      done
    done
  done
done

echo "summary: $SUMMARY"
python3 "$SCRIPT_DIR/compare.py" "$SUMMARY" > "$OUT_DIR/compare.md" &&
  echo "comparison: $OUT_DIR/compare.md"
