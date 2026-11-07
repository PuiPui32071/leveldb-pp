#!/usr/bin/env bash
# Flush decoupling measurement driver (proposal §6.2).
#
# Runs db_bench for every combination of
#   workload        x  memtable/SSTable size  x  repetition  x
#   flush mode {shared background thread, dedicated flush thread}  x
#   compaction mode {single-thread, key-range}   (2x2 experiment)
# and keeps the LevelDB LOG of every run, then summarizes all runs with
# analyze_log.py into summary.csv.
#
# Key-range compaction (§3.1) is not part of this branch.  Pass the db_bench
# argument(s) that turn it on with KEYRANGE_ARGS, e.g.
#   KEYRANGE_ARGS="--keyrange_workers=4" scripts/flush_decoupling/run_2x2.sh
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
#   MONITOR       1 = record iostat/pidstat if installed  [1]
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

COMPACTION_MODES=("single")
[ -n "$KEYRANGE_ARGS" ] && COMPACTION_MODES+=("keyrange")
FLUSH_MODES=(0 1)

mkdir -p "$OUT_DIR"
SUMMARY="$OUT_DIR/summary.csv"
{
  echo "# db_bench=$DB_BENCH num=$NUM value_size=$VALUE_SIZE"
  echo "# keyrange_args=$KEYRANGE_ARGS extra_args=$EXTRA_ARGS"
  echo "# git=$(git -C "$REPO_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
} > "$OUT_DIR/config.txt"

header_written=0

# run_one <run_dir> <label> <db_bench args...>
run_one() {
  local run_dir="$1" label="$2"; shift 2
  mkdir -p "$run_dir"
  local mon_pids=()
  "$DB_BENCH" "$@" > "$run_dir/db_bench.out" 2>&1 &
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
  python3 "$ANALYZE" "$run_dir/LOG" > "$run_dir/analysis.txt"
  if [ "$header_written" = 0 ]; then
    python3 "$ANALYZE" --csv --label "$label" "$run_dir/LOG" >> "$SUMMARY"
    header_written=1
  else
    python3 "$ANALYZE" --csv --no-header --label "$label" "$run_dir/LOG" >> "$SUMMARY"
  fi
  echo "done: $label  $(grep -E 'fillrandom|overwrite' "$run_dir/db_bench.out" | tail -1)"
}

for rep in $(seq 1 "$REPS"); do
  for size in $SIZES; do
    mt="${size%%:*}"; sst="${size##*:}"
    for cmode in "${COMPACTION_MODES[@]}"; do
      cargs=""
      [ "$cmode" = keyrange ] && cargs="$KEYRANGE_ARGS"
      for fmode in "${FLUSH_MODES[@]}"; do
        fname=$([ "$fmode" = 1 ] && echo decoupled || echo shared)
        common=(--db="$DB_DIR" --num="$NUM" --value_size="$VALUE_SIZE"
                --write_buffer_size=$((mt << 20)) --max_file_size=$((sst << 20))
                --decouple_flush="$fmode")
        # shellcheck disable=SC2206
        common+=($cargs $EXTRA_ARGS)
        for wl in $WORKLOADS; do
          label="${wl}_mt${mt}_sst${sst}_${cmode}_${fname}_r${rep}"
          case "$wl" in
            overwrite)
              run_one "$OUT_DIR/$label" "$label" "${common[@]}" \
                --benchmarks=overwrite --use_existing_db=1 ;;
            *)
              rm -rf "$DB_DIR"
              run_one "$OUT_DIR/$label" "$label" "${common[@]}" \
                --benchmarks="$wl" ;;
          esac
        done
      done
    done
  done
done

echo "summary: $SUMMARY"
