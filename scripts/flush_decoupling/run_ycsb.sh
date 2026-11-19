#!/usr/bin/env bash
# Flush decoupling measurement with YCSB-cpp (complements run_2x2.sh, which
# uses db_bench).
#
# For every memtable/SSTable size, repetition, flush mode
#   {upstream, shared, decoupled}
# and compaction mode {single-thread, key-range} (2x2, as run_2x2.sh)
# a fresh database is loaded and the YCSB core workloads are run on it in
# the standard order (load, a, b, c, f, d, e).  Each phase is a separate
# ycsb invocation, so the LevelDB LOG of every phase is kept on its own and
# analyze_log.py / compare.py work exactly as for run_2x2.sh.  Within a
# repetition the modes run back to back (interleaved).
#
#   upstream   out/ycsb/ycsb-upstream (original LevelDB bb74ef7)       "A0"
#   shared     out/ycsb/ycsb, leveldb.decouple_flush=false             "A1"
#   decoupled  out/ycsb/ycsb, leveldb.decouple_flush=true              "B"
#
# Build both binaries first with build_ycsb.sh.
#
# Workload mix (YCSB defaults: 1 KB records = 10 fields x 100 bytes, zipfian):
#   load  100% insert          a  50% read / 50% update
#   b     95% read / 5% update c  100% read  (no writes: control)
#   f     50% read / 50% read-modify-write
#   d     95% read / 5% insert (latest)    e  95% scan / 5% insert
#
# Environment variables (defaults in brackets):
#   YCSB_BIN       ycsb linked with this tree        [out/ycsb/ycsb]
#   YCSB_UPSTREAM  ycsb linked with bb74ef7          [out/ycsb/ycsb-upstream]
#   YCSB_WORKLOADS directory of workload files       [out/ycsb/workloads]
#   YCSB_PROPS     LevelDB binding properties        [out/ycsb/leveldb.properties]
#                  (64 MiB memtable/SSTable, snappy, 128 MiB block cache,
#                  10-bit Bloom filter; sizes are overridden by SIZES)
#   DB_DIR         database directory (SSD under test) [/tmp/leveldb-flush-ycsb]
#   OUT_DIR        results directory                 [results/flush-ycsb-<timestamp>]
#   PHASES         phases, in order; must start with load  ["load a b c f d e"]
#   SIZES          "memtableMiB:sstMiB" pairs         ["4:2 64:64"]
#   REPS           repetitions                       [3]
#   RECORDS        recordcount                       [2000000]
#   OPS            operationcount per run phase      [2000000]
#   SCAN_OPS       operationcount for workload e     [OPS / 10]
#   THREADS        YCSB client threads               [4]
#   EXTRA_PROPS    extra "-p k=v" arguments for every phase [""]
#   KEYRANGE_PROPS "k=v" properties enabling key-range compaction, e.g.
#                  "leveldb.range_workers=8".  If empty, only the
#                  single-thread compaction column runs.  The upstream mode
#                  is skipped for key-range.  [""]
#   FLUSH_MODES    subset/order of flush modes       ["upstream shared decoupled"]
#   DROP_CACHES    1 = sync + drop page cache before every phase [1]
#   CPU_LIST       run ycsb under "taskset -c CPU_LIST"  [""]
#   MONITOR        1 = record iostat/pidstat if installed  [1]
#
# Labels are "ycsb-<phase>_mt<M>_sst<S>_<single|keyrange>_<mode>_r<N>", so
# compare.py groups them per phase, size and compaction mode.

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
YCSB_BIN="${YCSB_BIN:-$REPO_DIR/out/ycsb/ycsb}"
YCSB_UPSTREAM="${YCSB_UPSTREAM:-$REPO_DIR/out/ycsb/ycsb-upstream}"
YCSB_WORKLOADS="${YCSB_WORKLOADS:-$REPO_DIR/out/ycsb/workloads}"
YCSB_PROPS="${YCSB_PROPS:-$REPO_DIR/out/ycsb/leveldb.properties}"
DB_DIR="${DB_DIR:-/tmp/leveldb-flush-ycsb}"
OUT_DIR="${OUT_DIR:-$REPO_DIR/results/flush-ycsb-$(date +%Y%m%d-%H%M%S)}"
PHASES="${PHASES:-load a b c f d e}"
SIZES="${SIZES:-4:2 64:64}"
REPS="${REPS:-3}"
RECORDS="${RECORDS:-2000000}"
OPS="${OPS:-2000000}"
SCAN_OPS="${SCAN_OPS:-$((OPS / 10))}"
THREADS="${THREADS:-4}"
EXTRA_PROPS="${EXTRA_PROPS:-}"
KEYRANGE_PROPS="${KEYRANGE_PROPS:-}"
FLUSH_MODES_IN="${FLUSH_MODES:-upstream shared decoupled}"
DROP_CACHES="${DROP_CACHES:-1}"
CPU_LIST="${CPU_LIST:-}"
MONITOR="${MONITOR:-1}"
PIN=()
[ -n "$CPU_LIST" ] && PIN=(taskset -c "$CPU_LIST")
ANALYZE="$SCRIPT_DIR/analyze_log.py"

case " $PHASES " in
  " load "*) ;;
  *) echo "PHASES must start with load" >&2; exit 1 ;;
esac
[ -f "$YCSB_WORKLOADS/workloada" ] && [ -f "$YCSB_PROPS" ] || {
  echo "workload files not found in $YCSB_WORKLOADS (run build_ycsb.sh)" >&2; exit 1; }

have() { command -v "$1" >/dev/null 2>&1; }

FLUSH_MODES=()
for m in $FLUSH_MODES_IN; do
  case "$m" in
    upstream)
      [ -x "$YCSB_UPSTREAM" ] || { echo "not found: $YCSB_UPSTREAM" >&2; exit 1; } ;;
    shared|decoupled)
      [ -x "$YCSB_BIN" ] || { echo "not found: $YCSB_BIN" >&2; exit 1; } ;;
    *) echo "unknown flush mode: $m" >&2; exit 1 ;;
  esac
  FLUSH_MODES+=("$m")
done
[ "${#FLUSH_MODES[@]}" -gt 0 ] || { echo "no flush modes to run" >&2; exit 1; }

COMPACTION_MODES=("single")
[ -n "$KEYRANGE_PROPS" ] && COMPACTION_MODES+=("keyrange")

drop_caches() {
  [ "$DROP_CACHES" = 1 ] || return 0
  sync
  if ! { echo 3 > /proc/sys/vm/drop_caches; } 2>/dev/null &&
     ! sudo -n sh -c 'echo 3 > /proc/sys/vm/drop_caches' 2>/dev/null; then
    echo "warning: cannot drop the page cache; set DROP_CACHES=0 to silence" >&2
    DROP_CACHES=0
  fi
}

mkdir -p "$OUT_DIR" "$DB_DIR"
drop_caches
SUMMARY="$OUT_DIR/summary.csv"
{
  echo "# ycsb=$YCSB_BIN ycsb_upstream=$YCSB_UPSTREAM flush_modes=${FLUSH_MODES[*]}"
  echo "# phases=$PHASES sizes=$SIZES reps=$REPS records=$RECORDS ops=$OPS scan_ops=$SCAN_OPS threads=$THREADS"
  echo "# props=$YCSB_PROPS extra_props=$EXTRA_PROPS drop_caches=$DROP_CACHES"
  echo "# keyrange_props=$KEYRANGE_PROPS"
  echo "# git=$(git -C "$REPO_DIR" rev-parse --short HEAD 2>/dev/null || echo unknown)"
  echo "# kernel=$(uname -r) cpus=$(nproc)"
  echo "# cpu=$(grep -m1 'model name' /proc/cpuinfo 2>/dev/null | cut -d: -f2- | sed 's/^ //')"
  echo "# mem=$(grep -m1 MemTotal /proc/meminfo 2>/dev/null | awk '{print $2 " kB"}')"
  echo "# db_dir_fs=$(df -PT "$DB_DIR" 2>/dev/null | awk 'NR==2 {print $1, $2}')"
  echo "# cpu_list=${CPU_LIST:-all}"
  echo "# cpufreq_governor=$(cat /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor 2>/dev/null || echo n/a)"
} > "$OUT_DIR/config.txt"

header_written=0

# run_phase <run_dir> <label> <ycsb binary> <ycsb args...>
run_phase() {
  local run_dir="$1" label="$2" bin="$3"; shift 3
  mkdir -p "$run_dir"
  local mon_pids=()
  drop_caches
  "${PIN[@]}" "$bin" "$@" > "$run_dir/ycsb.out" 2>&1 &
  local pid=$!
  if [ "$MONITOR" = 1 ]; then
    if have iostat; then
      iostat -x -t 1 > "$run_dir/iostat.log" 2>&1 & mon_pids+=($!)
    fi
    if have pidstat; then
      pidstat -t -u -d -p "$pid" 1 > "$run_dir/pidstat.log" 2>&1 & mon_pids+=($!)
    fi
  fi
  local rc=0
  wait "$pid" || rc=$?
  for p in "${mon_pids[@]}"; do kill "$p" 2>/dev/null || true; done
  # The next phase reopens the DB, which rotates LOG to LOG.old: keep it now.
  cp "$DB_DIR/LOG" "$run_dir/LOG" 2>/dev/null || true
  if [ "$rc" -ne 0 ]; then
    echo "ycsb failed ($rc) for $label, see $run_dir/ycsb.out" >&2
    return "$rc"
  fi
  local an=(--ycsb-out "$run_dir/ycsb.out")
  python3 "$ANALYZE" "${an[@]}" --l0-series "$run_dir/l0_series.csv" \
    "$run_dir/LOG" > "$run_dir/analysis.txt"
  local hdr=()
  [ "$header_written" = 1 ] && hdr=(--no-header)
  python3 "$ANALYZE" --csv "${hdr[@]}" "${an[@]}" --label "$label" \
    "$run_dir/LOG" >> "$SUMMARY"
  header_written=1
  echo "done: $label  $(grep -E 'throughput' "$run_dir/ycsb.out" | tail -1)"
}

for rep in $(seq 1 "$REPS"); do
  for size in $SIZES; do
    mt="${size%%:*}"; sst="${size##*:}"
    for cmode in "${COMPACTION_MODES[@]}"; do
    for fname in "${FLUSH_MODES[@]}"; do
      [ "$cmode" = keyrange ] && [ "$fname" = upstream ] && continue
      common=(-db leveldb -P "$YCSB_PROPS"
              -threads "$THREADS" -s
              -p status.interval=5
              -p "leveldb.dbname=$DB_DIR"
              -p "leveldb.write_buffer_size=$((mt << 20))"
              -p "leveldb.max_file_size=$((sst << 20))"
              -p "recordcount=$RECORDS")
      case "$fname" in
        upstream)  bin="$YCSB_UPSTREAM" ;;
        shared)    bin="$YCSB_BIN"; common+=(-p leveldb.decouple_flush=false) ;;
        decoupled) bin="$YCSB_BIN"; common+=(-p leveldb.decouple_flush=true) ;;
      esac
      if [ "$cmode" = keyrange ]; then
        for kv in $KEYRANGE_PROPS; do common+=(-p "$kv"); done
      fi
      for kv in $EXTRA_PROPS; do common+=(-p "$kv"); done
      rm -rf "$DB_DIR"
      for phase in $PHASES; do
        label="ycsb-${phase}_mt${mt}_sst${sst}_${cmode}_${fname}_r${rep}"
        if [ "$phase" = load ]; then
          run_phase "$OUT_DIR/$label" "$label" "$bin" -load \
            -P "$YCSB_WORKLOADS/workloada" "${common[@]}"
        else
          ops="$OPS"
          [ "$phase" = e ] && ops="$SCAN_OPS"
          run_phase "$OUT_DIR/$label" "$label" "$bin" -run \
            -P "$YCSB_WORKLOADS/workload$phase" "${common[@]}" \
            -p "operationcount=$ops"
        fi
      done
    done
    done
  done
done
rm -rf "$DB_DIR"

echo "summary: $SUMMARY"
python3 "$SCRIPT_DIR/compare.py" "$SUMMARY" > "$OUT_DIR/compare.md" &&
  echo "comparison: $OUT_DIR/compare.md"
