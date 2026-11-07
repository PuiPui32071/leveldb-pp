#!/usr/bin/env bash
# Build db_bench of the original LevelDB (commit bb74ef7) for the "upstream"
# (A0) flush mode of run_2x2.sh.  Uses a detached git worktree, so the
# current checkout is not touched.
#
#   scripts/flush_decoupling/build_baseline.sh            # -> out/baseline/db_bench
#   BASELINE_REV=<rev> OUT=<dir> scripts/flush_decoupling/build_baseline.sh
#
# The build type matches build/ (RelWithDebInfo) unless BUILD_TYPE is set;
# both binaries must use the same one for a fair comparison.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"
BASELINE_REV="${BASELINE_REV:-bb74ef7}"
WORKTREE="${WORKTREE:-$REPO_DIR/out/baseline-src}"
OUT="${OUT:-$REPO_DIR/out/baseline}"
if [ -z "${BUILD_TYPE:-}" ]; then
  BUILD_TYPE="$(sed -n 's/^CMAKE_BUILD_TYPE:STRING=//p' \
    "$REPO_DIR/build/CMakeCache.txt" 2>/dev/null || true)"
  BUILD_TYPE="${BUILD_TYPE:-RelWithDebInfo}"
fi

if [ ! -d "$WORKTREE" ]; then
  git -C "$REPO_DIR" worktree add --detach "$WORKTREE" "$BASELINE_REV"
fi
# third_party/ (googletest, benchmark) are submodules.
git -C "$WORKTREE" submodule update --init --recursive >/dev/null 2>&1 || true

generator=()
command -v ninja >/dev/null 2>&1 && generator=(-G Ninja)
cmake -S "$WORKTREE" -B "$OUT" "${generator[@]}" -DCMAKE_BUILD_TYPE="$BUILD_TYPE" \
  -DLEVELDB_BUILD_BENCHMARKS=ON >/dev/null  # db_bench needs the gtest headers
cmake --build "$OUT" --target db_bench -j "$(nproc)"
echo "baseline db_bench ($BASELINE_REV, $BUILD_TYPE): $OUT/db_bench"
echo "run with: BASELINE_DB_BENCH=$OUT/db_bench scripts/flush_decoupling/run_2x2.sh"
