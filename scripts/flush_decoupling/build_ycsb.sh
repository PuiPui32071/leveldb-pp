#!/usr/bin/env bash
# Build YCSB-cpp twice: against this tree's LevelDB (build/) and against the
# upstream baseline (out/baseline/, see build_baseline.sh).
#
#   out/ycsb/ycsb           this tree; supports -p leveldb.decouple_flush=true
#                           and the key-range / SSTable pipeline properties
#                           (leveldb.range_workers=N, ...; see
#                           scripts/pthread_compaction/README.md)
#   out/ycsb/ycsb-upstream  original LevelDB (bb74ef7)
#
# YCSB-cpp is cloned to $YCSB_SRC (default: ../YCSB-cpp next to this repo) at
# the pinned commit and ycsb_leveldb_binding.patch is applied, which adds the
# leveldb.decouple_flush property and the pthread-compaction properties to
# the LevelDB binding.
#
# Prerequisites: build/libleveldb.a and out/baseline/libleveldb.a exist
# (cmake --build build; scripts/flush_decoupling/build_baseline.sh).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
YCSB_SRC="${YCSB_SRC:-$(dirname "$REPO")/YCSB-cpp}"
YCSB_URL="${YCSB_URL:-https://github.com/ls4154/YCSB-cpp}"
YCSB_COMMIT="${YCSB_COMMIT:-6c94fdb52350de66321ef5a8b529cf1b685e2338}"
OUT="${OUT:-$REPO/out/ycsb}"
PATCH="$HERE/ycsb_leveldb_binding.patch"

for lib in "$REPO/build/libleveldb.a" "$REPO/out/baseline/libleveldb.a"; do
  [ -f "$lib" ] || { echo "missing $lib" >&2; exit 1; }
done

if [ ! -d "$YCSB_SRC/.git" ]; then
  git -c core.autocrlf=false clone "$YCSB_URL" "$YCSB_SRC"
fi
cd "$YCSB_SRC"
git config core.autocrlf false
if ! git cat-file -e "$YCSB_COMMIT" 2>/dev/null; then git fetch origin; fi
if git apply --reverse --check "$PATCH" 2>/dev/null; then
  echo "binding patch already applied"
else
  git checkout -q "$YCSB_COMMIT"
  git apply "$PATCH"
fi
git submodule update --init

mkdir -p "$OUT"
JOBS="$(nproc)"

build() {  # <leveldb source dir> <leveldb build dir> <output name> [extra cppflags]
  make clean >/dev/null
  make -j"$JOBS" BIND_LEVELDB=1 \
    EXTRA_CXXFLAGS="-I$1/include $4" \
    EXTRA_LDFLAGS="-L$2 -lsnappy"
  cp ycsb "$OUT/$3"
  echo "built $OUT/$3 (leveldb: $2)"
}

build "$REPO" "$REPO/build" ycsb \
  "-DYCSB_LEVELDB_DECOUPLE_FLUSH -DYCSB_LEVELDB_PTHREAD_COMPACTION"
build "$REPO/out/baseline-src" "$REPO/out/baseline" ycsb-upstream ""
cp -r workloads "$OUT/"
cp leveldb/leveldb.properties "$OUT/"
make clean >/dev/null
