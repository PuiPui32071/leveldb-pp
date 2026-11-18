#!/usr/bin/env bash
# Build YCSB-cpp against this tree's LevelDB (build/libleveldb.a).
#
#   out/ycsb/ycsb   supports -p leveldb.range_workers=N, leveldb.block_workers=N,
#                   leveldb.range_pause_on_flush, ... (see README.md)
#
# YCSB-cpp is cloned to $YCSB_SRC (default: ../YCSB-cpp next to this repo) at
# the pinned commit and ycsb_leveldb_binding.patch is applied.
#
# Prerequisite: build/libleveldb.a exists (cmake --build build).
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
YCSB_SRC="${YCSB_SRC:-$(dirname "$REPO")/YCSB-cpp}"
YCSB_URL="${YCSB_URL:-https://github.com/ls4154/YCSB-cpp}"
YCSB_COMMIT="${YCSB_COMMIT:-6c94fdb52350de66321ef5a8b529cf1b685e2338}"
LEVELDB_BUILD="${LEVELDB_BUILD:-$REPO/build}"
OUT="${OUT:-$REPO/out/ycsb}"
PATCH="$HERE/ycsb_leveldb_binding.patch"

[ -f "$LEVELDB_BUILD/libleveldb.a" ] || { echo "missing $LEVELDB_BUILD/libleveldb.a" >&2; exit 1; }

if [ ! -d "$YCSB_SRC/.git" ]; then
  git -c core.autocrlf=false clone "$YCSB_URL" "$YCSB_SRC"
fi
cd "$YCSB_SRC"
git config core.autocrlf false
if ! git cat-file -e "$YCSB_COMMIT" 2>/dev/null; then git fetch origin; fi
if git apply --reverse --check "$PATCH" 2>/dev/null; then
  echo "binding patch already applied"
else
  git checkout -q "$YCSB_COMMIT" -- leveldb/leveldb_db.cc
  git checkout -q "$YCSB_COMMIT"
  git apply "$PATCH"
fi
git submodule update --init

mkdir -p "$OUT"
make clean >/dev/null
make -j"$(nproc)" BIND_LEVELDB=1 \
  EXTRA_CXXFLAGS="-I$REPO/include -DYCSB_LEVELDB_PTHREAD_COMPACTION" \
  EXTRA_LDFLAGS="-L$LEVELDB_BUILD -lsnappy"
cp ycsb "$OUT/ycsb"
cp -r workloads "$OUT/"
cp leveldb/leveldb.properties "$OUT/"
make clean >/dev/null
echo "built $OUT/ycsb (leveldb: $LEVELDB_BUILD)"
