<!-- PP_final: reproducible build notes for the tested OpenMP backend snapshot. -->
# OpenMP compaction backends

This branch preserves the Pthreads reference algorithm and adds independently
selectable OpenMP execution backends for key-range compaction and the SSTable
block pipeline. It does not include flush decoupling or the earlier exact serial
output planner / prepared-output experiments.

Reference commit: `8697ca1612ad9101b55a254f1ca1090d16c6bab9`.
Stock comparison commit: `bb74ef739973a70ca9f0d90788a1da89b788c0ad`.

The implementation matches the Step14 source snapshot packaged for the Step15A
experiments. Step15B reused the same LevelDB static libraries. The adjacent
`openmp-source-manifest.json` records the experiment snapshot's source hashes;
Git text normalization can change CRLF to LF without changing source semantics.
Benchmark frontend instrumentation and experiment runners are not part of this
core implementation commit. No new performance result is claimed here.

## Build

Use Linux/POSIX, CMake 3.22 or newer, a C++17 compiler, and an OpenMP runtime
when selecting OPENMP. Install Snappy development headers/libraries to reproduce
the compression-enabled configuration. Initialize the pinned dependencies:

```bash
git submodule update --init --recursive

cmake -S . -B build-openmp -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  '-DCMAKE_C_FLAGS_RELWITHDEBINFO=-O3 -g -DNDEBUG' \
  '-DCMAKE_CXX_FLAGS_RELWITHDEBINFO=-O3 -g -DNDEBUG' \
  -DCMAKE_EXPORT_COMPILE_COMMANDS=ON \
  -DLEVELDB_BUILD_TESTS=ON -DLEVELDB_BUILD_BENCHMARKS=ON \
  -DLEVELDB_RANGE_BACKEND=OPENMP -DLEVELDB_BLOCK_BACKEND=OPENMP
cmake --build build-openmp -j4
```

Both switches accept `PTHREAD` (the default) or `OPENMP`. To build the direct
Pthreads comparison, use another build directory and select PTHREAD for both.
Mixed combinations remain supported; OPENMP/OPENMP is the final combined
configuration, rather than the earlier OPENMP-range/PTHREAD-block hybrid.

## Runtime options and execution

- `Options::key_range_workers`: 0 keeps stock compaction; 1..8 requests at most R
  user-key ranges. The index-anchor planner retains adaptive actual range count.
- The OpenMP range team is actual ranges + 1. Primary lane 0 is the original
  coordinator; other lanes run worker-local Compaction clones. A startup barrier
  checks the complete team before any range work. A nested range invocation or
  insufficient team returns an error rather than silently dropping ranges.
- `key_range_pause_on_flush` preserves the reference gate. The coordinator remains
  the unique immutable-memtable flush owner. This gate does not drain already
  submitted block-pipeline work.
- `sstable_pipeline_workers`: 0 disables the block pipeline. B is the number of
  codec consumers per private TableBuilder pool; batch size defaults to 32 blocks.
- OpenMP block consumers use a persistent parallel region hosted by one pthread.
  The host is one of the B lanes. The bounded queue, Snappy/raw fallback, CRC and
  ordered output algorithm are shared with the Pthreads backend.
- The optional ordered writer remains a pthread. The optional DB-shared pool
  preserves reference ownership and worker-count semantics.
- Private combined mode can create a B-lane pool for every active range builder,
  plus a pool for an immutable flush builder. Budget these threads explicitly;
  OMP_THREAD_LIMIT is not a process-wide cap over independent root teams.
- The library does not globally override OpenMP runtime settings. Runtime fatal
  thread-creation failures are not guaranteed to become recoverable Status errors.

The db_bench options inherited from the reference include
`--key_range_workers`, `--key_range_pause_on_flush`,
`--sstable_pipeline_workers`, and `--sstable_pipeline_batch_blocks`.
Enabling a build backend alone does not enable runtime parallel work: R/B still
default to zero. Preserve the same options and CPU affinity for comparisons.

## Correctness checks

```bash
OMP_DYNAMIC=FALSE OMP_MAX_ACTIVE_LEVELS=1 OMP_THREAD_LIMIT=128 \
  ctest --test-dir build-openmp --output-on-failure --timeout 180

build-openmp/leveldb_tests --gtest_filter='*Pthread*'
```

CTest includes the reference DB tests, range backend regressions, and block
backend regressions, including separate team-limit processes. Block tests cover
serial/pipeline SST byte equivalence, writer/shared pool options, failures and
parallel producers. Range tests cover planner equivalence, coordinator progress,
pause gates, cancellation and insufficient teams. An internal stock-reader source
and deterministic fixture header are retained under `debugging/step12/`.

The existing Step14 validation reported all configured CTests passing across four
range/block combinations and reference 61/61 passing. Zstd was unavailable and its
codec-specific case was skipped; this is not evidence for a tested Zstd codec.
These are previously recorded validation results, not newly rerun tests for this
publication. Legal key-range SST layouts need not match stock whole-DB layouts.
