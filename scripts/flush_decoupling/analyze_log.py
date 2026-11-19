#!/usr/bin/env python3
"""Analyze a LevelDB info LOG for flush preemption ("插隊") and flush/compaction
overlap.

Only the LOG lines LevelDB already writes are used:

  <date>-<time>.<usec> <thread-id> Level-0 table #N: started        flush start
  <date>-<time>.<usec> <thread-id> Level-0 table #N: B bytes STATUS  flush end
  <date>-<time>.<usec> <thread-id> Compacting a@L + b@L+1 files      major compaction start
  <date>-<time>.<usec> <thread-id> compacted to: ...                 major compaction end
  <date>-<time>.<usec> <thread-id> Moved #N to level-L ...           trivial move
  ... Current memtable full; waiting...                              writer waits for imm flush
  ... Too many L0 files; waiting...                                  writer hits L0 stop trigger

and two lines added by the flush decoupling branch (new lines only; the ones
above are unchanged, so LOGs of the original LevelDB still parse):

  ... Flush #N installed at level-L: files[ a b c ... ]               flush installed
  ... FlushDecouplingStats: key=value ...                             counters at DB close

The "files[ ... ]" summaries of "Flush #", "compacted to:" and "Moved #"
give the number of level-0 files after every version change, from which the
time-weighted L0 metrics are derived.  The FlushDecouplingStats line gives
manifest-writer token waits, flush output levels, writer stall time and
per-level bytes (write amplification).  Without these lines (e.g. a LOG from
the original LevelDB) the corresponding fields are empty.

Every flush is classified by where it starts:

  preempting  a major compaction is open on the SAME thread: the flush
              interrupts the merge loop (DoCompactionWork).  This is the
              "preemption" that flush decoupling removes; expected to be 0
              with --decouple_flush=1.
  concurrent  a major compaction is open only on OTHER threads: the flush runs
              in parallel with it (dedicated flush thread).
  idle        no major compaction is open.

The time-based definition used for Table 3 of the proposal ("a compaction is
still open when the flush starts") equals preempting + concurrent.  With the
original single background thread, concurrent is always 0, so both definitions
agree on the baseline.

Usage:
  analyze_log.py LOG [LOG ...]            human-readable report per file
  analyze_log.py --json LOG               one JSON object per file
  analyze_log.py --csv LOG [LOG ...]      one CSV row per file (for scripts)
  analyze_log.py --csv --label run1 LOG   add a label column
  analyze_log.py --bench-out db_bench.out LOG
                                          add throughput / latency from db_bench
  analyze_log.py --l0-series out.csv LOG  write (seconds, L0 files) samples
"""

import argparse
import csv
import datetime as dt
import json
import re
import sys
from collections import defaultdict

LINE_RE = re.compile(
    r"^(\d{4})/(\d{2})/(\d{2})-(\d{2}):(\d{2}):(\d{2})\.(\d{6}) (\S+) (.*)$")
FLUSH_START_RE = re.compile(r"^Level-0 table #(\d+): started")
FLUSH_END_RE = re.compile(r"^Level-0 table #(\d+): (\d+) bytes (.*)$")
COMPACT_START_RE = re.compile(r"^Compacting (\d+)@(\d+) \+ (\d+)@(\d+) files")
COMPACT_END_RE = re.compile(r"^compacted to: ")
MOVED_RE = re.compile(r"^Moved #\d+ to level-(\d+)")
MEM_FULL_RE = re.compile(r"^Current memtable full; waiting")
L0_STOP_RE = re.compile(r"^Too many L0 files; waiting")
RECOVER_RE = re.compile(r"^Recovering log #")
FLUSH_INSTALLED_RE = re.compile(r"^Flush #(\d+) installed at level-(\d+)")
FILES_RE = re.compile(r"files\[ ((?:\d+ )+)\]")
STATS_RE = re.compile(r"^FlushDecouplingStats: (.*)$")

# db_bench output
BENCH_RE = re.compile(r"^(\w+)\s+:\s+([\d.]+) micros/op;(?:\s+([\d.]+) MB/s)?")
PCT_RE = re.compile(r"^Percentiles: (.*)$")
BUCKET_RE = re.compile(r"^\[\s*([\d.]+),\s*([\d.]+)\s*\)\s+(\d+)\s")
MINMAX_RE = re.compile(r"^Min: ([\d.]+)\s+Median: [\d.]+\s+Max: ([\d.]+)")

SLOWDOWN_TRIGGER = 8   # config::kL0_SlowdownWritesTrigger
STOP_TRIGGER = 12      # config::kL0_StopWritesTrigger


def parse_time(m):
    y, mo, d, h, mi, s, us = (int(x) for x in m.groups()[:7])
    return dt.datetime(y, mo, d, h, mi, s, us).timestamp()


def union_length(intervals):
    total = 0.0
    end = None
    for s, e in sorted(intervals):
        if end is None or s > end:
            total += e - s
            end = e
        elif e > end:
            total += e - end
            end = e
    return total


def analyze(path):
    flushes = []            # dicts: number, thread, start, end, cls, level_from
    compactions = []        # dicts: thread, start, end, level
    open_flush = {}         # number -> flush dict
    open_compaction = {}    # thread -> compaction dict
    recovering = set()      # threads currently replaying a WAL in DB::Open
    moves = 0
    mem_full_waits = 0
    l0_stop_waits = 0
    first_ts = last_ts = None
    unparsed = 0
    l0_samples = []         # (ts, number of level-0 files)
    flush_installs = 0      # "Flush #N installed" lines
    counters = None         # FlushDecouplingStats key -> int (last line wins)

    with open(path, "r", errors="replace") as f:
        for raw in f:
            m = LINE_RE.match(raw.rstrip("\n"))
            if not m:
                unparsed += 1
                continue
            ts = parse_time(m)
            thread = m.group(8)
            msg = m.group(9)
            if first_ts is None:
                first_ts = ts
            last_ts = ts

            if FLUSH_INSTALLED_RE.match(msg):
                flush_installs += 1
            fm = FILES_RE.search(msg)
            if fm and (msg.startswith("compacted to:") or
                       msg.startswith("Moved #") or
                       FLUSH_INSTALLED_RE.match(msg)):
                l0_samples.append((ts, int(fm.group(1).split()[0])))
            sm = STATS_RE.match(msg)
            if sm:
                counters = {}
                for kv in sm.group(1).split():
                    k, _, v = kv.partition("=")
                    if v.isdigit():
                        counters[k] = int(v)
                continue
            if RECOVER_RE.match(msg):
                recovering.add(thread)
                continue
            fm = FLUSH_START_RE.match(msg)
            if fm:
                same = open_compaction.get(thread)
                others = [c for t, c in open_compaction.items() if t != thread]
                if thread in recovering:
                    cls = "recovery"
                elif same is not None:
                    cls = "preempting"
                elif others:
                    cls = "concurrent"
                else:
                    cls = "idle"
                victim = same if same is not None else (others[0] if others else None)
                fl = {"number": int(fm.group(1)), "thread": thread,
                      "start": ts, "end": None, "cls": cls,
                      "compaction": victim}
                open_flush[fl["number"]] = fl
                flushes.append(fl)
                continue
            fm = FLUSH_END_RE.match(msg)
            if fm:
                fl = open_flush.pop(int(fm.group(1)), None)
                if fl is not None:
                    fl["end"] = ts
                continue
            cm = COMPACT_START_RE.match(msg)
            if cm:
                recovering.discard(thread)
                c = {"thread": thread, "start": ts, "end": None,
                     "level": int(cm.group(2))}
                open_compaction[thread] = c
                compactions.append(c)
                continue
            if COMPACT_END_RE.match(msg):
                c = open_compaction.pop(thread, None)
                if c is not None:
                    c["end"] = ts
                continue
            if MOVED_RE.match(msg):
                moves += 1
                continue
            if MEM_FULL_RE.match(msg):
                mem_full_waits += 1
                continue
            if L0_STOP_RE.match(msg):
                l0_stop_waits += 1
                continue
            # Any other line from a recovering thread after the replay (e.g.
            # "Delete type=" from RemoveObsoleteFiles) ends the recovery phase.
            if thread in recovering and msg.startswith("Delete type="):
                recovering.discard(thread)

    done_flushes = [f for f in flushes if f["end"] is not None]
    done_compactions = [c for c in compactions if c["end"] is not None]
    run_flushes = [f for f in done_flushes if f["cls"] != "recovery"]

    def dur(x):
        return x["end"] - x["start"]

    counts = defaultdict(int)
    times = defaultdict(float)
    for f in run_flushes:
        counts[f["cls"]] += 1
        times[f["cls"]] += dur(f)

    compaction_time = sum(dur(c) for c in done_compactions)
    n_flush = len(run_flushes)

    # Per compaction level: L -> L+1.
    per_level = {}
    for c in done_compactions:
        lv = per_level.setdefault(c["level"], {
            "compactions": 0, "compaction_sec": 0.0,
            "preempting_flushes": 0, "preempting_flush_sec": 0.0})
        lv["compactions"] += 1
        lv["compaction_sec"] += dur(c)
    for f in run_flushes:
        if f["cls"] == "preempting" and f["compaction"] is not None:
            lv = per_level.get(f["compaction"]["level"])
            if lv is not None:
                lv["preempting_flushes"] += 1
                lv["preempting_flush_sec"] += dur(f)
    for lv in per_level.values():
        lv["preempting_pct_of_compaction"] = (
            100.0 * lv["preempting_flush_sec"] / lv["compaction_sec"]
            if lv["compaction_sec"] > 0 else 0.0)

    # Threads and busy time.
    compaction_threads = sorted({c["thread"] for c in done_compactions})
    flush_threads = sorted({f["thread"] for f in run_flushes})
    dedicated_flush_threads = [t for t in flush_threads
                               if t not in compaction_threads]
    span = (last_ts - first_ts) if first_ts is not None else 0.0
    busy = {}
    for t in sorted(set(compaction_threads) | set(flush_threads)):
        iv = [(c["start"], c["end"]) for c in done_compactions
              if c["thread"] == t]
        iv += [(f["start"], f["end"]) for f in run_flushes if f["thread"] == t]
        busy[t] = 100.0 * union_length(iv) / span if span > 0 else 0.0

    def pct(a, b):
        return 100.0 * a / b if b > 0 else 0.0

    # Without "Flush #N installed" lines (original LevelDB) the L0 count is
    # only sampled when compactions finish, i.e. right after L0 shrank, which
    # biases it low.  Report nothing rather than a misleading number.
    if flush_installs == 0:
        l0_samples = []
    l0 = l0_metrics(l0_samples, first_ts, last_ts)
    derived = derived_from_counters(counters, span, per_level)

    result = {
        "file": path,
        "span_sec": span,
        "flushes": n_flush,
        "recovery_flushes": len([f for f in done_flushes
                                 if f["cls"] == "recovery"]),
        "flush_sec": sum(dur(f) for f in run_flushes),
        "preempting_flushes": counts["preempting"],
        "concurrent_flushes": counts["concurrent"],
        "idle_flushes": counts["idle"],
        "preempting_flush_pct": pct(counts["preempting"], n_flush),
        # Table 3 (time-based) definition: preempting + concurrent.
        "overlapping_flush_pct_time_based": pct(
            counts["preempting"] + counts["concurrent"], n_flush),
        "preempting_flush_sec": times["preempting"],
        "concurrent_flush_sec": times["concurrent"],
        "major_compactions": len(done_compactions),
        "major_compaction_sec": compaction_time,
        # Table 3 metric: preempting flush time / major compaction time.
        "preempting_pct_of_compaction_time": pct(times["preempting"],
                                                 compaction_time),
        "trivial_moves": moves,
        "writer_waits_memtable_full": mem_full_waits,
        "writer_waits_l0_stop": l0_stop_waits,
        "compaction_threads": compaction_threads,
        "flush_threads": flush_threads,
        "dedicated_flush_threads": dedicated_flush_threads,
        "thread_busy_pct": busy,
        "per_level": {str(k): v for k, v in sorted(per_level.items())},
        "unclosed_flushes": len(flushes) - len(done_flushes),
        "unclosed_compactions": len(compactions) - len(done_compactions),
        "unparsed_lines": unparsed,
        "l0_samples": l0_samples,
        "counters": counters,
    }
    result.update(l0)
    result.update(derived)
    return result


def l0_metrics(samples, first_ts, last_ts):
    """Time-weighted level-0 file count.  The count is a step function that
    changes at every logged version change; before the first sample it is
    unknown, so the metrics cover [first sample, end of LOG]."""
    out = {"l0_avg_files": None, "l0_max_files": None,
           "l0_pct_time_ge_slowdown": None, "l0_pct_time_ge_stop": None}
    if not samples or last_ts is None:
        return out
    total = area = ge_slow = ge_stop = 0.0
    for i, (ts, n) in enumerate(samples):
        end = samples[i + 1][0] if i + 1 < len(samples) else last_ts
        d = max(0.0, end - ts)
        total += d
        area += d * n
        if n >= SLOWDOWN_TRIGGER:
            ge_slow += d
        if n >= STOP_TRIGGER:
            ge_stop += d
    out["l0_max_files"] = max(n for _, n in samples)
    if total > 0:
        out["l0_avg_files"] = area / total
        out["l0_pct_time_ge_slowdown"] = 100.0 * ge_slow / total
        out["l0_pct_time_ge_stop"] = 100.0 * ge_stop / total
    return out


def derived_from_counters(c, span, per_level):
    keys = ["user_mb", "write_amplification", "flush_level0", "flush_level1",
            "flush_level2", "flush_forced_l0", "flush_token_waits",
            "flush_token_wait_sec", "compaction_token_waits",
            "compaction_token_wait_sec", "token_wait_pct_of_span",
            "slowdown_count", "slowdown_sec", "slowdown_pct_of_span",
            "memtable_full_wait_sec", "l0_stop_wait_sec",
            "l1_compaction_mb_per_sec"]
    out = {k: None for k in keys}
    if not c:
        return out

    def g(k):
        return c.get(k, 0)

    user = g("user_bytes")
    written = sum(v for k, v in c.items()
                  if k.startswith("L") and k.endswith("_bytes_written"))
    out["user_mb"] = user / 1048576.0
    out["write_amplification"] = written / user if user else None
    for k in ("flush_level0", "flush_level1", "flush_level2",
              "flush_forced_l0", "flush_token_waits",
              "compaction_token_waits", "slowdown_count"):
        out[k] = g(k)
    out["flush_token_wait_sec"] = g("flush_token_wait_micros") / 1e6
    out["compaction_token_wait_sec"] = g("compaction_token_wait_micros") / 1e6
    tok = out["flush_token_wait_sec"] + out["compaction_token_wait_sec"]
    out["token_wait_pct_of_span"] = 100.0 * tok / span if span > 0 else None
    out["slowdown_sec"] = g("slowdown_micros") / 1e6
    out["slowdown_pct_of_span"] = (100.0 * out["slowdown_sec"] / span
                                   if span > 0 else None)
    out["memtable_full_wait_sec"] = g("memtable_full_wait_micros") / 1e6
    out["l0_stop_wait_sec"] = g("l0_stop_wait_micros") / 1e6
    # Compaction throughput per input level, using wall-clock time from the
    # LOG (not stats_.micros, which excludes preempting flushes in the
    # original code) and bytes read from stats_[level + 1].
    for lv, v in per_level.items():
        read = g(f"L{int(lv) + 1}_bytes_read")
        v["bytes_read"] = read
        v["mb_per_sec"] = (read / 1048576.0 / v["compaction_sec"]
                           if v["compaction_sec"] > 0 else None)
    l1 = per_level.get(1)
    out["l1_compaction_mb_per_sec"] = l1["mb_per_sec"] if l1 else None
    return out


def parse_bench_out(path):
    """Throughput and latency of the last benchmark in a db_bench output."""
    out = {"bench": None, "micros_per_op": None, "ops_per_sec": None,
           "mb_per_sec": None, "p50_us": None, "p99_us": None,
           "p999_us": None, "p9999_us": None, "max_us": None}
    buckets = []            # (left, right, count) of the histogram table
    lo = hi = None
    with open(path, "r", errors="replace") as f:
        for line in f:
            m = BUCKET_RE.match(line)
            if m:
                buckets.append((float(m.group(1)), float(m.group(2)),
                                float(m.group(3))))
                continue
            m = MINMAX_RE.match(line)
            if m:
                lo, hi = float(m.group(1)), float(m.group(2))
                continue
            m = BENCH_RE.match(line)
            if m:
                out["bench"] = m.group(1)
                out["micros_per_op"] = float(m.group(2))
                out["ops_per_sec"] = 1e6 / float(m.group(2))
                out["mb_per_sec"] = float(m.group(3)) if m.group(3) else None
                continue
            m = PCT_RE.match(line)
            if m:
                vals = dict(re.findall(r"(P[\d.]+|Max): ([\d.]+)", m.group(1)))
                for k, name in (("P50", "p50_us"), ("P99", "p99_us"),
                                ("P99.9", "p999_us"), ("P99.99", "p9999_us"),
                                ("Max", "max_us")):
                    if k in vals:
                        out[name] = float(vals[k])
    # The original db_bench has no "Percentiles:" line; interpolate from its
    # bucket table the same way Histogram::Percentile() does.
    if out["p99_us"] is None and buckets:
        total = sum(c for _, _, c in buckets)
        for p, name in ((50, "p50_us"), (99, "p99_us"), (99.9, "p999_us"),
                        (99.99, "p9999_us")):
            out[name] = histogram_percentile(buckets, total, p, lo, hi)
        out["max_us"] = hi
    return out


YCSB_OPS = {"INSERT": "insert", "READ": "read", "UPDATE": "update",
            "SCAN": "scan", "READMODIFYWRITE": "rmw"}
YCSB_THROUGHPUT_RE = re.compile(r"^(?:Load|Run) throughput\(ops/sec\): ([\d.eE+]+)")
YCSB_STATUS_RE = re.compile(r"\d+ sec: \d+ operations;(.*)$")
YCSB_OP_RE = re.compile(r"\[([A-Z-]+): ([^\]]*)\]")


def parse_ycsb_out(path):
    """Throughput and per-operation latency of a YCSB-cpp run (-s output).

    The last status line holds the HdrHistogram of the whole phase; its
    latencies are in microseconds.  "<op>-FAILED" counts are summed into
    failed_ops (expected to be 0).
    """
    out = {"ops_per_sec": None, "micros_per_op": None, "failed_ops": None}
    for op in YCSB_OPS.values():
        for k in ("count", "avg_us", "p99_us", "p999_us", "max_us"):
            out[f"{op}_{k}"] = None
    last_status = None
    with open(path, "r", errors="replace") as f:
        for line in f:
            m = YCSB_THROUGHPUT_RE.search(line)
            if m:
                out["ops_per_sec"] = float(m.group(1))
                if out["ops_per_sec"] > 0:
                    out["micros_per_op"] = 1e6 / out["ops_per_sec"]
                continue
            m = YCSB_STATUS_RE.search(line)
            if m:
                last_status = m.group(1)
    if last_status is not None:
        failed = 0
        for name, body in YCSB_OP_RE.findall(last_status):
            vals = dict(kv.split("=", 1) for kv in body.split() if "=" in kv)
            if name.endswith("-FAILED"):
                failed += int(float(vals.get("Count", 0)))
                continue
            op = YCSB_OPS.get(name)
            if op is None:
                continue
            for k, src in (("count", "Count"), ("avg_us", "Avg"),
                           ("p99_us", "99"), ("p999_us", "99.9"),
                           ("max_us", "Max")):
                if src in vals:
                    out[f"{op}_{k}"] = float(vals[src])
        out["failed_ops"] = failed
    return out


def histogram_percentile(buckets, total, p, lo, hi):
    threshold = total * p / 100.0
    acc = 0.0
    for left, right, count in buckets:
        if count <= 0:
            continue
        if acc + count >= threshold:
            r = left + (right - left) * (threshold - acc) / count
            if lo is not None:
                r = max(r, lo)
            if hi is not None:
                r = min(r, hi)
            return r
        acc += count
    return hi


CSV_FIELDS = [
    "span_sec", "flushes", "preempting_flushes", "concurrent_flushes",
    "idle_flushes", "preempting_flush_pct", "overlapping_flush_pct_time_based",
    "flush_sec", "preempting_flush_sec", "major_compactions",
    "major_compaction_sec", "preempting_pct_of_compaction_time",
    "trivial_moves", "writer_waits_memtable_full", "writer_waits_l0_stop",
    "n_dedicated_flush_threads", "l1_preempting_pct_of_compaction",
    # Level-0 backlog (from files[...] summaries).
    "l0_avg_files", "l0_max_files", "l0_pct_time_ge_slowdown",
    "l0_pct_time_ge_stop",
    # FlushDecouplingStats counters.
    "user_mb", "write_amplification", "flush_level0", "flush_level1",
    "flush_level2", "flush_forced_l0", "flush_token_waits",
    "flush_token_wait_sec", "compaction_token_waits",
    "compaction_token_wait_sec", "token_wait_pct_of_span", "slowdown_count",
    "slowdown_sec", "slowdown_pct_of_span", "memtable_full_wait_sec",
    "l0_stop_wait_sec", "l1_compaction_mb_per_sec",
    # db_bench output (--bench-out).
    "micros_per_op", "ops_per_sec", "mb_per_sec", "p50_us", "p99_us",
    "p999_us", "p9999_us", "max_us",
    # YCSB-cpp output (--ycsb-out); ops_per_sec/micros_per_op are shared.
    "failed_ops",
] + [f"{op}_{k}" for op in YCSB_OPS.values()
     for k in ("count", "avg_us", "p99_us", "p999_us", "max_us")]


def csv_row(r):
    row = {k: r.get(k) for k in CSV_FIELDS}
    row["n_dedicated_flush_threads"] = len(r["dedicated_flush_threads"])
    l1 = r["per_level"].get("1")
    row["l1_preempting_pct_of_compaction"] = (
        l1["preempting_pct_of_compaction"] if l1 else 0.0)
    for k, v in row.items():
        if isinstance(v, float):
            row[k] = f"{v:.4f}"
    return row


def print_report(r, out):
    w = out.write
    w(f"== {r['file']}\n")
    w(f"run span                      : {r['span_sec']:.1f} s\n")
    w(f"flushes                       : {r['flushes']}"
      f"  (recovery: {r['recovery_flushes']})\n")
    w(f"  preempting (same thread)    : {r['preempting_flushes']}"
      f"  ({r['preempting_flush_pct']:.1f}%)  {r['preempting_flush_sec']:.2f} s\n")
    w(f"  concurrent (other thread)   : {r['concurrent_flushes']}"
      f"  {r['concurrent_flush_sec']:.2f} s\n")
    w(f"  idle                        : {r['idle_flushes']}\n")
    w(f"  overlap, time-based (Tab.3) : "
      f"{r['overlapping_flush_pct_time_based']:.1f}%\n")
    w(f"major compactions             : {r['major_compactions']}"
      f"  {r['major_compaction_sec']:.2f} s  (+{r['trivial_moves']} trivial moves)\n")
    w(f"preempting flush time / major compaction time : "
      f"{r['preempting_pct_of_compaction_time']:.2f}%\n")
    w("per compaction level (L -> L+1):\n")
    for lv, v in r["per_level"].items():
        w(f"  L{lv}->L{int(lv) + 1}: {v['compactions']:5d} compactions "
          f"{v['compaction_sec']:9.2f} s, preempted by "
          f"{v['preempting_flushes']:4d} flushes {v['preempting_flush_sec']:7.2f} s "
          f"({v['preempting_pct_of_compaction']:.1f}%)\n")
    w(f"writer waits: memtable full {r['writer_waits_memtable_full']}, "
      f"L0 stop {r['writer_waits_l0_stop']}\n")
    if r["l0_avg_files"] is not None:
        w(f"level-0 files                 : avg {r['l0_avg_files']:.2f}, "
          f"max {r['l0_max_files']}, >= {SLOWDOWN_TRIGGER} for "
          f"{r['l0_pct_time_ge_slowdown']:.1f}% of time, >= {STOP_TRIGGER} for "
          f"{r['l0_pct_time_ge_stop']:.1f}%\n")
    if r["counters"]:
        wa = r["write_amplification"]
        w(f"user data / write amp.        : {r['user_mb']:.1f} MiB, "
          f"WA {wa:.2f}\n" if wa is not None else
          f"user data                     : {r['user_mb']:.1f} MiB\n")
        w(f"flush output level            : L0 {r['flush_level0']}, "
          f"L1 {r['flush_level1']}, L2 {r['flush_level2']}; "
          f"kept in L0 by Race 3 rule {r['flush_forced_l0']}\n")
        w(f"manifest-writer token waits   : flush {r['flush_token_waits']} "
          f"({r['flush_token_wait_sec']:.3f} s), compaction "
          f"{r['compaction_token_waits']} ({r['compaction_token_wait_sec']:.3f} s)"
          f" = {r['token_wait_pct_of_span']:.3f}% of span\n")
        w(f"writer stalls                 : slowdown {r['slowdown_count']} x "
          f"= {r['slowdown_sec']:.2f} s ({r['slowdown_pct_of_span']:.1f}% of span),"
          f" memtable full {r['memtable_full_wait_sec']:.2f} s, "
          f"L0 stop {r['l0_stop_wait_sec']:.2f} s\n")
        for lv, v in r["per_level"].items():
            if v.get("mb_per_sec") is not None:
                w(f"  L{lv}->L{int(lv) + 1} compaction throughput: "
                  f"{v['mb_per_sec']:.1f} MB/s (input, wall clock)\n")
    if r.get("micros_per_op") is not None and "bench" in r:
        w(f"db_bench {r['bench']}: {r['micros_per_op']:.3f} micros/op, "
          f"{r['ops_per_sec']:.0f} ops/s")
        if r["p99_us"] is not None:
            w(f", P50 {r['p50_us']:.2f} P99 {r['p99_us']:.2f} "
              f"P99.9 {r['p999_us']:.2f} us")
        w("\n")
    if "failed_ops" in r and r.get("ops_per_sec") is not None:
        w(f"ycsb: {r['ops_per_sec']:.0f} ops/s, failed {r['failed_ops']}")
        for op in YCSB_OPS.values():
            if r.get(f"{op}_count"):
                w(f"; {op} avg {r[f'{op}_avg_us']:.2f} P99 {r[f'{op}_p99_us']:.2f}"
                  f" P99.9 {r[f'{op}_p999_us']:.2f} us")
        w("\n")
    w(f"compaction thread(s)          : {', '.join(r['compaction_threads']) or '-'}\n")
    w(f"dedicated flush thread(s)     : "
      f"{', '.join(r['dedicated_flush_threads']) or '- (flush shares the compaction thread)'}\n")
    for t, b in r["thread_busy_pct"].items():
        w(f"  thread {t} busy {b:.1f}% of span\n")
    if r["unclosed_flushes"] or r["unclosed_compactions"]:
        w(f"warning: {r['unclosed_flushes']} unfinished flushes, "
          f"{r['unclosed_compactions']} unfinished compactions ignored\n")
    w("\n")


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("logs", nargs="+", help="LevelDB info LOG file(s)")
    g = ap.add_mutually_exclusive_group()
    g.add_argument("--json", action="store_true", help="JSON output")
    g.add_argument("--csv", action="store_true", help="CSV output")
    ap.add_argument("--label", action="append", default=[],
                    help="label for the CSV row (repeat once per LOG)")
    ap.add_argument("--no-header", action="store_true",
                    help="omit the CSV header")
    ap.add_argument("--bench-out", action="append", default=[],
                    help="db_bench output of the run (repeat once per LOG)")
    ap.add_argument("--ycsb-out", action="append", default=[],
                    help="YCSB-cpp output of the run (repeat once per LOG)")
    ap.add_argument("--l0-series", metavar="CSV",
                    help="write 'seconds,l0_files' samples of the (single) LOG")
    args = ap.parse_args()

    results = [analyze(p) for p in args.logs]
    for i, r in enumerate(results):
        if i < len(args.bench_out):
            r.update(parse_bench_out(args.bench_out[i]))
        if i < len(args.ycsb_out):
            r.update(parse_ycsb_out(args.ycsb_out[i]))
    if args.l0_series:
        r = results[0]
        t0 = r["l0_samples"][0][0] if r["l0_samples"] else 0.0
        with open(args.l0_series, "w") as f:
            f.write("seconds,l0_files\n")
            for ts, n in r["l0_samples"]:
                f.write(f"{ts - t0:.6f},{n}\n")
    if args.json:
        for r in results:
            r = {k: v for k, v in r.items() if k != "l0_samples"}
            print(json.dumps(r, indent=2, sort_keys=True))
    elif args.csv:
        fields = ["label", "file"] + CSV_FIELDS
        wr = csv.DictWriter(sys.stdout, fieldnames=fields)
        if not args.no_header:
            wr.writeheader()
        for i, r in enumerate(results):
            row = csv_row(r)
            row["label"] = args.label[i] if i < len(args.label) else ""
            row["file"] = r["file"]
            wr.writerow(row)
    else:
        for r in results:
            print_report(r, sys.stdout)


if __name__ == "__main__":
    main()
