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

    return {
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
    }


CSV_FIELDS = [
    "span_sec", "flushes", "preempting_flushes", "concurrent_flushes",
    "idle_flushes", "preempting_flush_pct", "overlapping_flush_pct_time_based",
    "flush_sec", "preempting_flush_sec", "major_compactions",
    "major_compaction_sec", "preempting_pct_of_compaction_time",
    "trivial_moves", "writer_waits_memtable_full", "writer_waits_l0_stop",
    "n_dedicated_flush_threads", "l1_preempting_pct_of_compaction",
]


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
    args = ap.parse_args()

    results = [analyze(p) for p in args.logs]
    if args.json:
        for r in results:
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
