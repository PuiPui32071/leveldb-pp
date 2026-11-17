#!/usr/bin/env python3
"""Compare flush modes in a run_2x2.sh summary.csv.

Rows are grouped by configuration (workload, memtable/SSTable size,
compaction mode) and flush mode; repetitions (_rN) are aggregated into
mean, standard deviation and a 95% confidence interval.  For every
configuration the flush modes are compared pairwise with Welch's t-test:

  upstream  -> shared     cost of the new code with decoupling off   (A0 vs A1)
  shared    -> decoupled  effect of decoupling                       (A1 vs B)
  upstream  -> decoupled  overall change vs the original LevelDB     (A0 vs B)

"delta" is (to - from) / from.  p < 0.05 is marked with "*".  Columns that
are empty for a mode (e.g. counters for the upstream binary) are skipped.

Usage:
  compare.py summary.csv                    markdown report (all metrics)
  compare.py --metrics ops_per_sec,p99_us summary.csv
  compare.py --csv summary.csv              long-format CSV for plotting

Only the Python standard library is used.
"""

import argparse
import csv
import math
import re
import sys
from collections import defaultdict

LABEL_RE = re.compile(
    r"^(?P<wl>[^_]+)_mt(?P<mt>\d+)_sst(?P<sst>\d+)_(?P<cmode>[^_]+)_"
    r"(?P<fmode>upstream|shared|decoupled)_r(?P<rep>\d+)$")

# metric -> (description, +1 if higher is better, -1 if lower is better)
METRICS = {
    "ops_per_sec": ("throughput (ops/s)", +1),
    "micros_per_op": ("micros/op", -1),
    "p50_us": ("P50 write latency (us)", -1),
    "p99_us": ("P99 write latency (us)", -1),
    "p999_us": ("P99.9 write latency (us)", -1),
    "failed_ops": ("YCSB failed operations", -1),
    "insert_p99_us": ("YCSB INSERT P99 (us)", -1),
    "insert_p999_us": ("YCSB INSERT P99.9 (us)", -1),
    "update_p99_us": ("YCSB UPDATE P99 (us)", -1),
    "update_p999_us": ("YCSB UPDATE P99.9 (us)", -1),
    "rmw_p99_us": ("YCSB READ-MODIFY-WRITE P99 (us)", -1),
    "rmw_p999_us": ("YCSB READ-MODIFY-WRITE P99.9 (us)", -1),
    "read_avg_us": ("YCSB READ avg (us)", -1),
    "read_p99_us": ("YCSB READ P99 (us)", -1),
    "read_p999_us": ("YCSB READ P99.9 (us)", -1),
    "scan_p99_us": ("YCSB SCAN P99 (us)", -1),
    "span_sec": ("run time (s, LOG span)", -1),
    "preempting_pct_of_compaction_time":
        ("preempting flush / compaction time (%)", -1),
    "major_compaction_sec": ("major compaction wall time (s)", -1),
    "l1_compaction_mb_per_sec": ("L1->L2 compaction throughput (MB/s)", +1),
    "l0_avg_files": ("avg L0 files (time-weighted)", -1),
    "l0_pct_time_ge_slowdown": ("time with L0 >= 8 (%)", -1),
    "slowdown_sec": ("L0 slowdown stall (s)", -1),
    "slowdown_pct_of_span": ("L0 slowdown stall (% of run)", -1),
    "memtable_full_wait_sec": ("memtable-full stall (s)", -1),
    "l0_stop_wait_sec": ("L0 stop stall (s)", -1),
    "write_amplification": ("write amplification", -1),
    "flush_forced_l0": ("flushes kept in L0 by Race 3 rule", -1),
    "token_wait_pct_of_span": ("manifest-writer token wait (% of run)", -1),
}

PAIRS = [("upstream", "shared"), ("shared", "decoupled"),
         ("upstream", "decoupled")]


# ---------------------------------------------------------------- statistics

def mean(xs):
    return sum(xs) / len(xs)


def stdev(xs):
    if len(xs) < 2:
        return 0.0
    m = mean(xs)
    return math.sqrt(sum((x - m) ** 2 for x in xs) / (len(xs) - 1))


def _betacf(a, b, x):
    # Continued fraction for the incomplete beta function (Numerical Recipes).
    tiny = 1e-300
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, 300):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < 1e-12:
            break
    return h


def betainc(a, b, x):
    """Regularized incomplete beta I_x(a, b)."""
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    lbt = (math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) +
           a * math.log(x) + b * math.log(1.0 - x))
    if x < (a + 1.0) / (a + b + 2.0):
        return math.exp(lbt) * _betacf(a, b, x) / a
    return 1.0 - math.exp(lbt) * _betacf(b, a, 1.0 - x) / b


def t_two_sided_p(t, df):
    return betainc(df / 2.0, 0.5, df / (df + t * t))


def t_quantile_975(df):
    """t such that P(T <= t) = 0.975, by bisection on t_two_sided_p."""
    lo, hi = 0.0, 1000.0
    for _ in range(200):
        mid = (lo + hi) / 2.0
        if t_two_sided_p(mid, df) > 0.05:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2.0


def ci95(xs):
    if len(xs) < 2:
        return None
    return t_quantile_975(len(xs) - 1) * stdev(xs) / math.sqrt(len(xs))


def welch(a, b):
    """Two-sided Welch t-test p-value, or None if it cannot be computed."""
    if len(a) < 2 or len(b) < 2:
        return None
    va, vb = stdev(a) ** 2 / len(a), stdev(b) ** 2 / len(b)
    if va + vb == 0:
        return 0.0 if mean(a) != mean(b) else 1.0
    t = (mean(b) - mean(a)) / math.sqrt(va + vb)
    df = (va + vb) ** 2 / (va ** 2 / (len(a) - 1) + vb ** 2 / (len(b) - 1))
    return t_two_sided_p(abs(t), df)


# ---------------------------------------------------------------- input

def load(path):
    """config -> fmode -> metric -> [values]"""
    data = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    with open(path, newline="") as f:
        rows = [line for line in f if not line.startswith("#")]
    for row in csv.DictReader(rows):
        m = LABEL_RE.match(row.get("label", ""))
        if not m:
            continue
        config = (m["wl"], int(m["mt"]), int(m["sst"]), m["cmode"])
        for k, v in row.items():
            if k in ("label", "file") or v in (None, ""):
                continue
            try:
                data[config][m["fmode"]][k].append(float(v))
            except ValueError:
                pass
    return data


def fmt(x):
    if x is None:
        return "-"
    if x == 0:
        return "0"
    if abs(x) >= 1000:
        return f"{x:,.0f}"
    if abs(x) >= 10:
        return f"{x:.1f}"
    return f"{x:.3g}"


# ---------------------------------------------------------------- output

def report_markdown(data, metrics, out):
    w = out.write
    w("# Flush decoupling comparison\n\n")
    w("mean ± 95% CI (n = repetitions). delta = (to − from) / from; "
      "`*` = Welch p < 0.05; ✓/✗ = change is better/worse for that metric.\n")
    for config in sorted(data):
        wl, mt, sst, cmode = config
        modes = [m for m in ("upstream", "shared", "decoupled")
                 if m in data[config]]
        pairs = [p for p in PAIRS if p[0] in modes and p[1] in modes]
        w(f"\n## {wl}, memtable {mt} MiB, SSTable {sst} MiB, {cmode} compaction\n\n")
        head = ["metric"] + [f"{m} (n={max((len(v) for v in data[config][m].values()), default=0)})"
                             for m in modes]
        head += [f"{a}→{b}" for a, b in pairs]
        w("| " + " | ".join(head) + " |\n")
        w("|" + "---|" * len(head) + "\n")
        for key in metrics:
            desc, sign = METRICS.get(key, (key, 0))
            vals = {m: data[config][m].get(key, []) for m in modes}
            if not any(vals.values()):
                continue
            cells = [desc]
            for m in modes:
                xs = vals[m]
                if not xs:
                    cells.append("-")
                    continue
                c = ci95(xs)
                cells.append(fmt(mean(xs)) + (f" ± {fmt(c)}" if c else ""))
            for a, b in pairs:
                xa, xb = vals[a], vals[b]
                if not xa or not xb:
                    cells.append("-")
                    continue
                ma, mb = mean(xa), mean(xb)
                if ma == 0:
                    cells.append("-" if mb == 0 else "new")
                    continue
                d = (mb - ma) / abs(ma)
                p = welch(xa, xb)
                star = "*" if p is not None and p < 0.05 else ""
                mark = ""
                if star and sign:
                    mark = " ✓" if d * sign > 0 else " ✗"
                ptxt = f" (p={p:.3f})" if p is not None else ""
                cells.append(f"{d * 100:+.1f}%{star}{mark}{ptxt}")
            w("| " + " | ".join(cells) + " |\n")


def report_csv(data, metrics, out):
    wr = csv.writer(out)
    wr.writerow(["workload", "memtable_mib", "sst_mib", "compaction",
                 "flush_mode", "metric", "n", "mean", "stdev", "ci95"])
    for config in sorted(data):
        for fmode, ms in sorted(data[config].items()):
            for key in metrics:
                xs = ms.get(key)
                if not xs:
                    continue
                wr.writerow(list(config) + [fmode, key, len(xs), mean(xs),
                                            stdev(xs), ci95(xs) or ""])


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("summary", help="summary.csv written by run_2x2.sh")
    ap.add_argument("--metrics", help="comma-separated metric columns "
                    f"(default: {','.join(METRICS)})")
    ap.add_argument("--csv", action="store_true",
                    help="long-format CSV instead of markdown")
    args = ap.parse_args()
    metrics = args.metrics.split(",") if args.metrics else list(METRICS)
    data = load(args.summary)
    if not data:
        sys.exit(f"no run_2x2.sh rows in {args.summary}")
    (report_csv if args.csv else report_markdown)(data, metrics, sys.stdout)


if __name__ == "__main__":
    main()
