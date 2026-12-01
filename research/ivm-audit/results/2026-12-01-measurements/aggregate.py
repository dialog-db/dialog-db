"""Fold the runs of one measurement into one table.

Reads `<measurement>_run<N>_<provider>.tsv` beside this file, groups the
lines by case (shape, provider, place, param, change) and prints, per case,
the median over the runs of each timing column with the runs' range, and
each count column once, marked `*` when the runs disagree.

    python3 aggregate.py fanout
"""

import csv
import glob
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
KEY = ["shape", "provider", "place", "param", "change"]
TIMES = [
    "write_p50_us", "write_p99_us", "poll_p50_us", "poll_p99_us",
    "total_p50_us", "total_p99_us", "unaffected_p50_us", "unaffected_p99_us",
    "first_poll_us",
]
COUNTS = [
    "runs", "rows_p50", "rows_max", "unaffected_rows_max",
    "unaffected_evaluated_p50", "allocs_p50", "moved_p50", "recomputes",
    "maintenances", "refolds", "retained_bytes", "first_rows",
]


def load(measurement):
    cases = {}
    order = []
    paths = sorted(glob.glob(os.path.join(HERE, f"{measurement}_run*_*.tsv")))
    for path in paths:
        with open(path) as handle:
            for row in csv.DictReader(handle, delimiter="\t"):
                key = tuple(row[k] for k in KEY)
                if key not in cases:
                    cases[key] = []
                    order.append(key)
                cases[key].append(row)
    return order, cases, paths


def main():
    measurement = sys.argv[1]
    order, cases, paths = load(measurement)
    print(f"# {measurement}: {len(paths)} files")
    print("\t".join(KEY + [f"{t} (min-max)" for t in TIMES] + COUNTS + ["n_runs"]))
    for key in order:
        rows = cases[key]
        out = list(key)
        for column in TIMES:
            values = [float(r[column]) for r in rows]
            median = statistics.median(values)
            out.append(f"{median:.0f} ({min(values):.0f}-{max(values):.0f})")
        for column in COUNTS:
            values = [r[column] for r in rows]
            if column in ("allocs_p50", "retained_bytes") and "na" not in values:
                numbers = [float(v) for v in values]
                spread = (max(numbers) - min(numbers)) / max(max(numbers), 1)
                mark = "" if spread < 0.02 else f" ({min(numbers):.0f}-{max(numbers):.0f})"
                out.append(f"{statistics.median(numbers):.0f}{mark}")
            else:
                out.append(values[0] + ("" if len(set(values)) == 1 else "*"))
        out.append(str(len(rows)))
        print("\t".join(out))


if __name__ == "__main__":
    main()
