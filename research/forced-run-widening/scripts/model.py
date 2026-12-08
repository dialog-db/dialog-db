"""The independent-coin model of force-split runs.

Each entry of weight w closes its frame with probability w / S (the weight
coin, `weight_paced_cut`), independently. A frame heavier than C = f * S is
force-split into a run. For a given entry-weight mix this simulates frames
and reports the share of frames that are runs, the share of entries (and
of weight) in runs, and the runs' mean and 99th-percentile length.

Usage: python3 model.py [S] [f] [frames] [seed]
"""

import math
import random
import sys

S = int(sys.argv[1]) if len(sys.argv) > 1 else 65536
F = int(sys.argv[2]) if len(sys.argv) > 2 else 3
FRAMES = int(sys.argv[3]) if len(sys.argv) > 3 else 200_000
SEED = int(sys.argv[4]) if len(sys.argv) > 4 else 1
C = F * S

MIXES = {
    "fixed 176 B": lambda r: 176,
    "fixed 400 B": lambda r: 400,
    "uniform 100-600 B": lambda r: r.randint(100, 600),
    "lognormal, median 200 B": lambda r: max(40, int(r.lognormvariate(math.log(200), 0.6))),
}


def simulate(weight, rng):
    frames = runs = entries = run_entries = 0
    total = run_weight = 0
    lengths = []
    for _ in range(FRAMES):
        w_sum = n = 0
        while True:
            w = weight(rng)
            w_sum += w
            n += 1
            if rng.random() < w / S:
                break
        frames += 1
        entries += n
        total += w_sum
        if w_sum > C:
            runs += 1
            run_entries += n
            run_weight += w_sum
            lengths.append(w_sum)
    lengths.sort()
    p99 = lengths[int(0.99 * len(lengths))] if lengths else 0
    mean = sum(lengths) / len(lengths) if lengths else 0
    return frames, runs, entries, run_entries, total, run_weight, mean, p99


print(f"S = {S}, ceiling = {F} x S = {C}, {FRAMES} frames per mix, seed {SEED}")
print(f"closed form (exponential frames): runs {math.exp(-F):.4f} of frames, "
      f"{(1 + F) * math.exp(-F):.4f} of weight, mean run {(F + 1) * S / S:.1f} S")
print("| mix | runs / frames | entries in runs | weight in runs | mean run (x S) | p99 run (x S) |")
print("|---|---|---|---|---|---|")
for name, weight in MIXES.items():
    rng = random.Random(SEED)
    frames, runs, entries, run_entries, total, run_weight, mean, p99 = simulate(weight, rng)
    print(f"| {name} | {runs / frames:.4f} | {run_entries / entries:.4f} | "
          f"{run_weight / total:.4f} | {mean / S:.2f} | {p99 / S:.2f} |")
