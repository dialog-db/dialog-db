#!/usr/bin/env python3
"""Run the sitting's jobs under a memory and slot budget, in list order.

    queue.py <jobs-file> <log> [slots] [memory-gb]

A job line: `<memory-gb> <shell command>`. The first job in list order whose
memory fits beside the running ones starts when a slot is free (a job
larger than the budget runs alone). Lines starting with `#` are skipped. Callgrind counts
instructions, not time, so jobs running side by side do not move each
other's counts; nothing timed runs here.
"""
import subprocess
import sys
import time

jobs_file, log = sys.argv[1], sys.argv[2]
slots = int(sys.argv[3]) if len(sys.argv) > 3 else 4
budget = float(sys.argv[4]) if len(sys.argv) > 4 else 13.0

jobs = []
for line in open(jobs_file):
    line = line.strip()
    if not line or line.startswith("#"):
        continue
    mem, command = line.split(" ", 1)
    jobs.append((float(mem), command))

running = []  # (process, mem, command, started)
out = open(log, "a", buffering=1)
out.write(f"queue: {len(jobs)} jobs, {slots} slots, {budget} GB\n")
while jobs or running:
    for item in list(running):
        process, mem, command, started = item
        if process.poll() is not None:
            running.remove(item)
            status = "ok" if process.returncode == 0 else f"FAILED {process.returncode}"
            out.write(f"{time.strftime('%H:%M:%S')} {status} {int(time.time() - started)}s {command}\n")
    used = sum(mem for _, mem, _, _ in running)
    # First fit, in list order: the first job that fits the free slots and
    # memory starts; a large job waits without holding the smaller ones.
    while len(running) < slots:
        fit = next(
            (i for i, (mem, _) in enumerate(jobs) if not running or used + mem <= budget),
            None,
        )
        if fit is None:
            break
        mem, command = jobs.pop(fit)
        process = subprocess.Popen(command, shell=True, stdout=out, stderr=out)
        running.append((process, mem, command, time.time()))
        used += mem
        out.write(f"{time.strftime('%H:%M:%S')} start {command}\n")
    time.sleep(5)
out.write("queue: done\n")
