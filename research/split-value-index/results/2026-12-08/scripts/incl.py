#!/usr/bin/env python3
"""Inclusive cost per function of callgrind files, side by side.

    incl.py <label>=<file>[~<file>] ... [--top N] [--sort LABEL-LABEL]

`a~b` subtracts file b's costs from file a's (a pass's own cost from a
run of two). Names are shortened to the function's path without generic
arguments.
"""
import re, subprocess, sys
line = re.compile(r"^\s*([\d,]+) \([\d.]+%\)\s+(.*?)\s+\[")
def costs(path):
    out = subprocess.run(["callgrind_annotate","--inclusive=yes","--threshold=100",path],capture_output=True,text=True).stdout
    d = {}
    for l in out.splitlines():
        m = line.match(l)
        if not m: continue
        name = m[2].split(":",1)[-1]
        name = re.sub(r"<[^<>]*>", "", name)
        name = re.sub(r"<[^<>]*>", "", name)
        name = re.sub(r"<[^<>]*>", "", name)
        d[name[:110]] = max(d.get(name[:110],0), int(m[1].replace(",","")))
    return d
args = sys.argv[1:]; top=40; sort=None
if "--top" in args: i=args.index("--top"); top=int(args[i+1]); del args[i:i+2]
if "--sort" in args: i=args.index("--sort"); sort=args[i+1]; del args[i:i+2]
cols = {}
for a in args:
    label, spec = a.split("=",1)
    parts = spec.split("~")
    d = costs(parts[0])
    if len(parts) > 1:
        e = costs(parts[1]); d = {k: d.get(k,0)-e.get(k,0) for k in set(d)|set(e)}
    cols[label] = d
labels = list(cols)
names = set().union(*cols.values())
if sort:
    a,b = sort.split("-"); key = lambda n: -(cols[a].get(n,0)-cols[b].get(n,0))
else:
    key = lambda n: -max(abs(cols[l].get(n,0)) for l in labels)
print("".join(f"{l:>12}" for l in labels))
for n in sorted(names, key=key)[:top]:
    print("".join(f"{cols[l].get(n,0):>12}" for l in labels), " ", n)
