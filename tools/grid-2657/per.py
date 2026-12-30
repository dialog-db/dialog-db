"""per.py <dir> <prefix>: of each edit nobody contradicted, how many ends keep it, by when it was made."""
import sys, json, collections, runpy, glob, io, contextlib
d, p = sys.argv[1:3]
sys.argv = ["grid.py", "judge", d, f"{d}/names-old.json", f"{d}/{p}.names.json"]
with contextlib.redirect_stdout(io.StringIO()): g = runpy.run_path("grid.py")
old, now = json.load(open(f"{d}/names-old.json")), json.load(open(f"{d}/{p}.names.json"))
late = {}
for l in open(f"{d}/new.txt"):
    i, f, n, s, o = l.rstrip("\n").split("\t"); late[i] = (o, s)
kept = collections.defaultdict(collections.Counter)
for path in glob.glob(f"{d}/{p}.?.out"):
    for l in open(path):
        i, said = l.split("\t", 1); said = json.loads(said); o, s = late[i]
        cells, torn, edits = g["expect"](o, s)
        if torn or "error" in said: continue
        gots = [g["cells_of"](r, now, old) for r in said["reads"]]
        by = collections.defaultdict(list)
        for c, vs in cells.items():
            if len({v for v, _ in vs}) == 1:
                for v, e in vs:
                    if e: by[e].append((c, v))
        for (w, e), cs in by.items():
            if (w, e) not in [(x, y) for x, y in by] : continue
            if f"{w}:e:{e}" in o.split():
                at = o.split().index(f"{w}:e:{e}")
                when = "on 0.5, sent" if f"{w}:s" in o.split()[at:] else "on 0.5, unsent"
            elif f"{w}:l:{e}" in s.split(): when = "0.6, right after a pull"
            else:
                st = s.split(); at = st.index(f"{w}:e:{e}")
                when = "0.6, after the move"
            gone = "rule.remove" in edits
            ok = all(got.get(c) == v or (v == "X" and gone and got.get(c) == "X by its old name") for got in gots for c, v in cs)
            kept[e][when] += 1; kept[e][when + " lost"] += not ok
W = ["on 0.5, unsent", "on 0.5, sent", "0.6, after the move", "0.6, right after a pull"]
print("| edit | " + " | ".join(W) + " |\n|---|" + "---|" * len(W))
for e in g["EDITS"] + ["label.change", "label.remove", "tag.change", "tag.remove"]:
    if e in kept: print(f"| {e} | " + " | ".join(f"{kept[e][w+' lost']} of {kept[e][w]}" for w in W) + " |")
