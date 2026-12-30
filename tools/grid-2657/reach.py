"""reach.py <dir> <prefix>: the wrong rows by whether an application that pulls before it moves a space
comes to them, and what became of saves made between a pull and the move due then."""
import sys, json, glob, collections
d, p = sys.argv[1:3]
late = {l.split("\t")[0]: l.rstrip("\n").split("\t") for l in open(f"{d}/new.txt")}
def group(old, steps):
    """pulls: every move is in a sync. crosses: each pulled first, but one moved before the other's move was
    there to pull. blind: one moved without what had been sent."""
    knows, up = collections.defaultdict(set), set()
    n = 0
    for s in old.split():
        w, k = s[0], s[2]
        if k == "e": n += 1; knows[w].add(n)
        if k == "s": knows[w] |= up; up |= knows[w]
    sent, worst = set(up), "pulls"
    flat = []
    for s in steps.split():
        w, k, *rest = s.split(":")
        flat += [(x, "s") for x in rest[0]] if k == "f" else [(w, k)]
    for i, (w, k) in enumerate(flat):
        if k != "m": continue
        if sent - knows[w]: return "blind"
        if any(o != w and j in ("s", "l") for o, j in flat[:i]): worst = "crosses"
        for o, j in flat[i + 1:]:
            if o == w and j in ("s", "l"): break
            if o != w and j != "e": worst = "crosses"
    return worst
if __name__ == "__main__":
    wrong = json.load(open(f"{d}/{p}.wrong.json")); bad = {i for v in wrong.values() for i in v}
    g = {i: group(r[4], r[3]) for i, r in late.items()}
    rows = collections.Counter(g.values()); lost = collections.Counter(g[i] for i in bad)
    unsent = collections.Counter(g[i] for i in bad if any(x[1:4] == ":e:" and x[0]+":s" not in late[i][4].split()[k:] for k, x in enumerate(late[i][4].split())))
    print("| rows | | wrong | of them with an edit never sent on 0.5 |\n|---|---|---|---|")
    for k, say in (("pulls", "each device pulls, moves and pushes in one go"), ("crosses", "each pulled first, but two moves crossed: neither device had the other's"), ("blind", "a device moved without pulling what had been sent")):
        print(f"| {say} | {rows[k]:,} | {lost[k]:,} | {unsent[k]:,} |")
    saves, ends = collections.Counter(), collections.Counter()
    for path in glob.glob(f"{d}/{p}.?.out"):
        for l in open(path):
            i, said = l.split("\t", 1)
            for n in json.loads(said).get("notes", []):
                for how in ("refused due=true", "refused due=false", "saved due=true", "saved due=false"):
                    if n.startswith(how): saves[how] += 1; ends[how] += i in bad
    for k in sorted(saves): print(f"a save right after a pull, {k}: {saves[k]:,} rows, {ends[k]:,} of them wrong at the end")
