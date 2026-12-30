"""The grid of #2657: which spaces, in which orders, and what each should end as.

  grid.py lines <dir> <devices> [<edits>]   writes old.txt (0.5.1's part) and new.txt (this release's)
  grid.py judge <dir> <names-old> <names-new> <result files>

A step is <device>:<what>. e: one edit, s: pull, move where due, push, m: move, l: pull,
save at once, move, push, f: rounds of s until nothing changes.
"""
import sys, json, itertools, collections, gzip

EDITS = ["ref.change","ref.remove","ref.add","list.change","list.remove","list.add","rule.name",
         "rule.comment","rule.uncomment","rule.remove","rule.add","text.change","text.remove","text.add"]
OLD_FREE, OLD_EDIT = [(), ("s",)], [("e",), ("e","s"), ("s","e")]
NEW_FREE = [(), ("m",), ("m","s")]
NEW_EDIT = [("m","e"), ("m","e","s"), ("m","s","e"), ("l",), ("m","l")]
SYNCS = ("s","l")

def programs(edits, late=NEW_EDIT):
    out = [(None, o, n) for o in OLD_FREE for n in NEW_FREE]
    for e in edits:
        out += [(e, o, n) for o in OLD_EDIT for n in NEW_FREE]
        out += [(e, o, n) for o in OLD_FREE for n in late]
    return out

def weave(parts):
    """Every order of the devices' steps that another device could tell from the rest: only syncs meet."""
    at = [i for i, p in enumerate(parts) if any(s in SYNCS for s in p)]
    for order in itertools.permutations(at):
        steps = []
        for i in order:                      # up to and with its sync, in turn
            cut = max(k for k, s in enumerate(parts[i]) if s in SYNCS) + 1
            steps += [(i, s) for s in parts[i][:cut]]
        for i, p in enumerate(parts):        # what is left meets nobody
            cut = max((k for k, s in enumerate(p) if s in SYNCS), default=-1) + 1
            steps += [(i, s) for s in p[cut:]]
        yield steps

def useful(steps, edited):
    """False where a pull on 0.5 brings nothing: the same row stands without it."""
    pushed = False
    for i, s in steps:
        mine = (i, "e") in steps[:steps.index((i, "s"))] if (i, "s") in steps else False
        if s == "s":
            if not mine and not pushed: return False
            pushed = pushed or mine
    # a sync that only pulls before an edit, or alone, needs somebody's push before it
    return True

def rows(devices, choices):
    for combo in itertools.product(*choices):
        for old in weave([c[1] for c in combo]):
            if not useful(old, None): continue
            for new in weave([c[2] for c in combo]):
                yield combo, old, new

def name(i): return "ABC"[i]
def spell(steps, combo):
    return " ".join(f"{name(i)}:{s}" + (f":{combo[i][0]}" if s in "el" else "") for i, s in steps)

def lines(to, devices, edits):
    if devices == 2:
        choices = [programs(edits)] * 2
    else:
        # The third edits nothing, so its orders are what is new; see the README.
        choices = [programs(edits)] * 2 + [programs([])]
    files, seen = {}, 0
    with open(f"{to}/new.txt", "w") as new:
        for combo, old, late in rows(devices, choices):
            o = spell(old, combo)
            file = files.setdefault(o, f"s{len(files)}")
            # Of two, the other order is the row with A and B changed about.
            for order in (["AB"] if devices == 2 else ["ABC", "ACB", "CAB"]):
                new.write(f"{seen}\t{file}\t{devices}\t{spell(late, combo)} A:f:{order}\t{o}\n"); seen += 1
    with open(f"{to}/old.txt", "w") as out:
        for o, f in files.items(): out.write(f"{f}\t{o}\n")
    print(seen, "rows,", len(files), "spaces of 0.5.1")

# What an edit makes of each cell. "X" is the concept the rule concludes, by its name now.
def effect(e, w):
    at = {"A": 3, "B": 4, "C": 5}[w]
    return {
        "ref.change": {"ref id:view": f"other:{w}"}, "ref.remove": {"ref id:view": None},
        "ref.add": {f"ref id:view-{w}": "X"},
        "list.change": {"list N1": f"other:{w}"}, "list.remove": {"list N1": None},
        "list.add": {f"list N{at}": "X"},
        "rule.name": {"name": f"name-{w}"}, "rule.comment": {"comment": f"comment-{w}"},
        "rule.uncomment": {"comment": None},
        "rule.remove": {"rule": None, "name": None, "comment": None},
        "rule.add": {f"rule {w}": "on", f"name {w}": f"added-{w}"},
        "text.change": {"text id:text": f"text-{w}"}, "text.remove": {"text id:text": None},
        "text.add": {f"text id:text-{w}": "added"},
        # What is taken back leaves the rule's value to be read.
        "label.change": {"label id:item": f"label-{w}"}, "label.remove": {"label id:item": "the rule's"},
        "tag.change": {"tag id:item": f"tag-{w}"}, "tag.remove": {"tag id:item": "the rule's"},
    }[e]

OVER = {"label id:item": "by hand", "tag id:item": "by hand"}
BASE = {"ref id:view": "X", "list N1": "X", "list N2": "note:two", "rule": "on", "name": "old name",
        "comment": "old comment", "text id:text": "old text"}

def expect(old, late):
    """Per cell the values it may end with, and whether two people contradicted each other there."""
    knows, up, edits = collections.defaultdict(set), set(), []
    def edit(w, e):
        gone = any(k[1] == "rule.remove" for k in knows[w])
        if e.startswith("rule.") and e != "rule.add" and gone: return
        one = (w, e); edits.append((one, frozenset(knows[w]))); knows[w].add(one)
    for step in (old.split() + late.split()):
        w, s, *e = step.split(":")
        if s == "f": break
        if s == "l": knows[w] |= up; edit(w, e[0]); up |= knows[w]
        if s == "s": knows[w] |= up; up |= knows[w]
        if s == "e": edit(w, e[0])
    # The last edits: those no other edit of the cell knew of.
    cells = {c: [(v, None)] for c, v in BASE.items()}
    touched = collections.defaultdict(list)
    for (w, e), knew in edits:
        for cell, value in effect(e, w).items(): touched[cell].append(((w, e), knew, value))
    for cell, by in touched.items():
        last = [t for t in by if not any(t[0] in o[1] for o in by)]
        cells[cell] = [(t[2], t[0]) for t in last]
    # Removing a rule and saying something of it are two edits of one thing.
    removed = [((w, e), k) for (w, e), k in edits if e == "rule.remove"]
    said = [((w, e), k) for (w, e), k in edits if e in ("rule.name", "rule.comment", "rule.uncomment")]
    torn = any(a[0] not in b[1] and b[0] not in a[1] for a in removed for b in said)
    return cells, torn, [e for (_, e), _ in edits]

def cells_of(read, now, old):
    X = {now["concept alias"]: "X", old["concept alias"]: "X by its old name"}
    out = {}
    def put(cell, values):
        v = [X.get(i, i) for i in values]
        out[cell] = v[0] if len(v) == 1 else (None if not v else "+".join(v))
    for of, v in read["ref"].items(): put(f"ref {of}", v)
    for of, v in read["list"].items(): put(f"list {of}", v)
    for of, v in read["text"].items(): put(f"text {of}", v)
    for the, held in read.get("over", {}).items():
        for of, v in held.items(): put(f"{the} {of}", v)
    for key, tag in (("alias", ""), ("nick-a", " A"), ("nick-b", " B"), ("nick-c", " C")):
        of = now[f"rule {key}"]
        stored, on = of in read["rules"], read["derived"][key]
        if on: out[f"rule{tag}"] = "on"
        elif stored: out[f"rule{tag}"] = "stored and silent"
        elif old[f"rule {key}"] in read["rules"]: out[f"rule{tag}"] = "inert"
        put(f"name{tag}", read["name"].get(of, []))
        if not tag: put("comment", read["comment"].get(of, []))
    return out

def judge(to, names_old, names_new, results):
    old, now = json.load(open(names_old)), json.load(open(names_new))
    late = {}
    for l in open(f"{to}/new.txt"):
        i, f, d, s, o = l.rstrip("\n").split("\t"); late[i] = (o, s)
    total, found, rounds = collections.Counter(), collections.defaultdict(list), collections.Counter()
    by = collections.defaultdict(collections.Counter)
    unread = set(late)
    for path in results:
        for l in open(path):
            i, said = l.split("\t", 1); said = json.loads(said); unread.discard(i)
            o, s = late[i]
            if said.get("reads") and said["reads"][0].get("over"): BASE.update(OVER)
            cells, torn, edits = expect(o, s)
            fought = torn or any(len({v for v, _ in vs}) > 1 for vs in cells.values())
            kind = "two people changed the same thing" if fought else ("nobody edited" if not edits else "no edit contradicted")
            total[kind] += 1
            bad = set()
            if "error" in said:
                bad.add("error: " + said["error"][:160])
            else:
                for n in said["notes"]:
                    if n.startswith("rounds"): rounds[int(n.split()[1])] += 1
                    if n == "endless": bad.add("it never ends")
                    if n.startswith("refused"): total["a save between a pull and its move: refused, then made after it"] += 1
                    if n.startswith("saved"): total["a save between a pull and its move: taken"] += 1
                if len(said["reads"]) > 1: bad.add("devices read apart")
                for read in said["reads"]:
                    if read["due"]: bad.add("a move is still due")
                    got = cells_of(read, now, old)
                    gone = "rule.remove" in edits
                    if torn:
                        if got.get("rule") is None:
                            for c in ("name", "comment"): got.pop(c, None)
                            cells = {**cells, "rule": [(None, None)], "name": [(None, None)], "comment": [(None, None)]}
                        else:
                            said_of = {}
                            for w_e, vs in ((e, effect(e[1], e[0])) for vs in cells.values() for _, e in vs if e):
                                if w_e[1] in ("rule.name", "rule.comment", "rule.uncomment"): said_of.update({c: [(v, w_e)] for c, v in vs.items()})
                            cells = {**cells, "rule": [("on", None)], **{c: said_of.get(c, [(BASE[c], None)]) for c in ("name", "comment")}}
                    for cell in set(cells) | set(got):
                        may, is_ = [v for v, _ in cells.get(cell, [(None, None)])], got.get(cell)
                        if is_ in may: continue
                        if is_ == "X by its old name" and "X" in may and gone:
                            total["a reference is left by the old name, its rule removed"] += 1; continue
                        if may == [None]: what = "what was removed is back" if any(e for _, e in cells.get(cell, [])) else "something nobody wrote"
                        elif any(e for _, e in cells[cell]): what = "an edit is lost"
                        else: what = "what nobody touched changed"
                        bad.add(f"{what}: {cell.split()[0]}, {'/'.join(sorted({e[1] for _, e in cells.get(cell, []) if e})) or '-'}, reads {is_ and is_.split('-')[0].split(':')[0]}")
            if bad:
                total[kind + ": wrong"] += 1
                for b in bad: by[kind][b] += 1; found[(kind, b)].append((i, o, s))
    for k, n in sorted(total.items()): print(f"{n:8} {k}")
    print("rounds until nothing changes:", dict(sorted(rounds.items())), " rows with no result:", len(unread))
    for kind, wrongs in by.items():
        print(f"\n{kind}:")
        for b, n in wrongs.most_common():
            shortest = min(found[(kind, b)], key=lambda r: (len(r[1].split()) + len(r[2].split()), len(r[2]), r[1] + r[2]))
            print(f"{n:8} {b}\n           {shortest[0]}: 0.5.1 [{shortest[1]}] 0.6 [{shortest[2]}]")
    if results: json.dump({f"{k[0]}|{k[1]}": [r[0] for r in v] for k, v in found.items()}, open(results[0].rsplit(".", 2)[0] + ".wrong.json", "w"))

if sys.argv[1] == "lines": lines(sys.argv[2], int(sys.argv[3]), sys.argv[4].split(",") if len(sys.argv) > 4 else EDITS)
else: judge(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5:])
