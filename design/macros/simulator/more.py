import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import io, contextlib
with contextlib.redirect_stdout(io.StringIO()):
    import expand as e

# the prelude's max clause as it is: a deduce* of the candidates, and a concept over them
def max_as_written(f):
    if f[0] == "concept" and isinstance(f[1][2], tuple) and f[1][2][0] == "max":
        s, r, (_, v) = f[1]
        return [("deduce*", (s, r + "#ranks", v), *f[2:]),
                ("concept", (s, r, "?best"), (s, "greatest", r + "#ranks", "?best"))]
def many(f):
    if f[0] == "deduce*": return [e.deduce(f[1], *f[2:])]
form = ("concept", ("?p","app/latest",("max","?t")), ("?e","of","?p"), ("?e","at","?t"))
rules = e.C + e.R(max_as_written, many)
for how in ("one-step operator", "core operator"):
    print("max as the prelude writes it |", how, "|", [ (k, len(v) if k=="ok" else v) for k, v in e.every_order(form, rules, how)])

# distinct intermediate forms with n (unless ...) premises, each lifted by a rule on the whole deduce
def lifts(f):
    return [("deduce", f[1]-{p}, f[2]|{p[1]}, f[3]) for p in f[1] if p[0]=="unless"]
for n in (1, 2, 4, 8, 12):
    seen, todo = set(), [e.deduce(("?x","r",1), *[("unless", ("?x","p%d"%i,1)) for i in range(n)])]
    while todo:
        f = todo.pop()
        if f in seen: continue
        seen.add(f); todo += lifts(f)
    print(f"{n:2} unless premises: {len(seen)} forms visited")
