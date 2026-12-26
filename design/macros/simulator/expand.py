"""Throwaway model of specification 001's expansion, to compare ways of deciding
when two expansions of one form conflict. Forms are nested tuples; a rule is
(name, function from a form to a list of output forms, or None)."""
import itertools

CORE = {"deduce", "claim", "induce"}
def op(f): return f[0]
class Refused(Exception): pass

def deduce(head, *when, unless=()):
    return ("deduce", frozenset(when), frozenset(unless), head)

# concept (subject relation value) premise...
def concept_claim(f):
    if op(f) == "concept": return [("claim", f[1][1])]
def concept_rule(f):
    if op(f) == "concept": return [deduce(f[1], *f[2:])]
def concept_max(f):               # an election, lowered by a rule of its own
    if op(f) == "concept" and isinstance(f[1][2], tuple) and f[1][2][0] == "max":
        s, r, (_, v) = f[1]
        return [deduce((s, r + "#ranks", v), *f[2:]),
                deduce((s, r, "?best"), (s, "greatest", r + "#ranks", "?best"))]
def badge_concept(f):             # two members, two meanings of acme/badge
    if op(f) == "acme/badge": return [("concept", ("?p", "app/badge", "A"), f[1])]
def badge_deduce(f):
    if op(f) == "acme/badge": return [deduce(("?p", "app/badge", "B"), f[1])]
def badge_effect(f):              # adds an effect beside the badge
    if op(f) == "acme/badge": return [("induce", f[1])]

# the two kinds of rule that rewrite a form that is not their own
def lift_unless(f):
    if op(f) == "deduce":
        for p in f[1]:
            if p[0] == "unless": return [("deduce", f[1] - {p}, f[2] | {p[1]}, f[3])]
def lift_send(f):
    if op(f) == "deduce" and len(f[3]) == 2:
        r, v = f[3]
        return [("deduce", f[1] | {("derive", r, v, "?i")}, f[2], ("?i", r, v))]

def full(form, rules, conflict, fuel=60):
    if fuel == 0: raise Refused("bound")
    found = []
    for name, rule in rules:
        out = rule(form)
        if out: found.append((name, out))
    if not found:
        if op(form) in CORE: return frozenset([form])
        raise Refused("unmatched")
    if conflict == "one-step operator":           # spec 001 as drafted
        by = {}
        for name, out in found:
            for f in out: by.setdefault(op(f), {}).setdefault(name, set()).add(f)
        for o, per in by.items():
            if len({frozenset(s) for s in per.values()}) > 1: raise Refused("ambiguous " + o)
        return frozenset().union(*(full(f, rules, conflict, fuel-1) for _, out in found for f in out))
    each = [(n, frozenset().union(*(full(f, rules, conflict, fuel-1) for f in out))) for n, out in found]
    if conflict == "core operator":               # compared once fully expanded
        by = {}
        for name, core in each:
            for f in core: by.setdefault(op(f), {}).setdefault(name, set()).add(f)
        for o, per in by.items():
            if len({frozenset(s) for s in per.values()}) > 1: raise Refused("ambiguous " + o)
    if conflict == "any difference":
        if len({c for _, c in each}) > 1: raise Refused("ambiguous")
    return frozenset().union(*(c for _, c in each))

def every_order(form, rules, conflict):
    seen = set()
    for order in itertools.permutations(rules):
        try: seen.add(("ok", tuple(sorted(map(repr, full(form, order, conflict))))))
        except Refused as r: seen.add(("refused", str(r)))
    return seen

R = lambda *fs: [(f.__name__, f) for f in fs]
C = R(concept_claim, concept_rule)
cases = {
 "plain concept": (("concept", ("?i","app/item","?n"), ("?i","name","?n")), C),
 "concept with max, lowered by its own rule": (("concept", ("?p","app/latest",("max","?t")), ("?e","at","?t")), C + R(concept_max)),
 "acme/badge: one member writes concept, one deduce": (("acme/badge", ("?p","status","?s")), C + R(badge_concept, badge_deduce)),
 "acme/badge: a deduce, and an effect beside it": (("acme/badge", ("?p","status","?s")), R(badge_deduce, badge_effect)),
 "unless and send on one deduce": (deduce(("app/toggle","?x"), ("?x","item",1), ("unless",("?x","done",True))), R(lift_unless, lift_send)),
}
for title, (form, rules) in cases.items():
    print(title)
    for how in ("one-step operator", "core operator", "any difference"):
        got = every_order(form, rules, how)
        for g in got:
            kinds = [x.split("'")[1] for x in g[1]] if g[0] == "ok" else g[1]
            print(f"  {how:18} {'same in every order' if len(got)==1 else 'DIFFERS BY ORDER'}: {g[0]} {kinds}")
