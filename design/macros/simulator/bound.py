"""Two checks of specification 001 as it stood at a3155a6. Forms are nested tuples.
1. What "count each match against the bound" counts when n parts of one form are
   each rewritten by a match of its own, as an `unless` premise was before a core
   form took it.
2. The specification's rule for a head without a subject, beside a plain rule."""
import sys

# --- 1. what "count each match against the bound" counts, for n (unless ..) premises
def lifts(f):   # every binding of the one rule that moves an unless: one match per member
    return [("deduce", f[1]-{p}, f[2]|{p[1]}, f[3]) for p in f[1] if p[0] == "unless"]
def start(n):
    return ("deduce", frozenset(("unless", ("?x", "p%d" % i, 1)) for i in range(n)), frozenset(), ("?x", "r", 1))
def naive(f):                 # steps 1-10 read literally: every match expanded in turn
    return sum(1 + naive(g) for g in lifts(f))
def memo(f, seen):            # the same, each distinct form expanded once
    if f in seen: return 0
    seen.add(f); return sum(1 + memo(g, seen) for g in lifts(f))
def chain(f):                 # longest chain of steps from the written form to a core form
    return max((1 + chain(g) for g in lifts(f)), default=0)
print("n  literal  each-form-once  longest-chain  one-order")
for n in (1, 2, 4, 6, 8):
    f = start(n); print(f"{n}  {naive(f):>9}  {memo(f, set()):>6}  {chain(f):>3}  {n:>3}")
import math
for n in (12,):
    print(f"{n}  {sum(math.factorial(n)//math.factorial(n-k) for k in range(1,n+1)):>9}  {n*2**(n-1):>6}  {n:>3}  {n:>3}   (computed)")

# --- 2. the spec's own send rule, beside a plain rule for the short deduce
CORE = {"deduce!"}            # the core map; "deduce" here is the short form
class Refused(Exception): pass
def send_short(f):            # (deduce (?r ?v) ... ?premises), as the spec writes it
    if f[0] == "deduce" and len(f[1]) == 2:
        r, v = f[1]; return [("deduce", ("?inv", r, v), ("derive", r, v, "?inv"), *f[2:])]
def plain_any(f):             # (deduce ?head ... ?premises): any head
    if f[0] == "deduce": return [("deduce!", f[1], frozenset(f[2:]))]
def plain_three(f):           # (deduce (?s ?r ?v) ... ?premises): a head of three parts only
    if f[0] == "deduce" and len(f[1]) == 3: return [("deduce!", f[1], frozenset(f[2:]))]
def compiles(core):           # the compiler takes a head with a subject only
    return len(core[1]) == 3
def full(f, rules):
    found = [(n, r(f)) for n, r in rules if r(f)]
    if not found:
        if f[0] in CORE and compiles(f): return frozenset([f])
        raise Refused("unmatched: " + repr(f[:2]))
    each = [frozenset().union(*(full(g, rules) for g in out)) for _, out in found]
    if len(set(each)) > 1: raise Refused("ambiguous")
    return each[0]
form = ("deduce", (":grocery/toggle", "?payload"), ("?i", "item", 1))
for label, rules in (("send rule + plain rule taking any head", [("send", send_short), ("plain", plain_any)]),
                     ("send rule + plain rule taking a head of three parts", [("send", send_short), ("plain", plain_three)])):
    try: print(label, "->", "ok", len(full(form, rules)), "core form")
    except Refused as r: print(label, "->", "REFUSED", r)
