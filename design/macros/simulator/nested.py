"""A backtick inside a backtick, filled at every depth: can the `syntax` sugar
be written as a rule about syntax, with no mark beyond the backtick?

A model of the specification's patterns and expansions only: a constant
matches an equal constant, `?x` binds a node, `... ?x` takes the rest of a
run, a pattern is closed, and an expansion fills what the premises bound. The
one thing added is that a fill goes inside a backtick that the expansion
holds. Nothing here is the expander of the repository.
"""
import re

def read(text):
    toks = re.findall(r"[()`]|\"[^\"]*\"|[^\s()`]+", text)
    def node(i):
        t = toks[i]
        if t == "(":
            out, i = [], i + 1
            while toks[i] != ")":
                n, i = node(i); out.append(n)
            return out, i + 1
        if t == "`":
            n, i = node(i + 1); return ("quote", n), i
        return t, i + 1
    n, i = node(0); assert i == len(toks); return n

def show(n):
    if isinstance(n, tuple): return "`" + show(n[1])
    if isinstance(n, list): return "(" + " ".join(show(x) for x in n) + ")"
    return n

var = lambda n: isinstance(n, str) and n.startswith("?")

def match(pat, form, env):
    if var(pat):
        if pat in env: return env[pat] == form
        env[pat] = form; return True
    if isinstance(pat, tuple):
        return isinstance(form, tuple) and match(pat[1], form[1], env)
    if isinstance(pat, list):
        if not isinstance(form, list): return False
        if len(pat) >= 2 and pat[-2] == "...":
            head = pat[:-2]
            if len(form) < len(head): return False
            env[pat[-1]] = ("rest", form[len(head):])
            return all(match(p, f, env) for p, f in zip(head, form))
        return len(pat) == len(form) and all(match(p, f, env) for p, f in zip(pat, form))
    return pat == form

class Unbound(Exception): pass

def fill(t, env):
    if var(t):
        if t not in env: raise Unbound(t)
        return env[t]
    if isinstance(t, tuple): return ("quote", fill(t[1], env))   # the added rule
    if isinstance(t, list):
        out, i = [], 0
        while i < len(t):
            if t[i] == "...": out += env[t[i + 1]][1]; i += 2
            else: out.append(fill(t[i], env)); i += 1
        return out
    return t

uses = 0
def apply(rule, form):
    """One rule about syntax, written as (deduce (?f :syntax/expansion* `E) (?f :syntax/form `P) premise...)."""
    global uses
    assert rule[0] == "deduce"
    exp = next(c for c in rule[1:] if c[1] == ":syntax/expansion*")[2][1]
    pat = next(c for c in rule[1:] if c[1] == ":syntax/form")[2][1]
    env = {}
    if not match(pat, form, env): return None
    for c in rule[1:]:
        if len(c) == 3 and c[1] == "syntax/fresh":
            uses += 1; env[c[2]] = "%s#%d" % (c[2], uses)
    return fill(exp, env)

SUGAR = read("""
(deduce
  (?f :syntax/expansion*
      `(deduce (?g :syntax/expansion* `?output)
               (?g :syntax/form `?pattern)
               ... ?premises))
  (?f :syntax/form `(syntax ?output (source ?pattern) ... ?premises))
  (:g syntax/fresh ?g))""")

def check(name, got, want):
    print("%-58s %s" % (name, "ok" if got == want else "DIFFERS"))
    if got != want: print("   got  ", got, "\n   want ", want)

r1 = apply(SUGAR, read("(syntax (assert (?who :app/greeting ?text)) (source (app/greet ?who ?text)))"))
check("1 the sugar gives a rule", show(r1),
      "(deduce (?g#1 :syntax/expansion* `(assert (?who :app/greeting ?text))) (?g#1 :syntax/form `(app/greet ?who ?text)))")
check("2 that rule expands a use", show(apply(r1, read('(app/greet person:ada "Hello")'))),
      '(assert (person:ada :app/greeting "Hello"))')

r3 = apply(SUGAR, read("(syntax (assert (?g :app/x ?output)) (source (app/k ?g ?output)) (keyword ?output))"))
check("3 an author's ?g and ?output are not captured", show(apply(r3, read("(app/k a :b)"))), "(assert (a :app/x :b))")
check("3 a premise beside the pattern is carried", show(r3[-1]), "(keyword ?output)")

try: apply(SUGAR[:-1], read("(syntax (assert (?w :a/b 1)) (source (app/z ?w)))")); got = "accepted"
except Unbound as e: got = "refused at %s" % e
check("4 without syntax/fresh the rule's own ?g is unbound", got, "refused at ?g")

# A library's rule that expands to the sugar, so a source text gives rules from
# pass to pass. No backtick stands inside a backtick in the library's rule.
GEN = read("""
(deduce
  (?f :syntax/expansion* `(syntax (app/gen (s ?n)) (source (app/tick))))
  (?f :syntax/form `(app/gen ?n)))""")

def ends(form, rules, depth=0):
    """Every core form that a form ends at, following every match."""
    assert depth < 50
    outs = [o for o in (apply(r, form) for r in rules) if o is not None]
    if not outs: return [form]
    return [e for o in outs for e in ends(o, rules, depth + 1)]

def unfresh(n):   # compare rules apart from the fresh names of their own variable
    return re.sub(r"#\d+", "", show(n))

def passes(source, stored, limit):
    given, sizes = set(), []
    for _ in range(limit):
        rules = stored + [read(g) for g in sorted(given)]
        now = {unfresh(e) for f in source for e in ends(f, rules) if e[0] == "deduce"}
        sizes.append(len(now))
        if now == given: return sizes, "settles"
        given = now
    return sizes, "does not settle"

print()
print("rules given in each pass, (app/gen z) and (app/tick):   ", *passes([read("(app/gen z)"), read("(app/tick)")], [SUGAR, GEN], 7))
print("rules given in each pass, a (syntax ...) form and its use:", *passes(
    [read("(syntax (assert (?who :app/greeting ?text)) (source (app/greet ?who ?text)))"), read('(app/greet person:ada "Hello")')], [SUGAR], 7))
