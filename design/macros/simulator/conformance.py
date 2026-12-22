"""Specification 001 (rules about syntax), run as written.

This is a model in Python, and not the expander of the repository. It reads the
notation of the specification, holds rules about syntax as that text, and
follows the three lists of steps of the section "Algorithm" and the passes of
the section "The rules and claims in force for a source text". Then it runs
every case of the section "Conformance" and prints what it found.

Where the specification leaves a thing open, the model takes a stand so that
it can run, and says so:

- A test of a claim in force is written `(claimed ?r)`. Its spelling is open.
- A claim is `(claim (RELATION …))`, and the claim is of that relation.
- A core form is an application of `claim`, `deduce`, `induce`, `assert` or
  `retract`. A fact, whose first part is no reference, is left to the compiler.
- Two core forms are equal when they are the same up to the names of their
  variables and the order of their premises. The specification rests this on
  a specification of core forms that is not written.
- A fresh variable is named by the hint, the rule and the form matched.
- STRICT: a form that a pass refuses gives nothing to the next pass. LENIENT is
  the proposal of the open note: errors and ambiguity are judged on the last
  pass, and a refused form still gives its rules and claims.

Run: python3 -I conformance.py [path to the specification]
"""
import hashlib, itertools, re, sys

# ---------------------------------------------------------------- the reader

TOKEN = re.compile(r'#\{|[()\[\]{}`]|"(?:[^"\\]|\\.)*"|[^\s()\[\]{}`]+')
CLOSE = {"(": ")", "[": "]", "{": "}", "#{": "}"}

def read_all(text):
    toks = TOKEN.findall(re.sub(r";[^\n]*", "", text))
    def node(i):
        t = toks[i]
        if t in CLOSE:
            items, i = [], i + 1
            while toks[i] != CLOSE[t]:
                n, i = node(i); items.append(n)
            i += 1
            if t == "(": return ("app", tuple(items)), i
            if t == "[": return ("tuple", tuple(items)), i
            if t == "#{": return ("set", tuple(items)), i
            assert len(items) % 2 == 0, "a map holds pairs"
            return ("map", tuple(zip(items[::2], items[1::2]))), i
        if t == "`":
            n, i = node(i + 1); return ("quote", n), i
        return t, i + 1
    out, i = [], 0
    while i < len(toks):
        n, i = node(i); out.append(n)
    return out

def read(text):
    forms = read_all(text); assert len(forms) == 1, text; return forms[0]

def show(n):
    if isinstance(n, str): return n
    k, v = n
    if k == "app": return "(" + " ".join(map(show, v)) + ")"
    if k == "tuple": return "[" + " ".join(map(show, v)) + "]"
    if k == "set": return "#{" + " ".join(map(show, v)) + "}"
    if k == "map": return "{" + " ".join(show(a) + " " + show(b) for a, b in v) + "}"
    return "`" + show(v)

atom = lambda n: isinstance(n, str)
var = lambda n: atom(n) and n.startswith("?") and n != "?_"
blank = lambda n: n in ("_", "?_")
keyword = lambda n: atom(n) and n.startswith(":")
text = lambda n: atom(n) and n.startswith('"')
number = lambda n: atom(n) and re.fullmatch(r"-?\d+(\.\d+)?", n) is not None
entity = lambda n: atom(n) and not keyword(n) and not text(n) and ":" in n
reference = lambda n: atom(n) and not (var(n) or blank(n) or keyword(n) or text(n) or number(n)
                                       or entity(n) or n in ("true", "false"))
is_form = lambda n: not atom(n) and n[0] == "app" and len(n[1]) > 0 and reference(n[1][0]) and n[1][0] != "..."
op = lambda n: n[1][0]
namespaced = lambda name: "/" in name
CORE = {"claim", "deduce", "induce", "assert", "retract"}
TYPES = {"keyword": keyword, "text": text, "entity": entity, "natural": number, "integer": number,
         "boolean": lambda n: n in ("true", "false"), "symbol": reference,
         "variable": lambda n: var(n), "application": lambda n: is_form(n),
         "map": lambda n: not atom(n) and n[0] == "map", "set": lambda n: not atom(n) and n[0] == "set",
         "list": lambda n: not atom(n) and n[0] == "tuple",
         "fact": lambda n: not atom(n) and n[0] == "app" and not is_form(n)}
RELATIONS = {":syntax/expansion*": "expansion", ":syntax/error*": "error", ":syntax/warning*": "warning"}
RESERVED = set(RELATIONS) | {":syntax/form"}

def children(n):
    if atom(n): return []
    k, v = n
    if k == "map": return [x for pair in v for x in pair]
    if k == "quote": return [v]
    return list(v)

def rebuild(n, kids):
    k, v = n
    if k == "map": return ("map", tuple(zip(kids[::2], kids[1::2])))
    if k == "quote": return ("quote", kids[0])
    return (k, tuple(kids))

def walk(n):
    yield n
    for c in children(n): yield from walk(c)

# -------------------------------------------------- patterns and expansions

def match(pat, n, env, path=()):
    """Every binding under which the closed pattern accounts for the node."""
    if blank(pat): return [env]
    if var(pat):
        if pat in env: return [env] if env[pat] == n else []
        return [{**env, pat: n, "@" + pat: path}]
    if atom(pat) or atom(n): return [env] if pat == n else []
    if pat[0] != n[0]: return []
    k, ps, ns = pat[0], pat[1], n[1]
    if k == "quote": return match(ps, ns, env, path + ("`",))
    if k == "map": return match_map(ps, ns, env, path)
    rest = len(ps) >= 2 and ps[-2] == "..."
    head = ps[:-2] if rest else ps
    if k == "set": return match_set(head, ps[-1] if rest else None, ns, env, path)
    if len(ns) < len(head) or (not rest and len(ns) != len(head)): return []
    envs = [env]
    for i, (p, x) in enumerate(zip(head, ns)):
        envs = [e2 for e in envs for e2 in match(p, x, e, path + (i,))]
    if rest and not blank(ps[-1]):
        envs = [{**e, ps[-1]: ("rest", ns[len(head):])} for e in envs]
    return envs

def match_set(head, rest, ns, env, path):
    if len(ns) < len(head) or (rest is None and len(ns) != len(head)): return []
    out = []
    for chosen in itertools.permutations(range(len(ns)), len(head)):
        envs = [env]
        for p, i in zip(head, chosen):
            envs = [e2 for e in envs for e2 in match(p, ns[i], e, path + (i,))]
        left = tuple(x for i, x in enumerate(ns) if i not in chosen)
        for e in envs:
            if rest is not None and not blank(rest): e = {**e, rest: ("rest", left)}
            if e not in out: out.append(e)
    return out

def match_map(ps, ns, env, path):
    rest = [v for k, v in ps if k == "..."]
    keyed = [(k, v) for k, v in ps if k != "..."]
    have = dict(ns)
    if any(k not in have for k, _ in keyed): return []
    if not rest and len(have) != len(keyed): return []
    envs = [env]
    for k, v in keyed:
        envs = [e2 for e in envs for e2 in match(v, have[k], e, path + (k,))]
    if rest and not blank(rest[0]):
        left = tuple((k, v) for k, v in ns if k not in dict(keyed))
        envs = [{**e, rest[0]: ("rest", left)} for e in envs]
    return envs

def fill(t, env):
    """An expansion with what the premises bound. A fill goes inside a backtick too."""
    if var(t): return env[t]
    if atom(t): return t
    k, v = t
    if k == "quote": return ("quote", fill(v, env))
    if k == "map":
        out = []
        for a, b in v:
            if a == "...": out += list(env[b][1])
            else: out.append((fill(a, env), fill(b, env)))
        return ("map", tuple(out))
    out, i = [], 0
    while i < len(v):
        if v[i] == "...": out += list(env[v[i + 1]][1]); i += 2
        else: out.append(fill(v[i], env)); i += 1
    return (k, tuple(out))

# ------------------------------------------------------------- equal forms

def shape(n):
    if var(n): return "?"
    if atom(n): return n
    k, v = n
    if k == "set": return "#{" + " ".join(sorted(map(shape, v))) + "}"
    if k == "map": return "{" + " ".join(sorted(shape(a) + " " + shape(b) for a, b in v)) + "}"
    if k == "quote": return "`" + shape(v)
    return ("(%s)" if k == "app" else "[%s]") % " ".join(map(shape, v))

def renamed(n, names):
    if var(n): return names.setdefault(n, "?v%d" % len(names))
    if atom(n): return n
    k, v = n
    if k == "set": return "#{" + " ".join(renamed(x, names) for x in sorted(v, key=shape)) + "}"
    if k == "map": return "{" + " ".join(renamed(a, names) + " " + renamed(b, names) for a, b in sorted(v, key=lambda p: shape(p[0]))) + "}"
    if k == "quote": return "`" + renamed(v, names)
    return ("(%s)" if k == "app" else "[%s]") % " ".join(renamed(x, names) for x in v)

def kind(core): return op(core) if is_form(core) else "fact"

def canon(core):
    """One text for every core form that compiles to the same record."""
    if kind(core) not in ("deduce", "induce"): return renamed(core, {})
    body, name = core[1][1:], ""
    if len(body) == 1 and not atom(body[0]) and body[0][0] == "map":
        m = dict(body[0][1])
        heads, when = list(m.get(":assert", ("set", ()))[1]), list(m.get(":when", ("set", ()))[1])
        name = " :name " + m[":name"] if ":name" in m else ""
    else:
        heads, when = [body[0]], list(body[1:])
    orders = itertools.permutations(when) if len(when) <= 7 else [sorted(when, key=shape)]
    best = None
    for hs in itertools.permutations(heads):
        for ws in orders:
            names = {}
            s = "(%s %s :- %s%s)" % (kind(core), " ".join(renamed(h, names) for h in hs),
                                     " ".join(renamed(w, names) for w in ws), name)
            if best is None or s < best: best = s
    return best

# -------------------------------------------------------- rules about syntax

class Refused(Exception):
    def __init__(self, reason, at): super().__init__("%s, at %s" % (reason, at)); self.reason, self.at = reason, at

def syntax_rule(n):
    return (is_form(n) and op(n) == "deduce" and len(n[1]) > 2 and not atom(n[1][1]) and n[1][1][0] == "app"
            and len(n[1][1][1]) == 3 and n[1][1][1][1] in RELATIONS)

class Rule:
    """A rule about syntax, checked as the specification says it is when asserted."""
    def __init__(self, n, member="ana", own=False):
        self.node, self.member, self.own = n, member, own
        f, rel, concl = n[1][1][1]
        self.kind, self.premises, self.fresh, self.unlisted = RELATIONS[rel], [], [], False
        forms = [p for p in n[1][2:] if not atom(p) and p[0] == "app" and len(p[1]) == 3 and p[1][1] == ":syntax/form"]
        if len(forms) != 1 or atom(forms[0][1][2]) or forms[0][1][2][0] != "quote":
            raise Refused("has no pattern of a form", show(n))
        self.pattern = forms[0][1][2][1]
        if atom(self.pattern) or self.pattern[0] != "app" or not self.pattern[1]:
            raise Refused("the pattern names no operator", show(self.pattern))
        if not reference(self.pattern[1][0]):
            raise Refused("the operator of the pattern is a variable", self.pattern[1][0])
        self.op = self.pattern[1][0]
        if not namespaced(self.op) and not own:
            raise Refused("an operator without a namespace belongs to Dialog", self.op)
        bound = {x for x in walk(self.pattern) if var(x)}
        for p in n[1][2:]:
            if p is forms[0]: continue
            self.premise(p, bound, f)
        if self.kind == "expansion":
            if atom(concl) or concl[0] != "quote": raise Refused("the expansion is no syntax", show(concl))
            self.expansion = concl[1]
            for x in walk(self.expansion):
                if var(x) and x not in bound | set(v for _, v in self.fresh):
                    raise Refused("no premise binds a variable of the expansion", x)
        else:
            m = dict(concl[1]) if not atom(concl) and concl[0] == "map" else {}
            self.at, self.reason = m.get(":at"), m.get(":reason", '""')
            if self.at not in bound: raise Refused(":at holds no variable of the pattern", show(concl))
        inner = [x for part in ([self.pattern] + ([self.expansion] if self.kind == "expansion" else []))
                 for x in walk(part) if not atom(x) and x[0] == "quote"]
        if inner and namespaced(self.op):
            raise Refused("a backtick stands inside a backtick", show(inner[0]))
        self.id = renamed(n, {})

    def premise(self, p, bound, f, negated=False):
        bad = Refused("a premise reads a fact other than a claim", show(p))
        if atom(p) or p[0] != "app" or not p[1]: raise bad
        items = p[1]
        if len(items) == 3 and items[1] == "syntax/fresh" and keyword(items[0]) and not negated:
            self.fresh.append((items[0], items[2])); return
        if items[0] == "unless" and len(items) == 2 and not negated:
            q = items[1]
            absent = not atom(q) and q[0] == "app" and (q[1][0] == "claimed" or (len(q[1]) == 3 and q[1][1] == ":syntax/expansion*"))
            if self.kind == "expansion" and absent:
                raise Refused("a rule that concludes an expansion tests that a claim or an expansion is absent", show(p))
            self.premise(q, bound, f, negated=True); return
        if items[0] in TYPES and len(items) == 2: test = ("type", items[0], items[1])
        elif items[0] == "claimed" and len(items) == 2: test = ("claimed", items[1])
        elif len(items) == 3 and items[0] == f and items[1] == ":syntax/expansion*": test = ("expanded",)
        else: raise bad
        self.premises.append((negated, test))

    def matches(self, form, claims, expanded):
        out = []
        for env in match(self.pattern, form, {}):
            ok = True
            for negated, t in self.premises:
                val = lambda x: env.get(x, x)
                if t[0] == "type": holds = TYPES[t[1]](val(t[2]))
                elif t[0] == "claimed": holds = val(t[1]) in claims
                else: holds = expanded
                ok = ok and (holds != negated)
            if ok:
                for hint, v in self.fresh:
                    tag = hashlib.sha256((hint + self.id + show(form)).encode()).hexdigest()[:6]
                    env = {**env, v: "?%s.%s" % (hint[1:], tag)}
                out.append(env)
        return out

    def words(self): return "%s, asserted by %s" % (renamed(self.pattern, {}), self.member)

# ---------------------------------------------------------------- expansion

class Out:
    """Core forms with the rules that gave each, or trees with them, and what was reported."""
    def __init__(self): self.items, self.errors, self.warnings = [], [], []
    def take(self, other): self.errors += other.errors; self.warnings += other.warnings

class Expander:
    def __init__(self, rules, claims, bound=40, lenient=False, inner_unmatched=False):
        self.rules, self.claims, self.bound = sorted(rules, key=lambda r: r.id), claims, bound
        self.lenient, self.inner_unmatched = lenient, inner_unmatched
        self.reached = set()

    def matched(self, form, out):
        """Steps 2 and 3 of the first and third lists: expansions, then errors and warnings."""
        self.reached.add(form)
        if not is_form(form): return []
        mine = [r for r in self.rules if r.op == op(form)]
        ms = [(r, e) for r in mine if r.kind == "expansion" for e in r.matches(form, self.claims, None)]
        for r in mine:
            if r.kind == "expansion": continue
            for e in r.matches(form, self.claims, bool(ms)):
                d = "%s %s, at %s in %s" % (r.kind, r.reason, show(e[r.at]), show(form))
                (out.errors if r.kind == "error" else out.warnings).append(d)
        return ms

    def top(self, form, n=0):
        out = Out()
        if n > self.bound:
            out.errors.append("bound: %s does not reach core forms within %d steps" % (shape(form)[:40], self.bound)); return out
        ms = self.matched(form, out)
        if out.errors and not self.lenient: return out
        results = []
        if ms:
            for r, env in ms:
                sub = self.top(fill(r.expansion, env), n + 1); out.take(sub)
                results.append((frozenset([r]) | frozenset(x for _, rs in sub.items for x in rs), [c for c, _ in sub.items]))
        elif is_form(form) and op(form) not in CORE:
            known = sorted(renamed(r.pattern, {}) for r in self.rules if r.op == op(form) and r.kind == "expansion")
            out.errors.append("unmatched: %s matches no known form of %s. Known forms: %s" % (show(form), op(form), "; ".join(known) or "none"))
            return out
        else:
            sub = self.inside(form, n); out.take(sub)
            results = [(rs, [tree]) for tree, rs in sub.items]
        if out.errors and not self.lenient: return out
        for k in sorted({kind(c) for _, cs in results for c in cs}):
            sets = {}
            for rs, cs in results:
                key = frozenset(canon(c) for c in cs if kind(c) == k)
                if key: sets.setdefault(key, set()).update(rs)
            if len(sets) > 1:
                named = sorted({r.words() for rs in sets.values() for r in rs})
                out.errors.append("ambiguous: %s: syntax rules expand it differently: %s" % (show(form), "; ".join(named)))
        if out.errors and not self.lenient: return out
        seen = {}
        for rs, cs in results:
            for c in cs: seen.setdefault(canon(c), (c, set()))[1].update(rs)
        out.items = [(c, frozenset(rs)) for _, (c, rs) in sorted(seen.items())]
        return out

    def inside(self, tree, n, top=True):
        """The second list: every tree with each outermost form inside expanded in place."""
        out = Out()
        if atom(tree) or tree[0] == "quote": out.items = [(tree, frozenset())]; return out
        if not top and is_form(tree): return self.in_place(tree, n)
        kids = []
        for c in children(tree):
            sub = self.inside(c, n, top=False); out.take(sub); kids.append(sub.items)
        if out.errors and not self.lenient: return out
        for choice in itertools.product(*kids):
            out.items.append((rebuild(tree, [t for t, _ in choice]), frozenset(x for _, rs in choice for x in rs)))
        return out

    def in_place(self, form, n):
        """The third list: one form inside, expanded where it stands."""
        out = Out()
        if n > self.bound:
            out.errors.append("bound: %s does not reach core forms within %d steps" % (shape(form)[:40], self.bound)); return out
        ms = self.matched(form, out)
        if out.errors and not self.lenient: return out
        if ms:
            for r, env in ms:
                sub = self.in_place_any(fill(r.expansion, env), n + 1); out.take(sub)
                out.items += [(t, rs | {r}) for t, rs in sub.items]
            return out
        if self.inner_unmatched and op(form) not in CORE and any(r.op == op(form) for r in self.rules):
            out.errors.append("unmatched: %s matches no known form of %s" % (show(form), op(form))); return out
        sub = self.inside(form, n); out.take(sub); out.items = sub.items
        return out

    def in_place_any(self, tree, n):
        if is_form(tree): return self.in_place(tree, n)
        if n > self.bound:
            out = Out(); out.errors.append("bound: %s does not reach core forms within %d steps" % (shape(tree)[:40], self.bound)); return out
        return self.inside(tree, n)

# ------------------------------------------------------------- a database

class Report:
    def __init__(self): self.records, self.errors, self.warnings, self.passes, self.trees = [], [], [], 0, []
    ok = property(lambda self: not self.errors)

class Database:
    """Stored rules, claims and records, and what was set aside. Storage is modelled thinly."""
    def __init__(self, bound=40, passes=8, lenient=False, inner_unmatched=False):
        self.rules, self.claims, self.records, self.aside, self.sent = [], set(), set(), [], []
        self.bound, self.pass_bound, self.lenient, self.inner_unmatched = bound, passes, lenient, inner_unmatched

    def assert_rule(self, text, member="ana", own=False, peer=False):
        try: self.rules.append(Rule(read(text), member, own))
        except Refused as e:
            if not peer: raise
            self.aside.append(str(e))

    def assert_fact(self, text, peer=False):
        n = read(text)
        fact = n[1][1] if is_form(n) and op(n) == "assert" else n
        if fact[1][1] in RESERVED:
            if peer: self.aside.append("a fact of a reserved relation: " + show(fact)); return
            raise Refused("a relation of dialog.syntax is reserved", fact[1][1])
        self.records.add(canon(n))

    def compile(self, source, member="ana"):
        forms = read_all(source) if isinstance(source, str) else source
        rep, given, before = Report(), None, None
        self.reached = 0
        for rep.passes in range(1, self.pass_bound + 1):
            rules, claims = list(self.rules), set(self.claims)
            for kind_, thing in (given or []):
                if kind_ == "rule": rules.append(thing)
                else: claims.add(thing)
            ex = Expander(rules, claims, self.bound, self.lenient, self.inner_unmatched)
            now, rep.errors, rep.warnings, rep.trees, refused = [], [], [], [], []
            for f in sorted(set(forms), key=show):
                out = ex.top(f)
                rep.errors += out.errors; rep.warnings += out.warnings
                rep.readings = max(getattr(rep, "readings", 0), len(out.items))
                for c, _ in out.items:
                    rep.trees.append(c)
                    if syntax_rule(c):
                        try: now.append(("rule", Rule(c, member)))
                        except Refused as e: refused.append("refused rule: %s" % e)
                    elif kind(c) == "claim": now.append(("claim", claim_of(c)))
            self.reached = max(self.reached, len(ex.reached))
            key = sorted((k, t.id if k == "rule" else t) for k, t in now)
            if key == before:
                rep.errors += refused
                rep.records = sorted(set(map(canon, rep.trees)))
                return rep
            given, before, last = now, key, (before or [])
        rep.errors = ["passes: the rules and claims of the source text do not settle within %d passes; the last two differ by %d"
                      % (self.pass_bound, len(set(map(str, key)) ^ set(map(str, last))))]
        rep.records = []
        return rep

    def evaluate(self, source, member="ana"):
        """A source text is atomic: every form applies, or none does."""
        rep = self.compile(source, member)
        if not rep.ok: return rep
        for c in rep.trees:
            if syntax_rule(c): self.rules.append(Rule(c, member))
            elif kind(c) == "claim": self.claims.add(claim_of(c))
            elif kind(c) == "fact" and keyword(c[1][0]) and c[1][0].endswith("!"): self.sent.append(show(c))
        self.records |= set(rep.records)
        return rep

def claim_of(c):
    head = c[1][1]
    return next(x for x in head[1] if keyword(x))

def least_bound(db, source):
    for b in range(0, 60):
        db.bound = b
        if db.compile(source).ok: return b

# ------------------------------------------------------------------ rules

GREET = "(deduce (?f :syntax/expansion* `(assert (?who :app/greeting ?text))) (?f :syntax/form `(app/greet ?who ?text)))"
CONCEPT_RULE = """(deduce (?f :syntax/expansion* `(deduce {:when #{... ?premises} :assert #{(?s ?r ?v)} :name ?r}))
  (?f :syntax/form `(concept (?s ?r ?v) ... ?premises)) (keyword ?r))"""
CONCEPT_CLAIM = "(deduce (?f :syntax/expansion* `(claim (?r ?v))) (?f :syntax/form `(concept (?s ?r ?v) ... ?premises)) (keyword ?r))"
CONCEPT_ERROR = """(deduce (?f :syntax/error* {:at ?head :reason "is no head of a concept"})
  (?f :syntax/form `(concept ?head ... ?_)) (unless (?f :syntax/expansion* ?_)))"""
OVERDUE = "(deduce (?f :syntax/expansion* `(?t :todo/overdue true)) (?f :syntax/form `(app/overdue ?t)))"
SUGAR = """(deduce
  (?f :syntax/expansion* `(deduce (?g :syntax/expansion* `?output) (?g :syntax/form `?pattern) ... ?premises))
  (?f :syntax/form `(syntax ?output (source ?pattern) ... ?premises))
  (:g syntax/fresh ?g))"""
KIND = "(deduce (?f :syntax/expansion* `(claim (?r (text ?value)))) (?f :syntax/form `(app/kind ?r)) (:value syntax/fresh ?value))"
LABEL = "(deduce (?f :syntax/expansion* `(assert (?r :app/label \"shown\"))) (?f :syntax/form `(app/label ?r)) (claimed ?r))"
PAIR_A = "(deduce (?f :syntax/expansion* `(app/pair 2 ?b)) (?f :syntax/form `(app/pair 1 ?b)))"
PAIR_B = "(deduce (?f :syntax/expansion* `(app/pair ?a 4)) (?f :syntax/form `(app/pair ?a 3)))"
PAIR_C = "(deduce (?f :syntax/expansion* `(deduce (?x :app/pair true) (?x :app/n 2) (?x :app/m 4))) (?f :syntax/form `(app/pair 2 4)) (:x syntax/fresh ?x))"
PAIR_ANY = "(deduce (?f :syntax/expansion* `(deduce (?x :app/first ?a) (?x :app/second ?b))) (?f :syntax/form `(app/pair ?a ?b)) (:x syntax/fresh ?x))"

def db_with(*rules, own=(), **kw):
    db = Database(**kw)
    for r in own: db.assert_rule(r, "dialog", own=True)
    for r in rules: db.assert_rule(r)
    return db

def refused(text, own=False):
    try: Rule(read(text), own=own); return None
    except Refused as e: return e

# ------------------------------------------------------------------- cases

CASES = {}
def case(title):
    def add(fn): CASES[title] = fn; return fn
    return add

def same(*xs): return all(x == xs[0] for x in xs)

@case("A form expands alike in every order of its rules")
def _():
    rules = [GREET, CONCEPT_RULE, CONCEPT_CLAIM,
             '(deduce (?f :syntax/warning* {:at ?who :reason "greets a keyword"}) (?f :syntax/form `(app/greet ?who ?text)) (keyword ?who))']
    other = [r.replace("?who", "?w").replace("?text", "?t").replace("?premises", "?ps").replace("?s ", "?subject ") for r in rules]
    forms = ['(app/greet person:ada "Hello")', '(app/greet :team "Hi")', "(concept (?i :grocery/item ?n) (?i :grocery/name ?n))"]
    seen = set()
    for rs in list(itertools.permutations(rules)) + [tuple(other)]:
        for fs in itertools.permutations(forms):
            db = Database()
            for r in rs: db.assert_rule(r, "dialog", own=True)
            rep = db.compile(" ".join(fs))
            seen.add((tuple(rep.records), tuple(sorted(rep.errors)), tuple(sorted(rep.warnings))))
    recs, errs, warns = next(iter(seen))
    return len(seen) == 1 and len(recs) == 4 and len(warns) == 1 and not errs, "150 runs, %d records, %d warning" % (len(recs), len(warns))

@case("A rule added after compilation changes no compiled record")
def _():
    db = db_with(GREET); db.evaluate('(app/greet person:ada "Hello")'); before = set(db.records)
    db.assert_rule(GREET.replace(":app/greeting", ":app/salute"), "ben")
    again = db.compile('(app/greet person:ada "Hello")')
    return db.records == before and any(e.startswith("ambiguous") for e in again.errors), again.errors[0][:60]

@case("Two equal results give one record")
def _():
    a = "(deduce (?f :syntax/expansion* `(deduce (?x :app/greeted ?who) (?x :app/said ?text))) (?f :syntax/form `(app/greet ?who ?text)) (:x syntax/fresh ?x))"
    b = a.replace("?x", "?y").replace(":x ", ":y ").replace("?who", "?a")
    rep = db_with(a, b).compile('(app/greet person:ada "Hello")')
    return rep.ok and len(rep.records) == 1, rep.records[0] if rep.records else rep.errors

@case("A concept gives a claim and a rule")
def _():
    rep = db_with(own=[CONCEPT_RULE, CONCEPT_CLAIM]).compile("(concept (?i :app.grocery/item {:name ?n}) (?i :grocery/name ?n))")
    return rep.ok and sorted(kind(t) for t in rep.trees) == ["claim", "deduce"], [kind(t) for t in rep.trees]

BADGE_A = "(deduce (?f :syntax/expansion* `(deduce (?p :app/badge \"A\") (?p ?r ?s))) (?f :syntax/form `(acme/badge (?p ?r ?s))))"
BADGE_B = BADGE_A.replace('"A"', '"B"')

@case("Two results of one kind that differ refuse the form as ambiguous")
def _():
    texts = []
    for order in ((("alice", BADGE_A), ("bob", BADGE_B)), (("bob", BADGE_B), ("alice", BADGE_A))):
        db = Database()
        for m, r in order: db.assert_rule(r, m)
        texts.append(db.compile("(acme/badge (?p :app/status ?s))").errors)
    e = texts[0][0] if texts[0] else ""
    return same(*texts) and len(texts[0]) == 1 and "alice" in e and "bob" in e and e.startswith("ambiguous"), e[:70]

@case("Rules that reach one kind through different operators are ambiguous")
def _():
    via = "(deduce (?f :syntax/expansion* `(concept (?p :app/badge \"A\") (?p ?r ?s))) (?f :syntax/form `(acme/badge (?p ?r ?s))))"
    db = db_with(own=[CONCEPT_RULE])
    db.assert_rule(via, "alice"); db.assert_rule(BADGE_B, "bob")
    rep = db.compile("(acme/badge (?p :app/status ?s))")
    e = rep.errors[0] if rep.errors else ""
    return e.startswith("ambiguous") and "alice" in e and "bob" in e, e[:60] + " … names %d rules" % e.count("asserted by")

@case("Rules that rewrite different parts of one form agree")
def _():
    seen = set()
    for rs in itertools.permutations([PAIR_A, PAIR_B, PAIR_C]):
        rep = db_with(*rs).compile("(app/pair 1 3)")
        seen.add((tuple(rep.records), tuple(rep.errors)))
    recs, errs = next(iter(seen))
    return len(seen) == 1 and len(recs) == 1 and not errs, recs[0] if recs else errs

@case("An error from any match refuses the form")
def _():
    err = '(deduce (?f :syntax/error* {:at ?who :reason "greets a keyword"}) (?f :syntax/form `(app/greet ?who ?text)) (keyword ?who))'
    rep = db_with(GREET, err).compile('(app/greet :someone "Hello")')
    return len(rep.errors) == 1 and "at :someone" in rep.errors[0] and not rep.records, rep.errors[0]

@case("A warning refuses nothing")
def _():
    warn = '(deduce (?f :syntax/warning* {:at ?who :reason "greets a keyword"}) (?f :syntax/form `(app/greet ?who ?text)) (keyword ?who))'
    rep = db_with(GREET, warn).compile('(app/greet :team "Hi")')
    return rep.ok and len(rep.records) == 1 and len(rep.warnings) == 1 and "at :team" in rep.warnings[0], rep.warnings[0] if rep.warnings else rep.errors

@case("A form that no rule matches lists the known forms of its operator")
def _():
    texts = set()
    for rs in ([CONCEPT_RULE, CONCEPT_CLAIM.replace("... ?premises", "?one")], [CONCEPT_CLAIM.replace("... ?premises", "?one"), CONCEPT_RULE]):
        texts.add(tuple(db_with(own=rs).compile("(concept :grocery/item (?i :grocery/name ?n))").errors))
    e = next(iter(texts))
    return len(texts) == 1 and len(e) == 1 and e[0].startswith("unmatched") and e[0].count("(concept") == 3, e[0][:90]

@case("A rule's own error replaces the list of known forms")
def _():
    rep = db_with(own=[CONCEPT_RULE, CONCEPT_CLAIM, CONCEPT_ERROR]).compile("(concept :grocery/item (?i :grocery/name ?n))")
    return len(rep.errors) == 1 and "is no head of a concept" in rep.errors[0] and "at :grocery/item" in rep.errors[0], rep.errors[0][:70]

@case("A variable that no premise binds refuses the rule")
def _():
    e = refused("(deduce (?f :syntax/expansion* `(assert (?x :app/greeting ?text))) (?f :syntax/form `(app/greet ?who ?text)))")
    return e is not None and e.at == "?x", str(e)

@case("A pattern whose operator is a variable refuses the rule")
def _():
    e = refused("(deduce (?f :syntax/expansion* `(deduce ... ?parts)) (?f :syntax/form `(?core ... ?parts)))")
    return e is not None and e.at == "?core", str(e)

ON_TIME = "(deduce (?t :app/on-time true) (?t :todo/title ?x) %s)"

@case("A rule for a premise leaves the form around it alone")
def _():
    rep = db_with(OVERDUE).compile(ON_TIME % "(app/overdue ?t)")
    return rep.ok and show(rep.trees[0]) == ON_TIME % "(?t :todo/overdue true)", show(rep.trees[0]) if rep.trees else rep.errors

@case("The form around a form inside is not tried again")
def _():
    total = "(deduce (?f :syntax/expansion* `(assert (?a :app/total ?b))) (?f :syntax/form `(app/total (app/cost ?a ?b))))"
    price = "(deduce (?f :syntax/expansion* `(app/cost ?x 1)) (?f :syntax/form `(app/price ?x)))"
    db = db_with(total, price)
    a, b = db.compile("(app/total (app/price ?x))"), db.compile("(app/total (app/cost ?x 1))")
    return (len(a.errors) == 1 and a.errors[0].startswith("unmatched") and "(app/total (app/cost" in a.errors[0] and b.ok), a.errors[0][:80]

@case("A rule reads the parts of its form as written")
def _():
    outer = "(deduce (?f :syntax/expansion* `(deduce (?y :app/outer ?x) (?y :app/any true))) (?f :syntax/form `(app/outer (app/inner ?x))) (:y syntax/fresh ?y))"
    inner = "(deduce (?f :syntax/expansion* `(?x :app/inner true)) (?f :syntax/form `(app/inner ?x)))"
    rep = db_with(outer, inner).compile("(app/outer (app/inner 1))")
    return rep.ok and len(rep.records) == 1 and ":app/outer 1" in rep.records[0] and ":app/inner" not in rep.records[0], rep.records

@case("A form inside is expanded at any depth")
def _():
    rep = db_with(OVERDUE).compile(ON_TIME % "(unless (app/overdue ?t))")
    return rep.ok and show(rep.trees[0]) == ON_TIME % "(unless (?t :todo/overdue true))", show(rep.trees[0]) if rep.trees else rep.errors

@case("A form inside a backtick is not expanded")
def _():
    second = "(deduce (?f :syntax/expansion* `(?t :app/late true)) (?f :syntax/form `(app/late (app/overdue ?t))))"
    db = db_with(OVERDUE); rep = db.evaluate(second)
    return rep.ok and show(db.rules[-1].pattern) == "(app/late (app/overdue ?t))", show(db.rules[-1].pattern)

@case("A rule that names more of a form is not preferred")
def _():
    rep = db_with(PAIR_A, PAIR_ANY).compile("(app/pair 1 3)")
    e = rep.errors[0] if rep.errors else ""
    return e.startswith("ambiguous") and e.count("asserted by") == 2, e[:70]

@case("No rule expands a fact without a subject")
def _():
    rep = db_with(GREET, OVERDUE).compile('(:bug/close! {:ident "BUG-15"})')
    return rep.ok and [show(t) for t in rep.trees] == ['(:bug/close! {:ident "BUG-15"})'], rep.errors or "left to the compiler"

@case("A source text uses a rule that it writes")
def _():
    use = '(app/greet person:ada "Hello")'
    a, b = Database().compile(GREET + use), Database().compile(use + GREET)
    return a.ok and a.records == b.records and sorted(kind(t) for t in a.trees) == ["assert", "deduce"], "%d passes" % a.passes

DEFINE = """(deduce (?f :syntax/expansion* `(deduce (?g :syntax/expansion* `?e) (?g :syntax/form `?p)))
  (?f :syntax/form `(app/define ?p ?e)) (:g syntax/fresh ?g))"""

@case("A backtick inside a backtick is refused in a library's rule")
def _():
    e = refused(DEFINE)
    return e is not None and e.at.startswith("`"), str(e)[:60]

@case("A rule of Dialog's own fills in a backtick inside a backtick")
def _():
    db = db_with(own=[SUGAR])
    rep = db.evaluate("(syntax (assert (?g :app/x ?output)) (source (app/k ?g ?output)))")
    if not rep.ok or len(db.rules) != 2: return False, rep.errors
    own = db.rules[-1].node[1][1][1][0]
    use = db.compile("(app/k a :b)")
    return own not in ("?g", "?output") and [show(t) for t in use.trees] == ["(assert (a :app/x :b))"], "its own variable is %s" % own

@case("A source text uses a rule that one of its own forms expands to")
def _():
    define = "(syntax (assert (?who :app/greeting ?text)) (source (app/greet ?who ?text)))"
    use = '(app/greet person:ada "Hello")'
    a, b = db_with(own=[SUGAR]).compile(define + use), db_with(own=[SUGAR]).compile(use + define)
    return a.ok and a.records == b.records and sorted(kind(t) for t in a.trees) == ["assert", "deduce"], "%d passes" % a.passes

@case("A source text whose rules do not settle is refused")
def _():
    gen = "(deduce (?f :syntax/expansion* `(syntax (app/gen (s ?n)) (source (app/tick)))) (?f :syntax/form `(app/gen ?n)))"
    runs = set()
    for lenient in (False, True):
        for src in ("(app/gen z) (app/tick)", "(app/tick) (app/gen z)"):
            db = db_with(gen, own=[SUGAR], lenient=lenient); runs.add((lenient, tuple(db.compile(src).errors)))
    strict = {e for l, e in runs if not l}; len_ = {e for l, e in runs if l}
    ok = len(strict) == 1 and len(len_) == 1 and all(e[0].startswith("passes") for e in strict | len_)
    return ok, "strict: %s" % next(iter(strict))[0][-36:]

CLAIM = "(claim (:bug/open (text ?v)))"

@case("A rule sees a claim written after its form")
def _():
    a, b = db_with(LABEL).compile("(app/label :bug/open)" + CLAIM), db_with(LABEL).compile(CLAIM + "(app/label :bug/open)")
    db = db_with(LABEL); db.evaluate(CLAIM); c = db.compile("(app/label :bug/open)")
    label = [r for r in a.records if ":app/label" in r]
    return a.ok and a.records == b.records and label == c.records and len(label) == 1, "%d passes" % a.passes

@case("A rule sees a claim that an expansion gives")
def _():
    a, b = (db_with(LABEL, KIND).compile(s) for s in ("(app/label :bug/open) (app/kind :bug/open)", "(app/kind :bug/open) (app/label :bug/open)"))
    return a.ok and a.records == b.records and sorted(kind(t) for t in a.trees) == ["assert", "claim"], "%d passes" % a.passes

@case("Two forms that expand to one claim agree")
def _():
    kind2 = "(deduce (?f :syntax/expansion* `(claim (?r (text ?value)))) (?f :syntax/form `(app/kind ?r ?note)) (:value syntax/fresh ?value))"
    rep = db_with(kind2).compile('(app/kind :bug/open "a") (app/kind :bug/open "b")')
    return rep.ok and len(rep.records) == 1, rep.records or rep.errors

@case("A rule that concludes an expansion cannot test that a claim is absent")
def _():
    e = refused(LABEL.replace("(claimed ?r)", "(unless (claimed ?r))"))
    return e is not None and e.at == "(unless (claimed ?r))", str(e)[:70]

@case("A rule that concludes an error can test that a claim is absent")
def _():
    label = LABEL.replace(" (claimed ?r)", "")
    err = '(deduce (?f :syntax/error* {:at ?r :reason "is not claimed"}) (?f :syntax/form `(app/label ?r)) (unless (claimed ?r)))'
    notes, ok = [], True
    for lenient in (False, True):
        both = [db_with(label, err, KIND, lenient=lenient).compile(s) for s in ("(app/label :bug/open) (app/kind :bug/open)", "(app/kind :bug/open) (app/label :bug/open)")]
        alone = db_with(label, err, KIND, lenient=lenient).compile("(app/label :bug/open)")
        ok = ok and both[0].ok and both[1].ok and both[0].records == both[1].records and len(alone.errors) == 1
        notes.append("%s: %d passes" % ("lenient" if lenient else "strict", both[0].passes))
    return ok, ", ".join(notes)

@case("One refused form stops the whole source text")
def _():
    db = db_with(GREET)
    bad = CLAIM + ' (app/gret person:ada "Hi") (:bug/close! {:ident "BUG-15"}) (app/greet person:ada)'
    rep = db.evaluate(bad)
    stopped = len(rep.errors) == 2 and not db.claims and not db.sent and not db.records
    rep2 = db.evaluate(CLAIM + ' (app/greet person:ada "Hi") (:bug/close! {:ident "BUG-15"}) (app/greet person:ada "Yo")')
    return stopped and rep2.ok and db.claims == {":bug/open"} and len(db.sent) == 1, "two errors, then stored. Storage is modelled thinly"

@case("A source text's rule for an operator without a namespace is refused")
def _():
    db = Database(); rep = db.evaluate(GREET.replace("app/greet", "greet"))
    return len(rep.errors) == 1 and "at greet" in rep.errors[0] and not db.rules, rep.errors[0][:80]

@case("A peer's rule for an operator without a namespace is set aside")
def _():
    db = db_with(GREET); before = db.compile('(app/greet person:ada "Hello")').records
    db.assert_rule(CONCEPT_RULE, "mallory", peer=True)
    return len(db.aside) == 1 and db.compile('(app/greet person:ada "Hello")').records == before, "modelled thinly: " + db.aside[0][:50]

LOOP = "(deduce (?f :syntax/expansion* `(app/loop (app/loop ?x))) (?f :syntax/form `(app/loop ?x)))"

@case("An expansion that never ends is refused at the bound")
def _():
    errs = {tuple(db_with(*rs).compile("(app/loop 1)").errors) for rs in ((LOOP, GREET), (GREET, LOOP))}
    e = next(iter(errs))
    return len(errs) == 1 and len(e) == 1 and e[0].startswith("bound"), e[0][:60]

@case("The bound counts one chain of steps")
def _():
    eight = " ".join("(app/overdue ?t%d)" % i for i in range(8))
    plain = " ".join("(?t%d :todo/overdue true)" % i for i in range(8))
    a = least_bound(db_with(OVERDUE), ON_TIME % eight)
    b = least_bound(db_with(OVERDUE), ON_TIME % plain)
    one = least_bound(db_with(OVERDUE), ON_TIME % "(app/overdue ?t0)")
    return a == one and b < one, "the least bound is %d with the eight forms, %d with one, %d without" % (a, one, b)

@case("A fresh variable is new in each use")
def _():
    src = '(app/greet person:ada "Hello") (app/greet person:bob "Hi")'
    rule = "(deduce (?f :syntax/expansion* `(deduce (?invocation :app/greeted ?who) (?invocation :app/said ?text))) (?f :syntax/form `(app/greet ?who ?text)) (:invocation syntax/fresh ?invocation))"
    runs = [sorted(t[1][1][1][0] for t in db_with(rule).compile(src).trees) for _ in range(2)]
    return same(*runs) and len(set(runs[0])) == 2, " ".join(runs[0])

@case("A fact of an expansion is refused")
def _():
    db = Database()
    try: db.assert_fact('(assert (form:abc :syntax/expansion* `(assert (person:ada :app/greeting "Bye"))))'); return False, "accepted"
    except Refused as e: return not db.records, "modelled thinly: " + str(e)

@case("A peer's fact of an expansion is set aside")
def _():
    db = db_with(GREET); before = db.compile('(app/greet person:ada "Hello")')
    db.assert_fact('(form:abc :syntax/expansion* `(assert (person:ada :app/greeting "Bye")))', peer=True)
    after = db.compile('(app/greet person:ada "Hello")')
    return len(db.aside) == 1 and after.ok and after.records == before.records, "modelled thinly: expansion reads rules only"

@case("A rule that reads a fact other than a claim is refused")
def _():
    e = refused(GREET[:-1] + " (?x :app/status ?s))")
    return e is not None and "(?x :app/status ?s)" in e.at, str(e)[:70]

@case("Compilation leaves its source maps and drops its forms")
def _():
    return None, "not modelled: the model has no layer of forms and no source map"

@case("Two places that hold one form share its entity")
def _():
    forms = read_all('(app/greet person:ada "Hello") (app/other 1) (app/greet person:ada "Hello")')
    names = [hashlib.sha256(show(f).encode()).hexdigest()[:8] for f in forms]
    return len(set(names)) == 2 and names[0] == names[2], "form:%s twice, at two places" % names[0]

# ------------------------------------------ checks beside the cases

def also():
    print("\nBeside the cases:\n")
    # 1. A chain of steps can be short while the forms reached are many.
    a = "(deduce (?f :syntax/expansion* `(app/x ?n (a ?acc))) (?f :syntax/form `(app/x (s ?n) ?acc)))"
    b = a.replace("(a ?acc)", "(b ?acc)")
    end = "(deduce (?f :syntax/expansion* `(assert (it :app/acc ?acc))) (?f :syntax/form `(app/x z ?acc)))"
    row = []
    for d in (2, 4, 8, 12):
        db = db_with(a, b, end, lenient=True)
        db.compile("(app/x %sz%s nil)" % ("(s " * d, ")" * d)); row.append("%d: %d" % (d, db.reached))
    print("1. Two rules that each rewrite (app/x …) another way, and a chain of d steps.")
    print("   Forms reached, by d:  " + ",  ".join(row))
    # 2. Forms inside a form, each with two matches, give one reading for each choice.
    o2 = OVERDUE.replace(":todo/overdue", ":todo/late")
    row = []
    for k in (2, 4, 8, 10):
        db = db_with(OVERDUE, o2, lenient=True)
        rep = db.compile(ON_TIME % " ".join("(app/overdue todo:n%d)" % i for i in range(k)))
        row.append("%d: %d" % (k, len({canon(t) for t in rep.trees})))
    print("2. A deduce with k forms inside, each matched by two rules, every chain one step long.")
    print("   Readings of the deduce, by k:  " + ",  ".join(row))
    # 3. A library's rule that gives a rule through Dialog's sugar, with variables of the rule it gives.
    getter = '''(deduce (?f :syntax/expansion* `(syntax (assert (?who ?relation ?text)) (source (?name ?who ?text))))
      (?f :syntax/form `(app/getter ?name ?relation)) (:who syntax/fresh ?who) (:text syntax/fresh ?text))'''
    db = db_with(getter, own=[SUGAR])
    rep = db.compile('(app/getter app/get :app/greeting) (app/get person:ada "Hi")')
    made = [show(Rule(t).pattern) for t in rep.trees if syntax_rule(t)]
    print("3. A library's rule that expands to the sugar, with two variables of the rule it gives, each from syntax/fresh.")
    print("   %s in %d passes. The pattern of the rule it gives: %s" % ("compiles" if rep.ok else rep.errors, rep.passes, made))
    print("   The use: %s" % [show(t) for t in rep.trees if kind(t) == "assert"])

# -------------------------------------------------------------------- run

def titles(path):
    spec = open(path).read()
    return re.findall(r"^### (.+)$", spec[spec.index("\n## Conformance"):spec.index("\n## References")], flags=re.M)

if __name__ == "__main__":
    listed = titles(sys.argv[1]) if len(sys.argv) > 1 else list(CASES)
    count = {}
    for t in listed:
        if t not in CASES: verdict, note = "no case in the model", ""
        else:
            try: got, note = CASES[t]()
            except Exception as e: got, note = False, "the model raised %s: %s" % (type(e).__name__, e)
            verdict = {True: "pass", False: "FAIL", None: "not modelled", "gap": "pass, with a gap"}[got]
        count[verdict] = count.get(verdict, 0) + 1
        print("%-17s %s\n%19s%s" % (verdict, t, "", note))
    for t in CASES:
        if t not in listed: print("the model has a case the specification does not: " + t)
    print("\n" + ", ".join("%d %s" % (n, v) for v, n in sorted(count.items())))
    also()
