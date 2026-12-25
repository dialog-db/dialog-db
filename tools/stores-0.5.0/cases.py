"""Writes cases.json: one case per construct a rule of 0.5 can hold. A case has
rules, the commits written after them, and the concepts to ask for."""
import json
CASES = {}
def v(name): return {"?": {"name": name}}
BLANK = {"?": {}}
def f(the, kind=None, **more):
    field = {"the": the}
    if kind: field["as"] = kind if isinstance(kind, (list, dict)) or kind.endswith(":") or ":" in kind else kind + ":"
    field.update(more); return field
def c(**fields): return {"with": {k.rstrip("_").replace("_", "-"): w for k, w in fields.items()}}
def p(concept, /, **where): return {"assert": concept, "where": {k.rstrip("_").replace("_", "-"): t for k, t in where.items()}}
def op(name, /, **where): return p(name, **where)
def ent(x): return {"entity:": x}
def T(x): return {"text:": x}
def N(x): return {"natural:": x}
def I(x): return {"integer:": x}
def F(x): return {"float:": x}
def B(x): return {"boolean:": x}
def E(x): return {"entity:": x}
def case(name, rules, steps, asks, **more):
    assert name not in CASES, name
    if not isinstance(rules, list): rules = [rules]
    if steps and not isinstance(steps[0], (list, dict)): steps = [steps]
    steps = [s if isinstance(s, dict) else {"assert": s} for s in steps]
    CASES[name] = {"rules": rules, "steps": steps, "ask": asks if isinstance(asks, list) else [asks], **more}
def derive(head, when, unless=None, reduce=None):
    rule = {"deduce": head, "when": when}
    if unless: rule["unless"] = unless
    if reduce: rule["reduce"] = reduce
    return rule
this = v("this")

# One read, and how many values a field reads.
NAME = f("user/name", "text")
people = [("user/name", "user:ann", T("Ann")), ("user/name", "user:bob", T("Bob")), ("user/age", "user:ann", N(41)),
          ("user/age", "user:bob", N(17)), ("user/tag", "user:ann", T("admin")), ("user/tag", "user:ann", T("staff")),
          ("user/tag", "user:bob", T("guest")), ("user/boss", "user:bob", E("user:ann")), ("user/nick", "user:ann", T("annie"))]
out = c(label=f("out/label", "text"))
case("one-field", derive(out, [p(c(name=NAME), this=this, name=v("label"))]), [people], out)
two = c(label=f("out/label", "text"), years=f("out/years", "natural"))
case("several-fields", derive(two, [p(c(name=NAME, age=f("user/age", "natural")), this=this, name=v("label"), age=v("years"))]), [people], two)
case("field-not-named", derive(out, [p(c(name=NAME, nick=f("user/nick", "text")), this=this, name=v("label"))]), [people], out)
case("field-blank", derive(out, [p(c(name=NAME, nick=f("user/nick", "text")), this=this, name=v("label"), nick=BLANK)]), [people], out)
case("only-this", derive(out, [p(c(nick=f("user/nick", "text")), this=this), p(c(name=NAME), this=this, name=v("label"))]), [people], out)
case("subject-blank", derive(c(any=f("out/any", "text", pick="all:")), [p(c(name=NAME), this=BLANK, name=v("any")), p(c(boss=f("user/boss", "entity")), this=this)]),
     [people], c(any=f("out/any", "text", pick="all:")))
case("subject-constant", derive(out, [p(c(name=NAME), this=ent("user:ann"), name=v("label")), p(c(boss=f("user/boss", "entity")), this=this)]), [people], out)
case("field-constant", derive(out, [p(c(tag=f("user/tag", "text", pick="all:")), this=this, tag=T("admin")), p(c(name=NAME), this=this, name=v("label"))]), [people], out)
case("one-variable-twice", derive(out, [p(c(name=NAME, nick=f("user/nick", "text")), this=this, name=v("label"), nick=v("label"))]),
     [people + [("user/nick", "user:bob", T("Bob"))]], out)
case("subject-as-value", derive(c(friend=f("out/friend", "entity", pick="all:")), [p(c(knows=f("user/knows", "entity", pick="all:")), this=v("friend"), knows=this)]),
     [[("user/knows", "user:ann", E("user:bob")), ("user/knows", "user:cat", E("user:bob"))]], c(friend=f("out/friend", "entity", pick="all:")))
case("join-of-two-entities", derive(out, [p(c(boss=f("user/boss", "entity")), this=this, boss=v("b")), p(c(name=NAME), this=v("b"), name=v("label"))]), [people], out)
case("untyped-field", derive(c(any=f("out/any", None)), [p(c(raw=f("raw/value", None)), this=this, raw=v("any"))]),
     [[("raw/value", "raw:1", T("one")), ("raw/value", "raw:2", N(2)), ("raw/value", "raw:3", E("raw:1")), ("raw/value", "raw:4", B(True))]], c(any=f("out/any", None)))

# Each type a field names, and a constant of each.
VALUES = {"text": [T("a"), T("b")], "natural": [N(1), N(2)], "integer": [I(-1), I(5)], "float": [F(1.5), F(-2.0)], "boolean": [B(True), B(False)],
          "entity": [E("x:1"), E("x:2")], "symbol": [{"symbol:": "app/one"}, {"symbol:": "app/two"}], "bytes": [{"bytes:": "00ff"}, {"bytes:": "01"}],
          "record": [{"record:": "a16161f5"}, {"record:": "a0"}], "number": [N(3), F(0.5)]}
ALL = [("raw/value", f"raw:{k}{i}", w) for k, ws in VALUES.items() for i, w in enumerate(ws)]
for kind, ws in VALUES.items():
    h = c(is_=f("out/is", kind)); h = {"with": {"is": f("out/is", kind)}}
    case(f"type-{kind}", derive(h, [p({"with": {"is": f("raw/value", kind)}}, this=this, is_=v("is"))]), [ALL], h)
    if kind in ("text", "natural", "integer", "float", "boolean", "entity", "symbol"):
        flag = c(kept=f("out/kept", kind))
        case(f"constant-{kind}", derive(flag, [p(c(raw=f("raw/value", kind)), this=this, raw=ws[0]), p(c(raw=f("raw/value", kind)), this=this, raw=v("kept"))]), [ALL], flag)
for kind in ("natural:8", "natural:32", "integer:16"):
    h = c(small=f("out/small", kind))
    case("width-" + kind.replace(":", "-"), derive(h, [p(c(raw=f("raw/value", kind)), this=this, raw=v("small"))]),
         [ALL + [("raw/value", "raw:big", N(70000)), ("raw/value", "raw:mid", N(300)), ("raw/value", "raw:low", I(-300))]], h)
h = c(state=f("out/state", ["case:active", "case:suspended"]))
case("listed-values", derive(h, [p(c(state=f("job/state", ["case:active", "case:suspended"])), this=this, state=v("state"))]),
     [[("job/state", "job:1", E("case:active")), ("job/state", "job:2", E("case:lost")), ("job/state", "job:3", E("case:suspended"))]], h)

# How a field picks among its candidates, in the body and in the head.
many = [[("job/size", "job:1", N(2))], [("job/size", "job:1", N(9))], [("job/size", "job:1", N(5)), ("job/size", "job:2", N(1))]]
def keep(steps): return [{"assert": s, "keep": True} for s in steps]
for pick in ("last:", "all:", "max:", "min:"):
    h = c(size=f("out/size", "natural", pick="all:"))
    case("body-pick-" + pick[:-1], derive(h, [p(c(size=f("job/size", "natural", pick=pick)), this=this, size=v("size"))]), keep(many), h)
    h = c(size=f("out/size", "natural", pick=pick))
    case("head-pick-" + pick[:-1], derive(h, [p(c(size=f("job/size", "natural", pick="all:")), this=this, size=v("size"))]), keep(many), h)
top = [T("high"), T("low")]
ranks = keep([[("job/rank", "job:1", T("low")), ("job/rank", "job:1", T("high")), ("job/rank", "job:2", T("low")), ("job/rank", "job:2", T("odd"))]])
h = c(rank=f("out/rank", "text", pick="all:"))
case("body-pick-top", derive(h, [p(c(rank=f("job/rank", top, pick="top:")), this=this, rank=v("rank"))]), ranks, h)
h = c(rank=f("out/rank", top, pick="top:"))
case("head-pick-top", derive(h, [p(c(rank=f("job/rank", "text", pick="all:")), this=this, rank=v("rank"))]), ranks, h)
h = c(size=f("out/size", "natural", cardinality="many"))
case("cardinality-many", derive(h, [p(c(size=f("job/size", "natural", cardinality="many")), this=this, size=v("size"))]), keep(many), h)
h = c(contact=f("out/contact", "text"))
case("chain", derive(h, [p(c(contact=f(["user/email", "user/phone"], "text")), this=this, contact=v("contact"))]),
     [[("user/email", "user:ann", T("ann@x")), ("user/phone", "user:ann", T("1")), ("user/phone", "user:bob", T("2"))]], h)
def keyed(domain, kind): return {"domain": domain, "keyed": kind}
for kind, items in (("sequence", {"N": "a", "V": "b"}), ("dictionary", {"one": "a", "two": "b"})):
    rel, facts = keyed("my.list", kind), [(f"my.list/{k}", "list:1", T(w)) for k, w in items.items()]
    items_of = f(rel, "text", pick="all:")
    h = c(item=f("out/item", "text", pick="all:"))
    case(f"keyed-{kind}", derive(h, [p(c(item=items_of), this=this, item={"the": BLANK, "is": v("item")})]), [facts], h)
    h = c(key=f("out/key", "text", pick="all:"))
    case(f"keyed-{kind}-key", derive(h, [p(c(item=items_of), this=this, item={"the": v("key"), "is": BLANK})]), [facts], h)
    h = c(item=f(keyed("my.out", kind), "text", pick="all:"))
    case(f"keyed-{kind}-head", derive(h, [p(c(item=items_of), this=this, item={"the": v("item/key"), "is": v("item")})]), [facts], h)
# Fields that may be absent.
h = {"with": {"label": f("out/label", "text"), "nick": f("out/nick", "text", optional=True)}}
src = {"with": {"name": NAME, "nick": f("user/nick", "text", optional=True)}}
case("optional", derive(h, [p(src, this=this, name=v("label"), nick=v("nick"))]), [people], h)
h2 = c(label=f("out/label", "text"), nick=f("out/nick", "text"))
case("coalesce-constant", derive(h2, [p(src, this=this, name=v("label"), nick=v("n")), op("coalesce", source=v("n"), fallback=T("none"), is_=v("nick"))]), [people], h2)
case("coalesce-variable", derive(h2, [p(src, this=this, name=v("label"), nick=v("n")), op("coalesce", source=v("n"), fallback=v("label"), is_=v("nick"))]), [people], h2)
case("optional-not-named", derive(out, [p(src, this=this, name=v("label"))]), [people], out)
case("optional-constant", derive(out, [p(src, this=this, name=v("label"), nick=T("annie"))]), [people], out)
case("optional-in-unless", derive(out, [p(c(name=NAME), this=this, name=v("label"))], [p(src, this=this, nick=T("annie"))]), [people], out)

# Negation.
known = p(c(name=NAME), this=this, name=v("label"))
nick, tag, boss = (c(nick=f("user/nick", "text")), c(tag=f("user/tag", "text", pick="all:")), c(boss=f("user/boss", "entity")))
case("unless", derive(out, [known], [p(nick, this=this)]), [people], out)
case("unless-constant", derive(out, [known], [p(tag, this=this, tag=T("admin"))]), [people], out)
case("unless-bound-variable", derive(out, [known], [p(nick, this=this, nick=v("label"))]), [people + [("user/nick", "user:bob", T("Bob"))]], out)
case("unless-subject-blank", derive(out, [known], [p(c(boss=f("user/boss", "entity")), this=BLANK, boss=this)]), [people], out)
case("unless-two", derive(out, [known], [p(nick, this=this), p(boss, this=this)]), [people + [("user/name", "user:cat", T("Cat"))]], out)
ROUTE = c(path=f("app.route/path", "text"), concept=f("app.route/concept", "entity"))
routes = [("page/path", "page:1", T("/a")), ("page/path", "page:2", T("/b")), ("page/path", "page:3", T("/c")), ("page/path", "page:4", T("/d")),
          ("app.route/path", "route:whole", T("/a")), ("app.route/concept", "route:whole", E("concept:x")),
          ("app.route/path", "route:path", T("/b")), ("app.route/concept", "route:concept", E("concept:x"))]
page = p(c(path=f("page/path", "text")), this=this, path=v("label"))
case("unless-several-fields", derive(out, [page], [p(ROUTE, path=v("label"))]), [routes], out)
case("unless-several-fields-named", derive(out, [page], [p(ROUTE, this=BLANK, path=v("label"), concept=ent("concept:x"))]), [routes], out)
case("unless-several-fields-subject", derive(out, [p(c(name=NAME), this=this, name=v("label"))], [p(c(age=f("user/age", "natural"), nick=f("user/nick", "text")), this=this)]),
     [people + [("user/nick", "user:cat", T("kit")), ("user/name", "user:cat", T("Cat"))]], out)
case("unless-equal", derive(out, [known], [op("==", this=v("label"), is_=T("Ann"))]), [people], out)
case("unless-less", derive(out, [known, p(c(age=f("user/age", "natural")), this=this, age=v("a"))], [op("<", of=v("a"), with_=N(18))]), [people], out)
case("unless-formula", derive(out, [known], [op("text/like", text=v("label"), pattern=T("A*"), is_=BLANK)]), [people], out)

# A field whose value conforms to a concept, and one whose target conforms in turn.
badge = c(badge=f("org/badge", "text"))
manager = c(badge=f("org/badge", "text"), manager=f("org/manager", "entity", conforms=badge))
deep = c(manager=f("org/manager", "entity", conforms=manager))
org = [("org/badge", "p:alice", T("A")), ("org/badge", "p:bob", T("B")), ("org/manager", "p:bob", E("p:alice")), ("org/badge", "p:mallory", T("M")),
       ("org/manager", "p:mallory", E("p:carol")), ("org/manager", "p:dan", E("p:bob")), ("org/manager", "p:eve", E("p:mallory")), ("org/manager", "p:fay", E("p:alice"))]
h = c(under=f("out/under", "entity"))
case("conforms", derive(h, [p(c(manager=f("org/manager", "entity", conforms=badge)), this=this, manager=v("under"))]), [org], h)
case("conforms-nested", derive(h, [p(deep, this=this, manager=v("under"))]), [org], h)
case("conforms-not-named", derive(c(badge=f("out/badge", "text")), [p(manager, this=this, badge=v("badge"))]), [org], c(badge=f("out/badge", "text")))
case("conforms-unless", derive(c(badge=f("out/badge", "text")), [p(badge, this=this, badge=v("badge"))], [p(c(manager=f("org/manager", "entity", conforms=badge)), this=this)]), [org], c(badge=f("out/badge", "text")))
h = c(under=f("out/under", "entity", conforms=badge))
case("conforms-head", derive(h, [p(c(manager=f("org/manager", "entity")), this=this, manager=v("under"))]), [org], [h, c(under=f("out/under", "entity"))])

# Constraints.
ages = p(c(age=f("user/age", "natural")), this=this, age=v("years")); h = c(years=f("out/years", "natural"))
for name, word in (("<", "less"), ("<=", "at-most"), (">", "greater"), (">=", "at-least")):
    case(f"compare-{word}", derive(h, [ages, op(name, of=v("years"), with_=N(41))]), [people + [("user/age", "user:cat", N(60))]], h)
case("compare-variables", derive(h, [ages, p(c(limit=f("user/limit", "natural")), this=this, limit=v("l")), op("<", of=v("years"), with_=v("l"))]),
     [people + [("user/limit", "user:ann", N(50)), ("user/limit", "user:bob", N(10))]], h)
case("compare-float", derive(c(w=f("out/w", "float")), [p(c(w=f("user/weight", "float")), this=this, w=v("w")), op(">=", of=v("w"), with_=F(1.5))]),
     [[("user/weight", "a:1", F(1.5)), ("user/weight", "a:2", F(1.0))]], c(w=f("out/w", "float")))
case("compare-text", derive(out, [known, op("<", of=v("label"), with_=T("B"))]), [people], out)
case("equal-constant", derive(out, [known, op("==", this=v("label"), is_=T("Ann"))]), [people], out)
case("equal-variables", derive(out, [p(boss, this=this, boss=v("b")), p(c(name=NAME), this=v("x"), name=v("label")), op("==", this=v("b"), is_=v("x"))]), [people], out)
case("equal-binds-constant", derive(c(kind=f("out/kind", "entity")), [p(c(name=NAME), this=this), op("==", this=v("kind"), is_=ent("kind:person"))]), [people], c(kind=f("out/kind", "entity")))
case("starts-with", derive(out, [known, op("starts-with", of=v("label"), prefix=T("A"))]), [people], out)
case("starts-with-entity", derive(h_ := c(boss=f("out/boss", "entity")), [p(boss, this=this, boss=v("boss")), op("starts-with", of=v("boss"), prefix=T("user:a"))]), [people + [("user/boss", "user:cat", E("user:bob"))]], h_)
any_ = c(any=f("out/any", None))
# 0.5 spells the type of a `type` premise in bits, and nothing else is read.
def bound(n): return {"encoded": [*[0] * 15, n], "inclusive": n == 2}
for word, kind in (("text", {"primitive": {"bits": 1}}), ("number", {"primitive": {"bits": 28}}), ("prefix", {"refined": [{"bits": 1}, {"prefix": "a"}]}),
                   ("interval", {"refined": [{"bits": 4}, {"interval": {"value_type": "natural:", "lower": bound(2), "upper": bound(3)}}]})):
    case(f"type-of-{word}", derive(any_, [p(c(raw=f("raw/value", None)), this=this, raw=v("any")), op("type", of=v("any"), is_=kind)]), [ALL], any_)
case("type-of-unless", derive(any_, [p(c(raw=f("raw/value", None)), this=this, raw=v("any"))], [op("type", of=v("any"), is_={"primitive": {"bits": 28}})]), [ALL], any_)

# Formulas: name, operands with the fact each reads, the output's type.
def formula(name, args, is_kind, facts, out_slot="is", label=None, blanks=()):
    when, where, body = [], {}, {}
    for slot, a in args.items():
        if isinstance(a, tuple): body[slot] = f("in/" + slot, a[0]); where[slot] = v("i-" + slot)
        else: where[slot] = a
    when.append({"assert": {"with": body}, "where": {"this": this, **{s: v("i-" + s) for s in body}}})
    where[out_slot] = v("result"); where.update({s: BLANK for s in blanks})
    head = c(result=f("out/result", is_kind))
    case("formula-" + (label or name.replace("/", "-")), derive(head, [*when, {"assert": name, "where": where}]), [[("in/" + s, e, w) for e, s, w in facts]], head)
nums = [("n:1", "of", N(7)), ("n:1", "with", N(2)), ("n:1", "times", N(3)), ("n:1", "by", N(2)), ("n:1", "subtract", N(9)), ("n:2", "of", N(4)), ("n:2", "by", N(0)), ("n:2", "with", N(1)), ("n:2", "times", N(0)), ("n:2", "subtract", N(1))]
for name, slot, kind in (("sum", "with", "natural"), ("difference", "subtract", "integer"), ("product", "times", "natural"), ("quotient", "by", "natural"), ("modulo", "by", "natural")):
    formula(f"math/{name}", {"of": ("natural",), slot: ("natural",)}, kind, nums)
    formula(f"math/{name}", {"of": ("natural",), slot: N(2)}, kind, nums, label=f"math-{name}-constant")
floats = [("n:1", "of", F(2.5)), ("n:1", "with", F(0.5)), ("n:2", "of", F(-2.5)), ("n:2", "with", F(1.0)), ("n:3", "of", F(3.7)), ("n:3", "with", F(1.0))]
formula("math/sum", {"of": ("float",), "with": ("float",)}, "float", floats, label="math-sum-float")
for name in ("floor", "round", "truncate"): formula(f"math/{name}", {"of": ("float",)}, "integer", floats)
texts = [("t:1", "of", T("Straße")), ("t:2", "of", T("abc")), ("t:1", "first", T("a")), ("t:1", "second", T("b")), ("t:1", "text", T("12")), ("t:2", "text", T("-3")), ("t:3", "text", T("1.5")), ("t:4", "text", T("x")), ("t:5", "text", T(""))]
formula("text/concatenate", {"first": ("text",), "second": ("text",)}, "text", texts)
formula("text/length", {"of": ("text",)}, "natural:32", texts)
formula("text/upper-case", {"of": ("text",)}, "text", texts); formula("text/lower-case", {"of": ("text",)}, "text", texts)
formula("text/like", {"text": ("text",), "pattern": T("*1*")}, "text", texts)
for name, kind in (("unsigned-integer", "natural"), ("signed-integer", "integer"), ("float", "float")): formula(f"{name}/parse", {"text": ("text",)}, kind, texts)
formula("text/from", {"value": ("number",)}, "text", [("v:1", "value", N(5)), ("v:2", "value", F(0.5)), ("v:3", "value", I(-5))])
bools = [("b:1", "left", B(True)), ("b:1", "right", B(False)), ("b:2", "left", B(True)), ("b:2", "right", B(True)), ("b:1", "value", B(True)), ("b:2", "value", B(False))]
for name in ("and", "or"): formula(f"boolean/{name}", {"left": ("boolean",), "right": ("boolean",)}, "boolean", bools)
formula("boolean/not", {"value": ("boolean",)}, "boolean", bools)
formula("dialog/position", {"member": ("entity",), "after": T("N"), "before": T("V")}, "text", [("m:1", "member", E("x:1")), ("m:2", "member", E("x:2"))])
formula("dialog/attribute-parts", {"of": ("symbol",)}, "text", [("s:1", "of", {"symbol:": "list/one"}), ("s:2", "of", {"symbol:": "a.b/c"})], out_slot="domain", blanks=("name",))
formula("dialog/position-parts", {"of": ("symbol",)}, "text", [("s:1", "of", {"symbol:": "list/N"}), ("s:2", "of", {"symbol:": "list/one"})], out_slot="position", blanks=("namespace",))
case("formula-chain", derive(c(n=f("out/n", "natural")), [ages, op("math/sum", of=v("years"), with_=N(1), is_=v("a")), op("math/product", of=v("a"), times=N(2), is_=v("n"))]), [people], c(n=f("out/n", "natural")))
case("formula-checks", derive(out, [known, op("text/upper-case", of=v("label"), is_=T("ANN"))]), [people], out)

# What the replica says of its own revisions and its tree.
meta = c(edition=f("out/edition", "natural", pick="all:"))
REV = c(raw=f("dialog.db/revision", "record"))
case("formula-revision", derive(meta, [p(REV, this=this, raw=v("r")), op("dialog/revision", of=v("r"), edition=v("edition"), this=BLANK, branch=BLANK, issuer=BLANK, authority=BLANK)]), [people, [("user/name", "user:cat", T("Cat"))]], meta)
case("formula-revision-parent", derive(c(parent=f("out/parent", "entity", pick="all:")), [p(REV, this=this, raw=v("r")), op("dialog/revision-parent", of=v("r"), parent=v("parent"), this=BLANK)]), [people, [("user/name", "user:cat", T("Cat"))]], c(parent=f("out/parent", "entity", pick="all:")))
case("formula-revision-slot", derive(c(slot=f("out/slot", "entity")), [p(c(at=f("in/at", "entity")), this=this, at=v("a")), op("dialog/revision-slot", of=v("a"), is_=v("slot"))]), [[("in/at", "s:1", E("revision:abc")), ("in/at", "s:2", E("x:1"))]], c(slot=f("out/slot", "entity")))
for name in ("key-part", "separator-part"):
    case(f"formula-{name}", derive(c(kind=f("out/kind", "text", pick="all:")), [p(c(key=f("in/key", "bytes")), this=this, key=v("k")), op(f"dialog/{name}", of=v("k"), kind=v("kind"), part=BLANK, at=BLANK, text=BLANK, bytes=BLANK)]), [[("in/key", "k:1", {"bytes:": "0061"}), ("in/key", "k:2", {"bytes:": ""})]], c(kind=f("out/kind", "text", pick="all:")))
ROOT = c(root=f("dialog.branch/tree", "entity"))
for name, slot, kind in (("node", "kind", "text"), ("span", "at", "natural"), ("entry", "at", "natural"), ("block", "bytes", "bytes"), ("value", "size", "natural")):
    case(f"tree-{name}", derive(c(got=f("out/got", kind, pick="all:")), [p(ROOT, this=this, root=v("root")), {"assert": f"tree/{name}", "where": {"of": v("root"), slot: v("got")}}]),
         [people], c(got=f("out/got", kind, pick="all:")), device=True)

# Folds.
staff = [("emp/dept", f"emp:{i}", E("dept:a" if i < 4 else "dept:b")) for i in range(1, 6)] + [("emp/pay", f"emp:{i}", N(n)) for i, n in ((1, 100), (2, 100), (3, 250), (4, 40), (5, 60))]
EMP = p(c(dept=f("emp/dept", "entity"), pay=f("emp/pay", "natural")), this=v("e"), dept=this, pay=v("pay"))
for fold, kind in (("count", "natural"), ("count-distinct", "natural"), ("sum", "natural"), ("min", "natural"), ("max", "natural"), ("avg", "float")):
    h = c(n=f("out/n", kind)); case(f"fold-{fold}", derive(h, [EMP], reduce={"n": {"apply": fold, "of": v("pay")}}), [staff], h)
h = c(n=f("out/n", "natural"), pay=f("out/pay", "natural"))
case("fold-beside-a-field", derive(h, [EMP], reduce={"n": {"apply": "count", "of": v("e")}}), [staff], h)

# Rules over rules.
EDGE, PATH = c(to=f("edge/to", "entity", pick="all:")), c(to=f("path/to", "entity", pick="all:"))
edges = [("edge/to", f"n:{a}", E(f"n:{b}")) for a, b in ((1, 2), (2, 3), (3, 1), (3, 4))]
case("recursion", [derive(PATH, [p(EDGE, this=this, to=v("to"))]), derive(PATH, [p(EDGE, this=this, to=v("m")), p(PATH, this=v("m"), to=v("to"))])], [edges], PATH)
case("two-rules-one-head", [derive(out, [p(nick, this=this, nick=v("label"))]), derive(out, [p(boss, this=this), known])], [people], out)
mid = c(label=f("mid/label", "text"))
case("rule-over-rule", [derive(mid, [known]), derive(out, [p(mid, this=this, label=v("label"))], [p(nick, this=this)])], [people], [mid, out])
case("unless-over-a-rule", [derive(mid, [known, p(nick, this=this)]), derive(out, [known], [p(mid, this=this)])], [people], out)
case("rule-beside-stored", derive(out, [known]), [people + [("out/label", "user:ann", T("stored")), ("out/label", "user:zed", T("Zed"))]], out)

# Inductive rules.
def induce(polarity, head, when, unless=None):
    rule = {polarity: head, "when": when}
    if unless: rule["unless"] = unless
    return rule
COUNT = c(count=f("counter/count", "natural"))
CMD = c(counter=f("cmd.increment/counter", "entity"))
bump = induce("assert!", COUNT, [p(CMD, counter=this), p(COUNT, this=this, count=v("prev")), op("math/sum", of=v("prev"), with_=N(1), is_=v("count"))])
case("induce-counter", bump, [[("counter/count", "counter:1", N(0))], {"dispatch": [("cmd.increment/counter", "cmd:1", E("counter:1"))]}, {"dispatch": [("cmd.increment/counter", "cmd:2", E("counter:1"))]}], COUNT)
case("induce-from-a-fact", induce("assert!", out, [known]), [people, [("user/name", "user:ann", T("Anna"))]], out)
# What a rule did once and a person then changed: an upgrade must not do it again.
case("induce-then-edited", induce("assert!", out, [known]), [people, [("out/label", "user:ann", T("Edited"))]], out, pushed=2)
case("induce-retract", induce("retract!", NICK := c(nick=f("user/nick", "text")), [p(c(gone=f("cmd.forget/user", "entity")), gone=this), p(NICK, this=this, nick=v("nick"))]),
     [people, {"dispatch": [("cmd.forget/user", "cmd:1", E("user:ann"))]}], NICK)
case("induce-unless", induce("assert!", out, [known], [p(nick, this=this)]), [people], out)
case("induce-unless-several-fields", induce("assert!", out, [page], [p(ROUTE, path=v("label"))]), [routes[4:], routes[:4]], out)
case("induce-several-fields", induce("assert!", two, [p(c(name=NAME, age=f("user/age", "natural")), this=this, name=v("label"), age=v("years"))]), [people], two)
case("induce-all", induce("assert!", c(seen=f("out/seen", "text", pick="all:")), [p(c(name=NAME), this=this, name=v("seen"))]), [people, [("user/name", "user:ann", T("Anna"))]], c(seen=f("out/seen", "text", pick="all:")))
case("induce-optional", induce("assert!", h2, [p(src, this=this, name=v("label"), nick=v("n")), op("coalesce", source=v("n"), fallback=T("none"), is_=v("nick"))]), [people], h2)
case("induce-conforms", induce("assert!", c(under=f("out/under", "entity")), [p(c(manager=f("org/manager", "entity", conforms=badge)), this=this, manager=v("under"))]), [org], c(under=f("out/under", "entity")))
case("induce-reads-a-rule", [derive(mid, [known]), induce("assert!", out, [p(mid, this=this, label=v("label"))])], [people], out)
h = c(item=f(keyed("my.out", "sequence"), "text", pick="all:"))
case("induce-keyed", induce("assert!", h, [p(c(item=f(keyed("my.list", "sequence"), "text", pick="all:")), this=this, item={"the": v("item/key"), "is": v("item")})]), [[("my.list/N", "list:1", T("a"))], [("my.list/V", "list:1", T("b"))]], h)
case("induce-position", induce("assert!", h, [p(c(list_=f("item/list", "entity"), text=f("item/text", "text")), this=v("i"), **{"list": this, "text": v("item")}), op("dialog/position", member=v("i"), after=T(""), before=T(""), is_=v("item/key"))]),
     [[("item/list", "i:1", E("list:1")), ("item/text", "i:1", T("one")), ("item/list", "i:2", E("list:1")), ("item/text", "i:2", T("two"))]], h)

# Layers.
def at(where): return {"in": where}
STATE = c(count=f("counter/count", "natural", **at("session:state")))
case("layer-session", induce("assert!", STATE, [p(CMD, counter=this), p(c(start=f("counter/start", "natural")), this=this, start=v("s")), op("math/sum", of=v("s"), with_=N(1), is_=v("count"))]),
     [[("counter/start", "counter:1", N(4))], {"dispatch": [("cmd.increment/counter", "cmd:1", E("counter:1"))]}], [STATE, COUNT], layers={"session:state": "session"}, stack=True)
case("layer-read", derive(out, [p(c(name=f("user/name", "text", **at("session:state"))), this=this, name=v("label"))]),
     [people, {"assert": [("user/name", "user:ann", T("Draft"))], "at": "session:state"}], out, layers={"session:state": "session"}, stack=True)
case("layer-variable", derive(c(at=f("out/at", "entity", pick="all:")), [p(c(name=f("user/name", "text", pick="all:", **at(v("at")))), this=this, at=v("at"))]),
     [people, {"assert": [("user/name", "user:ann", T("Draft"))], "at": "session:state"}], c(at=f("out/at", "entity", pick="all:")), layers={"session:state": "session"}, stack=True)
EFFECT = c(asked=f("cmd.follow/asked", "entity", **at("control:")))
case("layer-control", [induce("assert!", EFFECT, [p(CMD, counter=v("asked"), this=this)]), induce("assert!", c(done=f("out/done", "entity")), [p(EFFECT, this=v("c"), asked=this), op("==", this=v("done"), is_=v("c"))])],
     [people, {"dispatch": [("cmd.increment/counter", "cmd:1", E("counter:1"))]}], c(done=f("out/done", "entity")), stack=True)

PLAIN, DRAFT = c(name=NAME), c(name=f("user/name", "text", **at("session:state")))
session = dict(layers={"session:state": "session"}, stack=True)
drafts = [people, {"assert": [("user/name", "user:ann", T("Draft"))], "at": "session:state"}]
# 0.5 leaves the layer out of a rule's identity: these two share an entity.
case("two-bodies-one-entity", [derive(out, [p(PLAIN, this=this, name=v("label"))]), derive(out, [p(DRAFT, this=this, name=v("label"))])], drafts, out, **session)
case("two-bodies-inductive", [induce("assert!", c(done=f("out/done", "entity", pick="all:", **at(l))), [p(CMD, counter=this, this=v("done"))]) for l in ("session:state", "memory:")],
     [people, {"dispatch": [("cmd.increment/counter", "cmd:1", E("counter:1"))]}], [c(done=f("out/done", "entity", pick="all:", **at(l))) for l in ("session:state", "memory:")], **session)
case("layer-unless", derive(out, [p(PLAIN, this=this, name=v("label"))], [p(DRAFT, this=this)]), drafts, out, **session)
lay = c(manager=f("org/manager", "entity", conforms=c(badge=f("org/badge", "text", **at("session:state")))))
case("layer-in-conforms", derive(c(under=f("out/under", "entity")), [p(lay, this=this, manager=v("under"))]), [org, {"assert": [("org/badge", "p:carol", T("C"))], "at": "session:state"}], c(under=f("out/under", "entity")), **session)
SEEN = c(seen=f("out/seen", "entity", pick="all:"))
anywhere_ = p(c(counter=f("cmd.increment/counter", "entity", **at(v("at")))), counter=this, at=v("seen"))
ping = [people, {"dispatch": [("cmd.increment/counter", "cmd:1", E("counter:1"))]}]
for word, extra in (("bound", []), ("equal-control", [op("==", this=v("seen"), is_=ent("control:"))]), ("at-least-control", [op(">=", of=v("seen"), with_=ent("control:"))]),
                    ("less-than-control", [op("<", of=v("seen"), with_=ent("control:"))]), ("prefixed", [op("starts-with", of=v("seen"), prefix=T("control:"))])):
    case(f"layer-{word}", induce("assert!", SEEN, [anywhere_, *extra]), ping, SEEN, stack=True)
case("layer-control-named", induce("assert!", c(done=f("out/done", "entity", **at("control:mail"))), [p(CMD, counter=this, this=v("done"))]), ping, c(done=f("out/done", "entity", **at("control:mail"))), layers={"control:mail": "channel"}, stack=True)
case("transient-concept", [induce("assert!", EFFECT0 := c(asked=f("cmd.follow/asked", "entity")), [p(CMD, counter=v("asked"), this=this)]), induce("assert!", c(done=f("out/done", "entity")), [p(EFFECT0, this=v("done"), asked=this)])],
     ping, [c(done=f("out/done", "entity")), EFFECT0], transient=[EFFECT0])
case("described", {"description": "What a user is called.", **derive({"description": "A label.", "with": {"label": {**f("out/label", "text"), "description": "The label."}}}, [known])}, [people], out)
if __name__ == "__main__":
    import sys
    json.dump(CASES, open(sys.argv[1], "w"), indent=1, ensure_ascii=False); print(len(CASES), "cases")
