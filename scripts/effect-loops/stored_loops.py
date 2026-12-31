#!/usr/bin/env python3
"""Which effects a store holds can wake themselves (#1923), by its stored rules.

    stored_loops.py DUMP…     each dump is one store
    stored_loops.py           the controls alone

A dump has one fact a line, `<relation> <entity> <value>`, with a rule's body as
`dialog.rule/source rule:… Bytes([1, 2, …])`, the numbers of its CBOR.

The test is that of `loops.py`: relations by name alone, without key, value,
entity or layer, so a loop can be named that isn't one. A command (a premise in
the layer `channel:` outside an `unless`) lets an effect fire again only where an
effect sends it. A keyed relation counts as every relation of its domain.
"""
import re, struct, sys
from collections import Counter, defaultdict

CHANNEL = {"entity:": "channel:"}


def decode(b):
    def read(i):
        major, a = b[i] >> 5, b[i] & 31
        i += 1
        raw = b""
        if a < 24: n = a
        elif a < 28:
            size = 1 << (a - 24)
            raw, i = b[i:i + size], i + size
            n = int.from_bytes(raw, "big")
        else: raise ValueError("a length that isn't said")
        if major == 0: return n, i
        if major == 1: return -1 - n, i
        if major == 2: return b[i:i + n], i + n
        if major == 3: return b[i:i + n].decode(), i + n
        if major == 4:
            out = []
            for _ in range(n):
                value, i = read(i)
                out.append(value)
            return out, i
        if major == 5:
            out = {}
            for _ in range(n):
                key, i = read(i)
                out[key if isinstance(key, str) else repr(key)], i = read(i)
            return out, i
        if major == 6: return read(i)
        if a in (25, 26, 27): return struct.unpack({25: ">e", 26: ">f", 27: ">d"}[a], raw)[0], i
        return {20: False, 21: True}.get(a), i
    return read(0)[0]


def bodies(path):
    for line in open(path):
        m = re.match(r"dialog\.rule/source (rule:\S+) Bytes\(\[(.*)\]\)", line)
        if m: yield m[1], decode(bytes(int(x) for x in m[2].split(",")))["rule"]


def name(the):
    if isinstance(the, dict):
        if "symbol:" in the: return the["symbol:"]
        if "keyed" in the: return the["domain"] + "/*"
        return None
    return the


class Rule:
    def __init__(self, entity, kind, reads=(), writes=(), needs=(), sends=()):
        self.entity, self.kind, self.unread = entity, kind, []
        self.reads, self.writes, self.needs, self.sends = map(set, (reads, writes, needs, sends))

    @classmethod
    def of(cls, entity, body):
        kind = "effect" if "induce" in body else "deduction" if "deduce" in body else "other"
        rule = cls(entity, kind, body.get("needs", []))
        rule.premises(body.get("when"), False)
        rule.premises(body.get("unless"), True)
        rule.heads(body.get("induce") or body.get("deduce"))
        rule.unread += [f"key {k}" for k in body if k not in ("when", "unless", "needs", "induce", "deduce")]
        return rule

    def premises(self, form, maybe):
        if isinstance(form, list):
            for f in form: self.premises(f, maybe)
        if not isinstance(form, dict): return
        if "where" in form and not isinstance(form.get("assert"), str):
            asks = form.get("assert") or {}
            fields = [f.get("the") for f in asks["with"].values()] if "with" in asks else [asks.get("the")]
            for the in map(name, fields):
                if not the: self.unread.append(str(form)[:200]); continue
                self.reads.add(the)
                if form["where"].get("in") == CHANNEL and not maybe: self.needs.add(the)
        for key, f in form.items():
            if key != "where": self.premises(f, maybe or key in ("unless", "or"))

    def heads(self, form):
        if isinstance(form, list):
            for f in form: self.heads(f)
        if not isinstance(form, dict): return
        if "the" in form:
            the = name(form["the"])
            if not the: self.unread.append(str(form)[:200])
            else:
                self.writes.add(the)
                if form.get("in") == CHANNEL: self.sends.add(the)
        for f in form.values(): self.heads(f)


def loops(rules):
    """The effects that can fire after the first round, and those that wake themselves."""
    domains = {the[:-2] for r in rules for the in r.reads | r.writes if the.endswith("/*")}
    wide = lambda all: all | {the.rsplit("/", 1)[0] + "/*" for the in all if the.rsplit("/", 1)[0] in domains}
    readers = defaultdict(set)
    for i, r in enumerate(rules):
        for the in wide(r.reads): readers[the].add(i)
    sent = set().union(*[r.sends for r in rules if r.kind == "effect"])
    later = [r.kind != "effect" or r.needs <= sent for r in rules]
    woken = []
    for i, r in enumerate(rules):
        if r.kind != "effect": continue
        seen, queue = set(), [i]
        while queue:
            for the in wide(rules[queue.pop()].writes):
                new = {j for j in readers[the] if later[j]} - seen
                seen |= new
                queue += new
        if i in seen: woken.append(r)
    return [r for r, l in zip(rules, later) if l and r.kind == "effect"], woken


def controls():
    e = lambda *a: Rule("made up", "effect", *a)
    cases = [
        ("wakes itself", 1, [e(["a/a", "a/b"], ["a/b"])]),
        ("two wake each other", 2, [e(["a/a"], ["a/b"]), e(["a/b"], ["a/a"])]),
        ("through a deduction", 1, [e(["a/c"], ["a/b"]), Rule("made up", "deduction", ["a/b"], ["a/c"])]),
        ("a command stops it", 0, [e(["c/go", "a/b"], ["a/b"], ["c/go"])]),
        ("it sends its own command", 1, [e(["c/go"], ["c/go"], ["c/go"], ["c/go"])]),
        ("keyed", 1, [e(["a/*"], ["a/b"])]),
    ]
    for said, want, rules in cases:
        found = len(loops(rules)[1])
        if found != want: raise SystemExit(f"control '{said}': {found}, not {want}")
    print("controls:", len(cases), "right")


def main(paths):
    controls()
    total = Counter()
    for path in paths:
        rules = [Rule.of(*body) for body in bodies(path)]
        later, woken = loops(rules)
        total += Counter(stores=1, rules=len(rules), effects=sum(r.kind == "effect" for r in rules),
                         later=len(later), woken=len(woken), unread=sum(len(r.unread) for r in rules))
        for r in woken: print(f"CAN WAKE ITSELF: {path} {r.entity}\n  reads {sorted(r.reads)}\n  writes {sorted(r.writes)}")
        for r in rules:
            for form in r.unread: print(f"UNREAD: {path} {r.entity} {form}")
    if paths:
        for key, said in [("stores", "stores"), ("rules", "rules"), ("effects", "effects"),
                          ("later", "effects that can fire after the first round"),
                          ("woken", "effects that can wake themselves"), ("unread", "UNREAD")]:
            print(f"{said}: {total[key]}")


if __name__ == "__main__": main(sys.argv[1:])
