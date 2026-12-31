#!/usr/bin/env python3
"""Which effects of a notation library can wake themselves (#1923).

    loops.py FILE.clj…        all files are read as one library

An effect writes when what it reads comes to hold. It can wake itself where what
it writes leads, through deductions, views and other effects, to something it
reads. Relations are compared by the attribute they name (`:the`), not the word
used, and without key, value, entity or layer, so a loop can be named that isn't
one, but none is missed for those. A command is there for one round only
(`transaction/induce.rs`), so an effect that asks for one fires again only where
the loop sends that command again. A form whose relation is a variable, or a word
this doesn't know, is listed under UNREAD: look at each by hand.
"""
import re, sys
from collections import defaultdict

TOKEN = re.compile(r'''\s+|;[^\n]*|,|(?P<s>"(?:\\.|[^"\\])*")|(?P<o>\#\{|[(\[{])|(?P<c>[)\]}])|(?P<q>['`~])|(?P<a>[^\s()\[\]{}",;]+)''')

def parse(text, name):
    stack, at = [[]], 0
    while at < len(text):
        m = TOKEN.match(text, at)
        if not m: raise SystemExit(f"{name}: can't read at {text[at:at+40]!r}")
        at = m.end()
        if m['s'] is not None: stack[-1].append(('str', m['s']))
        elif m['a']: stack[-1].append(m['a'])
        elif m['o']: stack.append([m['o']])
        elif m['c']:
            done = stack.pop(); stack[-1].append(done)
    if len(stack) != 1: raise SystemExit(f"{name}: a form isn't closed")
    return stack[0]

show = lambda f: f if isinstance(f, str) else f[1] if isinstance(f, tuple) else f[0] + ' '.join(map(show, f[1:])) + {'(': ')', '[': ']'}.get(f[0], '}')
is_list = lambda f, *heads: isinstance(f, list) and f[0] == '(' and len(f) > 1 and f[1] in heads
word = lambda f: isinstance(f, str) and f.startswith(':') and len(f) > 1

RELATION = re.compile(r'^:([^\s*!@]+)([!@]*)\*?$')
BUILTIN = {'math-sum','math-difference','math-product','math-quotient','math-modulo','coalesce','count','identical',
           'text-length','text-concat','text-lower-case','text-upper-case','boolean-not','boolean-and','boolean-or'}

class Library:
    def __init__(self):
        self.the, self.rules, self.unread, self.needs = {}, [], [], []
    def rel(self, name):
        m = RELATION.match(name)
        base = m[1] if m else name.lstrip(':')
        return self.the.get(base, base)
    def pairs(self, form, out, where):
        """The relations of a premise or a conclusion, `(e :r v :r2 v2 :in l)` or `(:r! {…})`."""
        items = form[1:]
        if not items: return
        head = items[0]
        if word(head) and len(items) <= 2 and (len(items) == 1 or isinstance(items[1], list)) and head != ':channel':
            out.add(self.rel(head)); return                      # a command sent
        at, found = 1, False
        while at < len(items):
            f = items[at]
            if word(f) and f == ':in': at += 2; continue
            if word(f): out.add(self.rel(f)); found = True; at += 2; continue
            if isinstance(f, str) and f in ('claim','claim/one','claim/many','claim-one','claim-many'):
                the = self.claimed(items[at+1] if at+1 < len(items) else None)
                if the: out.add(the)
                else: self.unread.append((where, show(form)))
                return
            at += 1
        if not found:
            if not any(isinstance(x, str) and (x in BUILTIN or re.match(r'^(=|<|>|<=|>=|!=|text|integer|natural|float|boolean|entity|symbol|keyword|bytes|text-.*|math-.*|tree-.*|key-part|separator-part|collection-.*|entity-from|boolean-.*|float-.*|.*from.*|format.*|.*->.*)$', x)) for x in items):
                self.unread.append((where, show(form)))
    def claimed(self, record):
        if not isinstance(record, list): return None
        for k, v in zip(record[1:], record[2:]):
            if k == ':the' and isinstance(v, str) and not v.startswith('?'): return v.lstrip(':')
        return None
    def premise(self, form, reads, where):
        if not isinstance(form, list): return
        if is_list(form, 'unless', 'or', 'and', 'when'):
            for f in form[2:]: self.premise(f, reads, where)
        elif form[0] in ('#{', '['):
            for f in form[1:]: self.premise(f, reads, where)
        elif form[0] == '(': self.pairs(form, reads, where)
    def commands(self, form, positive=True):
        """The commands `form` holds for, as `the` of each `:name!` outside an `unless`."""
        found = set()
        if not isinstance(form, list) or is_list(form, 'unless', 'or'): return found
        for f in form[1:]:
            if word(f) and RELATION.match(f) and '!' in RELATION.match(f)[2]: found.add(self.rel(f))
            elif isinstance(f, list) and form[0] != '{': found |= self.commands(f)
        return found
    def concept(self, form):
        for f in range(2, len(form) - 1):
            if form[f] == ':the': self.the[form[2].lstrip(':').rstrip('*!')] = form[f+1].lstrip(':')
    def rule(self, form, name):
        where = f"{name}: {show(form)[:140]}"
        if is_list(form, 'induce', 'deduce') and len(form) == 3:
            r, w, kind = set(), set(), 'effect' if form[1] == 'induce' else 'deduction'
            rec = form[2]
            for k, v in zip(rec[1::2], rec[2::2]):
                if k in (':when', ':unless'): self.premise(v, r, where)
                elif k in (':assert', ':retract'):
                    for f in v[1:]: self.pairs(f, w, where)
            self.rules.append((kind, where, r, w))
            self.needs.append(set().union(*[self.commands(v) for k, v in zip(rec[1::2], rec[2::2]) if k == ':when'] or [set()])); return
        reads, writes, kind = set(), set(), None
        for f in form[2:]:
            if is_list(f, 'deduce'):
                kind = kind or 'deduction'
                for g in f[2:]: self.pairs(g, writes, where)
            elif is_list(f, 'assert', 'retract'):
                kind = 'effect'
                for g in f[2:]: self.pairs(g, writes, where)
            elif is_list(f, 'send', 'dispatch') or (isinstance(f, list) and f[0]=='(' and len(f) in (2,3) and word(f[1]) and f[1].endswith('!')):
                kind = 'effect'; self.pairs(f, writes, where)
            else: self.premise(f, reads, where)
        self.rules.append((kind or 'none', where, reads, writes))
        self.needs.append(set().union(*[self.commands(f) for f in form[2:] if not (is_list(f, 'deduce', 'assert', 'retract') or (isinstance(f, list) and len(f) > 1 and word(f[1])))] or [set()]))
    def view(self, form, name):
        where, items = f"{name}: {show(form)[:140]}", form[2:]
        writes, reads = set(), set()
        if items and isinstance(items[0], list): self.pairs(items[0], writes, where)
        for f in items[1:]: self.premise(f, reads, where)
        self.rules.append(('view', where, reads, writes)); self.needs.append(set())

def main(files):
    lib, forms = Library(), []
    for name in files:
        for f in parse(open(name).read(), name): forms.append((name.split('/')[-1], f))
    kinds = defaultdict(int)
    for _, f in forms:
        if isinstance(f, list): kinds[show(f[1]) if len(f) > 1 else ''] += 1
        if is_list(f, 'concept'): lib.concept(f)
    for name, f in forms:
        if is_list(f, 'rule', 'induce', 'deduce'): lib.rule(f, name)
        elif isinstance(f, list) and len(f) > 2 and isinstance(f[1], str) and f[1].startswith('view'): lib.view(f, name)
    print("forms:", dict(kinds))
    count = defaultdict(int)
    for k, *_ in lib.rules: count[k] += 1
    print("rules:", dict(count))
    readers = defaultdict(set)
    for i, (_, _, r, _) in enumerate(lib.rules):
        for x in r: readers[x].add(i)
    out = [set().union(*[readers[x] for x in w]) if w else set() for _, _, _, w in lib.rules]
    looped = 0
    sent = set().union(*[w for k, _, _, w in lib.rules if k == 'effect'] or [set()])
    # What can fire after the first round: an effect that asks for no command,
    # or for ones that effects of the library send.
    later = [k != 'effect' or n <= sent for (k, *_), n in zip(lib.rules, lib.needs)]
    effects = [i for i, x in enumerate(lib.rules) if x[0] == 'effect']
    print("effects that ask for a command:", sum(bool(lib.needs[i]) for i in effects), "of", len(effects))
    print("effects that can fire after the first round:", sum(later[i] for i in effects))
    for i in effects:
        if later[i]: print("  ", lib.rules[i][1])
    again = [{j for j in o if later[j]} for o in out]
    def path(start):
        seen, queue = {start: None}, [start]
        for i in queue:
            for j in again[i]:
                if j == start:
                    p = [i]
                    while seen[p[-1]] is not None: p.append(seen[p[-1]])
                    return p[::-1]
                if j not in seen: seen[j] = i; queue.append(j)
    for i, (kind, where, r, w) in enumerate(lib.rules):
        if kind != 'effect': continue
        p = path(i)
        if p:
            looped += 1
            print(f"\nCAN WAKE ITSELF: {where}\n  reads {sorted(r)}\n  writes {sorted(w)}")
            for j in p[1:]: print("  through", lib.rules[j][0], lib.rules[j][1], "on", sorted(lib.rules[j][3]))
    print("\neffects that can wake themselves:", looped, "of", count['effect'])
    memo = {}
    def chain(i, on=()):
        if i in memo: return memo[i]
        if i in on: return 0
        best = max([chain(j, on + (i,)) for j in again[i]] or [0])
        memo[i] = best + (lib.rules[i][0] == 'effect'); return memo[i]
    print("effects in the longest chain of wakings:", max([chain(i) for i in range(len(lib.rules)) if lib.rules[i][0]=='effect'] or [0]))
    print("UNREAD:", len(lib.unread))
    for w, f in lib.unread: print("  ", f[:200], "\n      in", w[:120])
main(sys.argv[1:])
