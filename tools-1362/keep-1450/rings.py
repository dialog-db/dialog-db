"""Views of up to eleven premises between variables that mostly no row shows,
so that many form a ring, with lists one in the other or beside each other.
rings.py SEED COUNT CASES FACTS   the views and the facts of one page
names.py deals their variables other names and compares."""
import random, sys
_, seed, count, cases, facts = sys.argv
r = random.Random(int(seed)); E = [f'e:{i}' for i in range(6)]
F = {'(page:1 :z/title "T")', '(page:1 :z/one e:0)', '(page:1 :z/by e:1)'}
for e in E:
    F.add(f'({e} :z/by {r.choice(E)})')
    if r.random() < .7: F.add(f'({e} :z/one {r.choice(E)})')
    if r.random() < .7: F.add(f'({e} :z/name "n{e[2:]}")')
    for x in r.sample(E, r.randint(0, 2)): F.add(f'({e} :z/has* {x})')
    for t in r.sample('rstu', r.randint(0, 2)): F.add(f'({e} :z/tag* "{t}")')
open(facts, 'w').write(' '.join(f'(assert {f})' for f in sorted(F)))
def view():
    n = r.randint(4, 7); ent = [f'?v{i}' for i in range(n)]; text = []; P = ['(?p :z/title _)']
    def text_of(a, rel):
        t = r.choice(text) if text and rel == 'tag*' and r.random() < .5 else f'?t{len(text)}'
        if t not in text: text.append(t)
        P.append(f'({a} :z/{rel} {t})')
    if r.random() < .6: P.append(f'(?p :z/{r.choice(["one", "by", "has*"])} {ent[0]})')
    for i in range(1, n):
        a, b = r.choice(ent[:i]), ent[i]
        if r.random() < .5: a, b = b, a
        P.append(f'({a} :z/{r.choice(["has*", "by", "by", "one"])} {b})')
    for _ in range(r.randint(1, 3)):
        a, b = r.sample(ent, 2); q = f'({a} :z/{r.choice(["has*", "by", "one"])} {b})'
        if q not in P: P.append(q)
    for _ in range(r.randint(1, 3)): text_of(r.choice(ent), r.choice(['tag*', 'tag*', 'name']))
    r.shuffle(P); shown = r.sample(ent + text, min(len(ent + text), r.choice([2, 3, 3, 4])))
    if r.random() < .65:
        shape = ''
        for v in reversed(shown): shape = f'[:ul ... #{{[:li [:b {v}]{" " + shape if shape else ""}]}}]'
    else:
        lists = ' '.join(f'[:ul ... #{{[:li [:b {v}]]}}]' for v in shown[1:])
        shape = f'[:ul ... #{{[:li [:b {shown[0]}] {lists}]}}]'
    return ' '.join(P) + f' (?view = [:main {shape}])'
seen = set()
with open(cases, 'w') as to:
    while len(seen) < int(count):
        v = view()
        if v not in seen: seen.add(v); to.write(v + '\n')
