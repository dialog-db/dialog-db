# From session_01QRSwC6BLf4nV6NhDJVJ299, for #1357. Read first; not run here.
# Check: seen = {}; after each commit seen |= rows(q); rows(select out*) must equal seen.
# Their results, 200 programs a seed: seed 1: 26 wrong of 1,119; 2: 56 of 1,106; 3: 28 of 1,111.
# Limits: texts, one durable layer, two entities, no pull. Add two durable layers and a pull.
# Smallest: assert (x:1 :s/a "a"), then "b" :in memory:a; effect (?x :s/a ?k :in _) writes a and b, should write a.
import random
def programs(seed, N):
    R = random.Random(seed)
    D = '(claim (:s/a text) :app.s/a) (claim (:d/one text) :demo.d/one) (claim (:o/out* text) :app.o/out) (claim (:layer/type entity) :dialog.layer/type)'
    L = ['', '', ' :in memory:a', ' :in :session', ' :in session:s']
    for n in range(N):
        kind = R.choice(['derived', 'derived', 'stored'])
        R.random()  # unused, keeps the sequence
        p = [D, '!stack', '(assert (memory:a :layer/type :branch))']
        if kind == 'derived':
            p.append('(deduce (?x :d/one ?v) (?x :s/a ?v :in _))')
            head, q = '(?x :d/one ?k)', '(select (?x :d/one ?v))'
        else:
            head, q = '(?x :s/a ?k :in _)', '(select (?x :s/a ?v :in _))'
        p.append(f'(effect {head} :name :app/e (assert (?x :o/out* ?k)))')
        held = []
        for s in range(R.randint(3, 8)):
            ops = []
            for _ in range(R.choice([1, 1, 1, 2]) if kind == 'derived' else 1):
                if held and R.random() < .35 and kind == 'derived':
                    x, v, l = held.pop(R.randrange(len(held)))
                    ops.append(f'(retract (x:{x} :s/a "{v}"{l}))')
                else:
                    x = R.randint(1, 2); v = R.choice('abc'); l = R.choice(L)
                    if any(f'x:{x} ' in o for o in ops): continue
                    held = [h for h in held if not (h[0] == x and h[2] == l)] + [(x, v, l)]
                    ops.append(f'(assert (x:{x} :s/a "{v}"{l}))')
            if ops: p += [' '.join(ops), q, '(select (?x :o/out* ?v))']
        yield kind, p
