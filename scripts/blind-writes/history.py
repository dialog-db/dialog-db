"""Writes made without the leaf ("blind"), over replicas that sync by a remote.

One cell of cardinality one, two values. A key is (cell, value), so a value is
the key here. A tree holds, for a key, the versions live at it.

  live  key -> versions the tree holds
  ctx   versions seen
  rec   versions a record covers
  notes key -> versions the tree held where a blind write went (way 2a)

A blind write replaces what is at its key, as an op does that reaches the leaf.
The ideal beside it keeps what was there, as for two writes made apart.
"""
import random, sys, collections, copy

class R:
    def __init__(s):
        s.live = {}; s.ctx = set(); s.rec = set(); s.space = None; s.hist = set(); s.took = False; s.own = set(); s.seen = 0; s.mine = set()
    def at(s, k): return s.live.setdefault(k, set())
    def facts(s): return frozenset(k for k, v in s.live.items() if v)
    def clone(s):
        sp, s.space = s.space, None; c = copy.deepcopy(s); s.space = c.space = sp; return c
    def elected(s):
        held = [(max(v), k) for k, v in s.live.items() if v]
        return max(held)[1] if held else None

class Space:
    """What the branches of one device share: the open notes, and those a
    branch settled, each with the commits that did."""
    def __init__(s): s.open = set(); s.settled = {}

def is_open(r, n):
    return (n[1], n[0]) in r.hist if n in r.own else (n[1], n[0]) in r.hist and not (r.space.settled.get(n, set()) & r.ctx)

def settle(r, opt, tick):
    """Each note asks for its own write, the newest first. It is open for a
    head that has seen the write and none of the commits that settled it."""
    sp = r.space
    asked = set(sp.open) | r.own
    if 'always' in opt or r.took or ('count' in opt and r.seen != len(sp.settled)): asked |= set(sp.settled)
    todo = [n for n in asked if is_open(r, n)]
    for k, w, old in sorted(todo, key=lambda n: -n[1]):
        old = {v for v in old if v not in r.rec and v in r.ctx}
        if w in r.at(k): r.at(k).update(old)
        elif 'standing' in opt: r.rec |= old - r.at(k)      # what still stands was never hidden
        else: r.rec |= old; r.at(k).difference_update(old)
    if todo:
        s = tick(); r.ctx.add(s)
        if 'halt' in opt and s % 7 == 0: r.seen = -1; r.mine = set(); return      # stopped once the head had moved
        for n in todo: sp.settled.setdefault(n, set()).add(s); sp.open.discard(n)
    r.own = set(); r.took = False; r.seen = len(sp.settled); r.mine = set()

def merge(x, y, base):
    rec = x.rec | y.rec
    for k in set(x.live) | set(y.live):
        a, b = x.at(k), y.live.get(k, set())
        out = {v for v in a if v not in rec and (v in b or not (base and v in y.ctx))}
        out |= {v for v in b if v not in rec and (v in a or v not in x.ctx)}
        x.live[k] = out
    x.ctx |= y.ctx; x.rec = rec; x.hist |= y.hist

def write(r, k, v, blind, ideal, opt, crash):
    """k=None retracts what is seen."""
    seen = lambda key: {u for u in r.at(key) if not blind or u in r.mine}
    if k is None:
        k = r.elected() if not blind else next((q for q in r.live if seen(q)), None)
        if k is None: return False
        gone = seen(k); r.rec |= gone
        r.at(k).difference_update(gone); r.mine -= gone
        return True
    cover = set(r.at(k)) if ideal else set(seen(k))
    e = r.elected() if not blind else max(((max(seen(q)), q) for q in r.live if seen(q)), default=(0, None))[1]
    if e is not None: cover |= seen(e)
    if blind and not ideal:
        lost = r.at(k) - seen(k)
        if 'note' in opt and not ('late' in opt and crash):
            r.space.open.add((k, v, frozenset(lost)))
    if crash and 'late' not in opt: return True     # noted, and the head never moved
    r.rec |= cover
    for q in r.live: r.live[q] = r.live[q] - cover
    if blind and not ideal: r.live[k] = {v}
    else: r.at(k).add(v)
    r.ctx.add(v); r.hist.add((v, k))
    r.mine = (r.mine | {v}) if blind else set()
    return True

def run(rng, opt, steps):
    """The same schedule on the engine's trees and on the ideal ones."""
    N = 4                                   # 0..2 devices, 3 a second branch on device 0
    W = [[R() for _ in range(N)] for _ in range(2)]
    for w in (0, 1):
        for b in range(N): W[w][b].space = Space() if b < 3 else W[w][0].space
    marks = [10**6]
    def tick(): marks[0] += 1; return marks[0]
    U = [R(), R()]; log = []; clock = 0; kept = {}; again = {}
    def pull(i, base):
        again.pop(i, None)
        for w in (0, 1):
            if 'note' in opt and w == 0: settle(W[w][i], opt, tick)
            W[w][i].mine = set()
            merge(W[w][i], U[w], base)
    def push(i, base):
        pull(i, base)
        for w in (0, 1):
            r = W[w][i]
            r.mine = set() if 'note' in opt else r.mine
            u = r.clone(); u.space = None; u.mine = set(); U[w] = u
    def side(to, frm, base):
        again.pop(to, None)
        return side_(to, frm, base)
    def side_(to, frm, base):                # a branch pulls from another of the device, offline
        for w in (0, 1):
            if 'own' in opt and w == 0:
                x = W[0][to]; x.own |= {n for n in x.space.open | set(x.space.settled) if is_open(x, n)}
            merge(W[w][to], W[w][frm], base)
            if 'carry' in opt:
                W[w][to].took = True
    for _ in range(steps):
        i = rng.randrange(N); base = rng.random() < .5; what = rng.random()
        if what < (.4 if 'reset' in opt else .5):
            if 'reuse' in opt and i in again: now = again.pop(i)
            else: clock += 1; now = clock
            blind = rng.random() < .6; k = rng.choice(['x', 'x', 'y', None])
            crash = rng.random() < .15 and blind and 'crash' in opt and k is not None
            # a stop before the head moved is a write that was not made
            for w in (0, 1):
                if crash and 'late' not in opt and w == 1: continue
                write(W[w][i], k, now, blind, w == 1, opt, crash)
            if crash: again[i] = now
            log.append((i, 'blind' if blind else 'sees', 'retract' if k is None else k, now, 'crash' if crash else ''))
        elif what < (.55 if 'reset' in opt else .7): pull(i, base); log.append((i, 'pull', base))
        elif what < (.7 if 'reset' in opt else .9): push(i, base); log.append((i, 'push', base))
        elif 'reset' in opt and rng.random() < .7:
            i = rng.choice([0, 3])
            if rng.random() < .6: kept[0] = [W[w][i].clone() for w in (0, 1)]; log.append((i, 'its head is remembered'))
            elif 0 in kept:
                for w in (0, 1):
                    new = kept[0][w].clone(); new.mine = set(); new.took = True; new.own = set(); new.seen = 0; new.space = W[w][3].space
                    W[w][3] = new
                log.append((3, 'is a new branch from the remembered head'))
        elif 'side' in opt:
            a, b = rng.choice([(0, 3), (3, 0)]); side(b, a, base); log.append((b, 'takes from', a, base))
        if 'old' in opt and rng.random() < .1:
            pass; log.append((i, 'older release commits'))
    for _ in range(3):
        for i in range(N): push(i, rng.random() < .5)
    for i in range(N): pull(i, False)
    real = [r.facts() for r in W[0]] + [U[0].facts()]; ideal = [r.facts() for r in W[1]] + [U[1].facts()]
    assert len(set(ideal)) == 1, ('the ideal itself does not agree', log)
    if len(set(real)) > 1: return 'replicas differ for good', log, real, ideal[0]
    if real[0] != ideal[0]: return 'all agree on another answer', log, real, ideal[0]
    for r, q in zip(W[0], W[1]):
        assert r.ctx >= set() 
    return None

if __name__ == '__main__':
    n = int(sys.argv[1])
    for name, opt in [
        ('a note asks the history for its write',     {'note', 'space', 'side', 'crash', 'reset', 'own', 'count', 'reuse'}),
        ('the same, and a stop while settling',       {'note', 'space', 'side', 'crash', 'reset', 'own', 'count', 'reuse', 'halt'}),
    ]:
        opt = set(opt); rng = random.Random(int(sys.argv[4])); bad = collections.Counter(); least = None
        for _ in range(n):
            found = run(rng, opt, rng.randrange(*map(int, sys.argv[2:4])))
            if found:
                bad[found[0]] += 1
                if least is None or len(found[1]) < len(least[1]): least = found
        print(f'{name}: {sum(bad.values())} of {n} wrong {dict(bad)}')
        if least:
            for step in least[1]: print('     ', *step)
            print('      says', [sorted(f) for f in least[2]], 'should', sorted(least[3]))
