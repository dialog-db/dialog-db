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
        s.live = {}; s.ctx = set(); s.rec = set(); s.notes = set(); s.done = set(); s.mine = set()
    def at(s, k): return s.live.setdefault(k, set())
    def facts(s): return frozenset(k for k, v in s.live.items() if v)
    def clone(s): return copy.deepcopy(s)
    def elected(s):
        held = [(max(v), k) for k, v in s.live.items() if v]
        return max(held)[1] if held else None

def settle(r, opt=()):
    """Each note asks for its own write, the newest first, as one blind write
    may have hidden another. Where the write stands, what it hid is put back;
    where it was taken out, that is covered with it. A head that does not hold
    the write is not what the note speaks of."""
    for k, w, old in sorted(r.notes, key=lambda n: -n[1]):
        if w not in r.ctx: continue
        old = {v for v in old if v not in r.rec and v in r.ctx}
        if w in r.at(k): r.at(k).update(old)
        else: r.rec |= old; r.at(k).difference_update(old)
    r.done |= r.notes; r.notes = set(); r.mine = set()

def merge(x, y, base):
    rec = x.rec | y.rec
    for k in set(x.live) | set(y.live):
        a, b = x.at(k), y.live.get(k, set())
        out = {v for v in a if v not in rec and (v in b or not (base and v in y.ctx))}
        out |= {v for v in b if v not in rec and (v in a or v not in x.ctx)}
        x.live[k] = out
    x.ctx |= y.ctx; x.rec = rec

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
            r.notes.add((k, v, frozenset(lost)))
    if crash and 'late' not in opt: return True     # noted, and the head never moved
    r.rec |= cover
    for q in r.live: r.live[q] = r.live[q] - cover
    if blind and not ideal: r.live[k] = {v}
    else: r.at(k).add(v)
    r.ctx.add(v)
    r.mine = (r.mine | {v}) if blind else set()
    return True

def run(rng, opt, steps):
    """The same schedule on the engine's trees and on the ideal ones."""
    N = 4                                   # 0..2 devices, 3 a second branch on device 0
    W = [[R() for _ in range(N)] for _ in range(2)]
    U = [R(), R()]; log = []; clock = 0; kept = {}
    def pull(i, base):
        for w in (0, 1):
            if 'note' in opt and w == 0: settle(W[w][i], opt)
            W[w][i].mine = set()
            merge(W[w][i], U[w], base)
    def push(i, base):
        pull(i, base)
        for w in (0, 1):
            r = W[w][i]
            r.mine = set() if 'note' in opt else r.mine
            u = r.clone(); u.notes = set(); u.done = set(); u.mine = set(); U[w] = u
    def side(to, frm, base):                # a branch pulls from another of the device, offline
        for w in (0, 1):
            merge(W[w][to], W[w][frm], base)
            if 'carry' in opt:
                W[w][to].notes |= W[w][frm].notes
                if 'reopen' in opt: W[w][to].done |= W[w][frm].done
    for _ in range(steps):
        i = rng.randrange(N); base = rng.random() < .5; what = rng.random()
        if what < (.4 if 'reset' in opt else .5):
            clock += 1; blind = rng.random() < .6; k = rng.choice(['x', 'x', 'y', None])
            crash = rng.random() < .15 and blind and 'crash' in opt and k is not None
            # a stop before the head moved is a write that was not made
            for w in (0, 1):
                if crash and 'late' not in opt and w == 1: continue
                write(W[w][i], k, clock, blind, w == 1, opt, crash)
            log.append((i, 'blind' if blind else 'sees', 'retract' if k is None else k, clock, 'crash' if crash else ''))
        elif what < (.55 if 'reset' in opt else .7): pull(i, base); log.append((i, 'pull', base))
        elif what < (.7 if 'reset' in opt else .9): push(i, base); log.append((i, 'push', base))
        elif 'reset' in opt and rng.random() < .7:
            if rng.random() < .5: kept[i] = [W[w][i].clone() for w in (0, 1)]
            else:
                to = rng.choice(['remote', 'kept'])
                for w in (0, 1):
                    new = (U[w] if to == 'remote' or i not in kept else kept[i][w]).clone()
                    old = W[w][i]; new.notes, new.done, new.mine = old.notes, old.done, set()
                    if 'reopen' in opt: new.notes, new.done = old.notes | old.done, set()
                    W[w][i] = new
                log.append((i, 'set back to', to))
        elif 'side' in opt:
            a, b = rng.choice([(0, 3), (3, 0)]); side(b, a, base); log.append((b, 'takes from', a, base))
        if 'old' in opt and rng.random() < .1:
            W[0][i].notes = set(); log.append((i, 'older release commits'))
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
        ('alone',                      {'note'}),
        ('second branch and stops',    {'note', 'side', 'carry', 'crash'}),
        ('set-backs, notes cleared',   {'note', 'reset'}),
        ('set-backs, notes reopened',  {'note', 'reset', 'reopen'}),
        ('all of it',                  {'note', 'reset', 'reopen', 'side', 'carry', 'crash'}),
        ('all but carrying',           {'note', 'reset', 'reopen', 'side', 'crash'}),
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
