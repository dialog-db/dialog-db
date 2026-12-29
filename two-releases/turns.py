"""Random turns of both releases on one store; after each, both read the registry and must agree."""
import random, re, sys, concurrent.futures as pool
from importlib.machinery import SourceFileLoader as L
t = L('t', '/home/user/tools/two-releases.py').load_module()
STEPS = ['up', 'up2', 'switch-a', 'switch-b', 'switch-main', 'delete', 'again', 'name-8', 'name-21', 'follow-19', 'remote-9', 'remote-21', 'migrate', 'peer-connect', 'create']
def facts(lines): return t.named([re.sub(r'(listed \S+): .*', r'\1', l) for l in lines if l.startswith('DUMP')]), [l for l in lines if 'ERROR' in l or 'EXIT' in l]
def one(seed):
    r = random.Random(seed); at = f'r{seed}'
    script = [r.choice(['5:make,create', '6:make,create', '5:make-bare', '6:make-bare', '5:make-tracking', '6:make-tracking'])] + [f"{r.choice('56')}:{r.choice(STEPS)}" for _ in range(14)]
    if r.random() < .3: script.insert(r.randrange(1, 15), '6:write')
    full = ' '.join(f'{s} 5:dump 6:dump' for s in script)
    out = t.play(at, full); bad = []; errs = 0; done = 0
    for i in range(0, len(out), 3):
        (f5, e5), (f6, e6) = facts(out[i+1][1]), facts(out[i+2][1])
        if f5 != f6 or e5 or e6: bad.append((out[i][0], e5, e6, [l for l in f5 if l not in f6], [l for l in f6 if l not in f5]))
        for l in out[i][1]:
            if 'level 1' in l and not any('write' in s for s in script[:i//3+1]): bad.append((out[i][0], l))
        done += sum('done' in l for l in out[i][1])
    return seed, script, bad, done
with pool.ThreadPoolExecutor(3) as p: got = list(p.map(one, range(int(sys.argv[1]))))
print(len(got), 'runs;', sum(g[3] for g in got), 'steps done;', sum(bool(g[2]) for g in got), 'bad')
for g in got:
    if g[2]: print(g[0], ' '.join(g[1])); print('    ', str(g[2][0])[:500])
