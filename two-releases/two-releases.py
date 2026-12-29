"""#2421: each step written by 0.5.1 and by 0.6, and read by both. P5 and P6 are the two builds of zz_registry."""
import os, re, subprocess, sys, shutil, concurrent.futures as pool
P = {'5': os.environ['P5'], '6': os.environ['P6']}
ROOT = os.environ.get('ROOT', '/home/user/tools/reg')
def run(by, at, steps):
    env = dict(PATH=os.environ['PATH'], HOME='/tmp', OUT=at, STEP=steps, LANG='C.UTF-8')
    done = subprocess.run([P[by], '--nocapture'], env=env, capture_output=True, text=True, timeout=300)
    lines = [l for l in done.stdout.split('\n') if l and not re.match(r'^(running|test )', l)]
    if done.returncode: lines.append(f'EXIT {done.returncode} ' + done.stderr[-300:])
    return lines
def short(line):
    line = re.sub(r'did:key:[A-Za-z0-9]+', lambda m: 'did:' + m[0][-5:], line)
    return re.sub(r'(.)\1{30,}', lambda m: f'{m[1]}*{len(m[0])}', line)[:330]
def named(lines):
    """The lines with each identity named by what the list says of it."""
    names = {m[1]: f'<{m[2]}>' for l in lines if (m := re.search(r'(did:\w{5}) dialog.branch/name String\("(.*)"\)', l))}
    for l in lines:
        if m := re.search(r'dialog.branch/replica Entity\((did:\w{5})\)', l): names.setdefault(m[1], '<replica>')
    return sorted(re.sub(r'did:\w{5}\b', lambda m: names.get(m[0], '<other>'), l) for l in lines)
def play(name, script):
    at = f'{ROOT}/{name}'; shutil.rmtree(at, ignore_errors=True); os.makedirs(at)
    out = []
    for it in script.split():
        by, steps = it.split(':', 1)
        out.append((it, [short(l) for l in run(by, at, steps)]))
    return out
def both(title, steps, before='make,create', after='dump'):
    """`steps` by each release over what 0.5.1 made; what 0.5.1 and 0.6 then read."""
    got = {}
    for by in '56':
        got[by] = play(f'{title}-{by}', f'5:{before} {by}:{steps} 5:{after} 6:dump 5:use 5:switch-a')
    return got
def show(title, got):
    did = {by: [l for l in got[by][1][1]] for by in '56'}
    d5, d6 = got['5'][2][1], got['6'][2][1]
    r6 = got['6'][3][1]
    clean = lambda ls: named([l for l in ls if l != 'dump: done'])
    same = clean(d5) == clean(d6)
    seen = clean(d6) == clean(r6)
    use = [l for l in got['6'][4][1] + got['6'][5][1] if '4242x' not in l]
    verdict = ('as 0.5.1 wrote' if same else 'DIFFERS from 0.5.1 writing it') + ('' if seen else '; 0.6 READS IT OTHERWISE')
    print(f'== {title}: wrote 5 {did["5"]} | 6 {did["6"]}\n   0.5.1 reads {verdict}; goes on: {use}')
    if not same:
        for l in clean(d5):
            if l not in d6: print('     only after 0.5.1:', l)
        for l in clean(d6):
            if l not in d5: print('     only after 0.6:  ', l)
    if not seen:
        for l in clean(r6):
            if l not in d6: print('     0.6 reads:  ', l)
        for l in clean(d6):
            if l not in r6: print('     0.5.1 reads:', l)
if __name__ == '__main__':
    jobs = [(f'name-{i}', f'name-{i}') for i in range(25)] + [(f'follow-{i}', f'follow-{i}') for i in (0, 1, 3, 11, 19, 23)] + [(f'remote-{i}', f'remote-{i}') for i in range(25)] + [('web', 'web')]
    jobs += [(f'point-{i}', f'point-{i}') for i in range(26)] + [('point-twice', 'switch-b,point-2')]
    jobs += [(s, s) for s in ('contact', 'meta-user', 'meta-pull', 'push', 'migrate')]
    if len(sys.argv) > 1: jobs = [j for j in jobs if any(j[0].startswith(a) for a in sys.argv[1:])]
    with pool.ThreadPoolExecutor(3) as p:
        for (title, _), got in zip(jobs, p.map(lambda j: both(*j), jobs)): show(title, got)
