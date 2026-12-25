"""What a view draws may not depend on the names of its variables.
gen CASES SEED COUNT NAMINGS OUT   takes every so-manyeth view of CASES and
                                   writes it as it is and NAMINGS more times
                                   with its variables' names dealt out anew
judge NAMINGS OUT LOG              compares what each drew"""
import random, re, sys
def names(view):
    return sorted(set(re.findall(r'\?([A-Za-z_]\w*)', view)) - {'view', 'p'})
def dealt(view, rng):
    own = names(view)
    if rng.random() < .5:
        new = rng.sample(own, len(own))
    else:
        new = rng.sample([a + b for a in 'abcxyz' for b in '0123456789'], len(own))
    by = dict(zip(own, new))
    return re.sub(r'\?([A-Za-z_]\w*)', lambda m: '?' + by.get(m[1], m[1]), view)
if sys.argv[1] == 'gen':
    _, _, cases, seed, count, namings, out = sys.argv
    rng = random.Random(int(seed)); lines = [l.rstrip('\n') for l in open(cases) if l.strip()]
    step = max(1, len(lines) // int(count))
    with open(out, 'w') as to:
        for view in lines[::step]:
            to.write(view + '\n')
            for _ in range(int(namings)): to.write(dealt(view, rng) + '\n')
else:
    _, _, namings, cases, log = sys.argv
    group = int(namings) + 1; lines = [l.rstrip('\n') for l in open(cases)]
    drew = [re.sub(r'REFUSED.*', 'REFUSED', d) for d in re.findall(r'   => (.*)', open(log, errors='replace').read())]
    assert len(drew) == len(lines), (len(drew), len(lines))
    bad = [at for at in range(0, len(lines), group) if len(set(drew[at:at + group])) > 1]
    print(f'{len(lines) // group} views, {group} namings each: {len(bad)} WRONG')
    for at in sorted(bad, key=lambda at: len(lines[at]))[:3]:
        other = next(i for i in range(at, at + group) if drew[i] != drew[at])
        print(lines[at], '\n   ', drew[at][:300], '\n', lines[other], '\n   ', drew[other][:300])
