"""usage: populate.py <out.json> [--harvest <bodies>...] [--library <name> <facts.jsonl>]...
Cases over rules this release stored, with facts made from what they read: every
relation a rule reads gets values its premises name or its type holds, for a few
entities, some left out so that absence is seen too."""
import sys, json, hashlib, copy
sys.path.insert(0, __file__.rsplit('/', 1)[0])
from bodies import bodies, item, isvar
def roll(*key): return int.from_bytes(hashlib.sha256('|'.join(map(str, key)).encode()).digest()[:4], 'big')
POOL = {'text:': [{'text:': x} for x in ('a', 'b', 'abc', '12')], 'natural:': [{'natural:': n} for n in (0, 1, 3, 20, 60)],
        'integer:': [{'integer:': n} for n in (-3, 0, 5)], 'float:': [{'float:': x} for x in (-1.5, 0.5, 2.0)], 'number:': [{'natural:': 2}, {'float:': 0.5}],
        'boolean:': [{'boolean:': True}, {'boolean:': False}], 'symbol:': [{'symbol:': 'app/one'}, {'symbol:': 'app/two'}],
        'bytes:': [{'bytes:': '00ff'}, {'bytes:': '01'}], 'record:': [{'record:': 'a0'}]}
class Keys(list): pass
KEYS = {'sequence': [{'text:': x} for x in ('N', 'V', 'Nk')], 'dictionary': [{'text:': x} for x in ('one', 'two')]}
def constant(t): return isinstance(t, dict) and len(t) == 1 and next(iter(t)).endswith(':')
def plain(t):
    (k, v), = t.items()
    return {k: v.hex() if isinstance(v, bytes) else v}
def reads(rule):
    """(relation or collection, type, listed, pick, constants, layer) of each field read, and constants subjects name."""
    ties, fields, subjects = {}, [], []
    # What names a member a head writes must be a key of its collection's kind.
    head = (rule.get('deduce') or rule.get('assert!') or rule.get('retract!'))['with']
    keys = {f'{n}/key': KEYS[d['the']['keyed']] for n, d in head.items() if isinstance(d['the'], dict)}
    ps = rule.get('when', []) + rule.get('unless', [])
    for p in ps:
        w = p.get('where', {})
        for a, b in (('this', 'is'), ('of', 'with'), ('of', 'prefix'), ('is', 'of')):
            if p['assert'] in ('==', '<', '<=', '>', '>=', 'starts-with') and a in w and b in w:
                for x, y in ((w[a], w[b]), (w[b], w[a])):
                    if isvar(x) and x['?'].get('name') and constant(y): ties.setdefault(x['?']['name'], []).append(plain(y))
    def concept(c, w):
        for name, d in c['with'].items():
            t = w.get(name); t = t.get('is') if isinstance(t, dict) and 'is' in t and '?' not in t else t
            cs = [plain(t)] if constant(t) else ties.get(t['?'].get('name'), []) if isvar(t) else []
            for the in d['the'] if isinstance(d['the'], list) else [d['the']]:
                if isvar(t) and t['?'].get('name') in keys: cs = Keys(keys[t['?']['name']])
                fields.append((the, d.get('as'), d.get('pick') or d.get('cardinality'), cs, d.get('in')))
            if d.get('conforms'): concept(d['conforms'], {})
    for p in ps:
        if isinstance(p['assert'], dict):
            w = p.get('where', {}); s = w.get('this')
            if constant(s): subjects.append(plain(s)['entity:'])
            if isvar(s): subjects.extend(c['entity:'] for c in ties.get(s['?'].get('name'), []) if 'entity:' in c)
            if 'with' in p['assert']: concept(p['assert'], w)
    return fields, subjects
def population(rules, salt, entities, density, acyclic=False):
    pools, layers, many, single, subjects, keyed = {}, {}, set(), set(), set(entities), {}
    for r in rules:
        fields, ss = reads(r); subjects.update(s for s in ss if not s.startswith(('session:', 'memory:', 'control:')))
        for the, kind, pick, cs, layer in fields:
            names = [the] if isinstance(the, str) else [f"{the['domain']}/{n}" for n in (('N', 'V') if the['keyed'] == 'sequence' else ('one', 'two'))]
            for name in names:
                if name.startswith('dialog.'): continue
                pool = pools.setdefault(name, [])
                if isinstance(cs, Keys): keyed[name] = list(cs)
                if isinstance(kind, list): new = [plain(k) if isinstance(k, dict) else {'entity:': k} for k in kind]
                elif kind in (None, 'entity:'): new = [{'entity:': e} for e in entities] + ([] if kind else POOL['text:'][:2])
                else: new = POOL.get(kind if kind in POOL else kind.split(':')[0] + ':', [])
                for x in cs * 3 + new:
                    if len(pool) < 24: pool.append(x)
                if constant(layer): layers.setdefault(plain(layer)['entity:'], set()).add(name)
                (many if pick in ('all:', 'many') else single).add(name)
    pools.update(keyed)
    facts = []
    for name, pool in sorted(pools.items()):
        for e in sorted(subjects):
            for turn in range(2 if name in many - single else 1):
                # A library's links go one way: 0.5 never ends a commit where a
                # notebook's blocks follow one another in a circle.
                back = name.endswith('/prev')
                some = [x for x in pool if not acyclic or x.get('entity:') not in entities or (x['entity:'] < e if back else x['entity:'] > e)]
                if some and roll(salt, name, e, 'keep', turn) % 100 < density: facts.append([name, e, some[roll(salt, name, e, turn) % len(some)]])
    facts = [f for i, f in enumerate(facts) if f not in facts[:i]]
    return facts, {l: n for l, n in layers.items()}
def written(o):
    """A decoded descriptor as JSON reads it."""
    if isinstance(o, dict): return {k: written(v) for k, v in o.items()}
    if isinstance(o, list): return [written(v) for v in o]
    return o.hex() if isinstance(o, bytes) else o
def asks(rules):
    out = []
    for r in rules:
        deduced = 'deduce' in r
        head = r.get('deduce') or r.get('assert!') or r.get('retract!')
        fields = {}
        for i, d in enumerate(head['with'].values()):
            d = dict(d)
            if isvar(d.get('in')): del d['in']
            # Every candidate a rule offers: which one a field that reads one
            # elects among those of one commit is no part of what a rule means.
            if deduced and d.get('pick') in (None, 'last:') and not isinstance(d.get('as'), list) and not isinstance(d['the'], list): d['pick'] = 'all:'
            fields[f'f{i}'] = d
        q = written({'with': fields})
        if q not in out: out.append(q)
    return out
def case(bodies_, facts=None, entities=4, density=75):
    rules = [v.get('rule', v) for _, v in bodies_]
    es = [f'e:{i}' for i in range(1, entities + 1)]
    steps, layers = [], {}
    for salt, some in (('one', es), ('two', es[:2] + [f'e:{entities + 1}'])):
        fs, ls = population(rules, salt, some, density if salt == 'one' else 60, bool(facts)); layers.update(ls)
        # A command is dispatched: stored, it would fire for good.
        command = lambda f: f[0].startswith('cmd.') or '.command.' in f[0]
        steps.append({'assert': [f for f in fs if not command(f)], 'dispatch': [f for f in fs if command(f)]})
        for l, names in ls.items():
            if not l.startswith(('memory:', 'control:')) and salt == 'one':
                steps.append({'assert': [f for f in population(rules, 'layer', some, 60, bool(facts))[0] if f[0] in names], 'at': l})
    named = {l for l in layers if l not in ('memory:', 'control:', 'session:')}
    for r in rules:
        for d in (r.get('deduce') or r.get('assert!') or r.get('retract!'))['with'].values():
            if constant(d.get('in')): named.add(plain(d['in'])['entity:'])
    named -= {'memory:', 'control:', 'session:'}
    text = str(rules)
    c = {'rules': [] if facts else [{'body': b.hex()} for b, _ in bodies_], 'steps': steps, 'ask': asks(rules)}
    if facts: c['facts'] = facts
    # What a rule writes into a layer in memory is written by the commits after the push.
    elif any('deduce' not in r and constant(d.get('in')) for r in rules for d in (r.get('assert!') or r.get('retract!') or {'with': {}})['with'].values()): c['pushed'] = 0
    if named or layers: c['stack'] = True
    if named: c['layers'] = {l: 'channel' if l.startswith('control:') else 'session' for l in sorted(named)}
    if "'dialog." in text or "'tree/" in text: c['device'] = True
    return c
if __name__ == '__main__':
    args, cases, seen, mode = sys.argv[2:], {}, set(), None
    while args:
        a = args.pop(0)
        if a.startswith('--'): mode = a; continue
        if mode == '--harvest':
            for b, v in bodies(a):
                if b in seen: continue
                seen.add(b); cases['body-' + hashlib.sha256(b).hexdigest()[:10]] = case([(b, v)])
        else:
            TAG = {'string': 'text:', 'unsigned': 'natural:', 'signed': 'integer:'}
            facts = [json.loads(l) for l in open(args.pop(0))]
            facts = [[f['the'], f['of'], {TAG.get(k, k + ':'): v}] for f in facts if f['the'] != 'dialog.db/revision' for k, v in f['is'].items()]
            bs = [(bytes.fromhex(f[2]['bytes:']),) for f in facts if f[0] == 'dialog.rule/source']
            cases[a] = case([(b, item(b, 0)[0]) for b, in bs], facts, entities=8, density=80)
    json.dump(cases, open(sys.argv[1], 'w')); print(len(cases), 'cases', {k: (len(c['steps'][0]['assert']), len(c['ask'])) for k, c in cases.items() if not k.startswith('body-')})
