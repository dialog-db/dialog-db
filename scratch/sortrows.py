import re
p = 'rust/dialog-notation/tests/conformance.rs'
s = open(p).read()

TOK = re.compile(r'\s*("(?:[^"\\]|\\.)*"|[\[\]{}]|[^\s\[\]{}"]+)')

def parse(text):
    toks = TOK.findall(text)
    pos = 0
    def val():
        nonlocal pos
        t = toks[pos]; pos += 1
        if t == '{':
            items = []
            while toks[pos] != '}':
                k = val(); v = val(); items.append((k, v))
            pos += 1
            return ('map', items)
        if t == '[':
            items = []
            while toks[pos] != ']':
                items.append(val())
            pos += 1
            return ('vec', items)
        return ('atom', t)
    v = val()
    assert pos == len(toks), text
    return v

def emit(v, in_vec=False):
    kind, x = v
    if kind == 'atom':
        return x
    if kind == 'vec':
        return '[' + ' '.join(emit(i, True) for i in x) + ']'
    items = x
    if in_vec:
        items = sorted(items, key=lambda kv: kv[0][1])
    return '{' + ' '.join(emit(k) + ' ' + emit(v) for k, v in items) + '}'

def fix_block(name):
    global s
    i = s.index(name)
    j = s.index('\n];', i)
    block = s[i:j]
    def sub(m):
        text = m.group(1)
        if not text.lstrip().startswith('{'):
            return m.group(0)
        out = emit(parse(text))
        return 'r#"' + out + '"#'
    # Only the expected values: raw strings that start with `{`.
    block = re.sub(r'r#"(\{.*?)"#', sub, block, flags=re.S)
    s = s[:i] + block + s[j:]

for name in ['const BOARD_STEPS', 'const DEEP_STEPS', 'const CARRIED_STEPS']:
    fix_block(name)
open(p, 'w').write(s)
