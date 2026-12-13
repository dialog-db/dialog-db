import re, importlib.util
spec = importlib.util.spec_from_file_location('sr', 'scratch/sortrows_lib.py')
p = 'rust/dialog-notation/tests/conformance.rs'
s = open(p).read()
TOK = re.compile(r'\s*("(?:[^"\\]|\\.)*"|[\[\]{}]|[^\s\[\]{}"]+)')
PRIO = ['name', 'title', 'text', 'done', 'tag', 'cards', 'items', 'tags', 'kids']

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
        items = sorted(items, key=lambda kv: PRIO.index(kv[0][1].lstrip(':')))
    return '{' + ' '.join(emit(k) + ' ' + emit(v) for k, v in items) + '}'

def fix_block(name):
    global s
    i = s.index(name)
    j = s.index('\n];', i)
    block = s[i:j]
    def sub(m):
        text = m.group(1)
        return 'r#"' + emit(parse(text)) + '"#'
    block = re.sub(r'r#"(\{.*?)"#', sub, block, flags=re.S)
    s = s[:i] + block + s[j:]

for name in ['const BOARD_STEPS', 'const DEEP_STEPS', 'const CARRIED_STEPS', 'const RECORDS_STEPS']:
    fix_block(name)
s = s.replace('{:done false :text "2 L"} :after nil)', '{:text "2 L" :done false} :after nil)')
s = s.replace('{:done false :text "eggs"} :after i:1)', '{:text "eggs" :done false} :after i:1)')
s = s.replace('{:done false :text "m tea"} :after i:1)', '{:text "m tea" :done false} :after i:1)')
open(p, 'w').write(s)
