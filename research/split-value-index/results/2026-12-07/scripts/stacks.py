"""Symbolize and compare allocation stacks recorded with
DIALOG_PERF_ALLOC_STACKS. Usage:
  stacks.py BINARY A.txt B.txt [--kind a|r] [--depth N] [--top N] [--weight calls|bytes|from]
Prints, per call site, the calls (or bytes) in A and B and the
difference, largest difference first. A call site is the chain of the
innermost N frames that are not the allocator's or the standard
library's."""
import collections, re, subprocess, sys

args = sys.argv[1:]
binary, files = args[0], args[1:3]
opts = dict(zip(args[3::2], args[4::2]))
kind = opts.get('--kind', 'a')
depth = int(opts.get('--depth', '4'))
top = int(opts.get('--top', '25'))
weight = opts.get('--weight', 'calls')


def load(path):
    base, records = None, []
    for line in open(path):
        parts = line.split()
        if parts[0] == 'base':
            base = int(parts[1], 16)
        elif parts[0] == 'dropped':
            if parts[1] != '0':
                print(f'{path}: {parts[1]} calls dropped', file=sys.stderr)
        elif parts[0] == 'a':
            records.append(('a', int(parts[1]), 0, [int(x, 16) for x in parts[2:]]))
        else:
            records.append(('r', int(parts[1]), int(parts[2]), [int(x, 16) for x in parts[3:]]))
    return base, records


def demangle(symbol):
    # Rust v0 symbols: take the identifier path, crate first. Generic
    # arguments and impl paths are flattened into the same list.
    if not symbol.startswith('_R'):
        return symbol
    names = []
    i = 2
    text = symbol
    while i < len(text):
        m = re.match(r'(\d+)(_?)', text[i:])
        if m:
            n = int(m.group(1))
            start = i + len(m.group(0))
            ident = text[start:start + n]
            if ident and not ident.startswith('Cs'):
                names.append(ident)
            i = start + n
        else:
            i += 1
    return '::'.join(names)


def symbolize(base, addresses):
    out = {}
    addresses = sorted(addresses)
    for chunk in range(0, len(addresses), 5000):
        part = addresses[chunk:chunk + 5000]
        proc = subprocess.run(['atos', '-o', binary, '-l', hex(base)], input='\n'.join(hex(a - 1) for a in part),
                              capture_output=True, text=True)
        for address, line in zip(part, proc.stdout.splitlines()):
            name = line.split(' (in ')[0]
            out[address] = demangle(name)
    return out


SKIP = ('dialog_perf::allocator', '__rust_', 'alloc::', 'core::', 'std::', 'malloc', 'realloc', 'hashbrown', 'raw_vec',
        'smallvec', 'bytes::', '0x')


def site(names):
    kept = []
    for name in names:
        if any(name.startswith(s) or ('::' + s) in name for s in SKIP) or name.startswith(('alloc', 'core', 'std')):
            continue
        kept.append(name)
        if len(kept) == depth:
            break
    return ' <- '.join(kept) or '(no frame)'


tallies = []
for path in files:
    base, records = load(path)
    names = symbolize(base, {a for r in records for a in r[3]})
    tally = collections.Counter()
    for k, size, frm, frames in records:
        if k != kind:
            continue
        w = 1 if weight == 'calls' else (size if weight == 'bytes' else frm)
        tally[site([names[a] for a in frames])] += w
    tallies.append(tally)

a, b = tallies
rows = sorted(set(a) | set(b), key=lambda s: -abs(b[s] - a[s]))
print(f'total {sum(a.values()):,} -> {sum(b.values()):,} ({sum(b.values()) - sum(a.values()):+,})')
for s in rows[:top]:
    print(f'{a[s]:>10,} {b[s]:>10,} {b[s] - a[s]:>+10,}  {s}')
