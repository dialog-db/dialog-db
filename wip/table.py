import re,collections
S='./'
for f in('old','new'):
    d=collections.defaultdict(collections.Counter)
    for m in re.finditer(r'ZZ (.*?) session (\w+) run (\d+) order (\d+): .*?trips (\d+) blocks (\d+)',open(S+f'zg{f}.txt').read()): d[m[1],m[2],'blocks' if int(m[4])>4 else 'remote'][int(m[5]),int(m[6])]+=1
    print(f); [print('  ',k,dict(v)) for k,v in sorted(d.items())]
