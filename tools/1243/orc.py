import glob,re,collections
tot=collections.Counter(); ex=[]
for f in sorted(glob.glob('or.*.log')):
    blk=None
    def close():
        if blk is None: return
        a,b=[sorted(re.sub(r'UnsignedInt|SignedInt','Int',re.sub(r'Edition\(\d+\), \[(0, )+0\]','PENDING',x)) for x in s) for s in blk]
        a2,b2=[x for x in a if x not in b],[x for x in b if x not in a]
        tot['DIFF' if a2 or b2 else 'same']+=1
        if a2 or b2: ex.append((f,a2,b2))
    for l in open(f,errors='replace'):
        if l.startswith('ZZT') or 'ZZT ' in l:
            close(); blk=([],[])
        elif l.startswith('  kept') and blk: blk[0].append(l[8:].rstrip())
        elif l.startswith('  fresh') and blk: blk[1].append(l[8:].rstrip())
    close()
print(dict(tot))
sh=lambda x: re.sub(r'\[(\d+), (\d+), [\d, ]*\]',r'[\1.\2]',x)
for f,a,b in ex[:6]:
    print(f); [print('  kept ',sh(x)) for x in a[:4]]; [print('  fresh',sh(x)) for x in b[:4]]
