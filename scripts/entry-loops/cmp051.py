import ast,collections,re
S='/tmp/claude-0/s/632662052882/scratchpad/'
V=['open','shut','yes'];K=['a','b','c']
def load(f):
    d={}
    for l in open(S+f):
        if 'ZZR\t' in l:
            p=l[l.index('ZZR\t'):].rstrip('\n').split('\t'); d[int(p[1])]=(p[2],set(ast.literal_eval(p[3])))
    return d
old,new,base=load('q214-old.log'),load('q214-wt-1950.log'),load('q214-wt-base2.log')
ref={}
for l in open(S+'kept-new.txt'):
    f=l.rstrip('\n').split('\t')
    if len(f)<10: continue
    r=ast.literal_eval(f[7]) if f[7] not in('{}','[]','') else set()
    ref[int(f[0])]=(f[1],f[2],{f'p:{p} {K[k]} {V[v]}' for p,k,v in r},f[8],f[9])
c=collections.Counter(); ex=collections.defaultdict(list)
for s in sorted(old):
    said,o=old[s]; m,n=new[s]; mb,b=base[s]
    c['all taken by 0.5.1' if set(said)=={'.'} else 'some refused by 0.5.1']+=1
    if 'undecodable' in m and not m.endswith(' 0 undecodable'): c['undecodable']+=1
    c['new = integration' if n==b else 'new differs from integration']+=1
    lost=(o&b)-n
    if lost: c['0.5.1 and integration say it, new does not']+=1; ex['lost'].append((s,said,sorted(lost)))
    if set(said)!={'.'} or s not in ref: continue
    R=ref[s][2]
    for name,x in(('0.5.1',o),('integration',b),('new',n)):
        c[f'all right: {name}']+= x==R
        c[f'wrong row: {name}']+= bool(x-R); c[f'missing row: {name}']+= bool(R-x)
    for name,x in(('integration',b),('new',n)):
        if (o&R)-x: c[f'right on 0.5.1, gone on {name}']+=1; ex[name].append((s,sorted((o&R)-x)))
    if (o&R&b)-n: ex['HOLD'].append((s,sorted((o&R&b)-n)))
    if (o&R&n)-b: c['right on 0.5.1, gone on integration, back on new']+=1
for k,v in sorted(c.items()): print(v,k)
for k in ex: print('==',k,len(ex[k]))
for s,*r in ex['HOLD'][:20]+ex['lost'][:12]:
    print(s,r,'\n  0.5.1',sorted(old[s][1]),'\n  integration',sorted(base[s][1]),'\n  new',sorted(new[s][1]),'\n ',ref[s][3].replace('(rule (deduce','\n   (rule (deduce'),'\n ',ref[s][4])
print('-----')
diff=[]
for s in ref:
    pass
for s,g in ex['new'][:43]:
    print(s,len(ref[s][3].split('(rule'))-1,g[:3],'extra:',len(new[s][1]-ref[s][2]),'missing:',len(ref[s][2]-new[s][1]),new[s][0])
for s,g in ex['new'][:4]:
    print('\n##',s,'\n ref',sorted(ref[s][2]),'\n 051',sorted(old[s][1]),'\n new',sorted(new[s][1]),ref[s][3].replace('(rule (deduce','\n   (rule (deduce'),'\n facts',ref[s][4])
