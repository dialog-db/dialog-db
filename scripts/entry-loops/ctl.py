import ast,collections
S='/tmp/claude-0/s/632662052882/scratchpad/'
exec(open(S+'cmp051.py').read().split("c=collections.Counter()")[0])
def k(f): return {int(p[0]):p for p in (l.rstrip('\n').split('\t') for l in open(S+f)) if len(p)>=10}
a,b=k('kept-old.txt'),k('kept-new.txt')
rows=lambda t:set() if t in('[]','{}') else set(ast.literal_eval(t))
txt=lambda t:{f'p:{p} {K[q]} {V[v]}' for p,q,v in rows(t)}
c=collections.Counter()
for s in b:
    if set(old[s][0])!={'.'}: continue
    d=txt(a[s][6])!=txt(b[s][6]); c['rows differ when written today']+=d
    c['stored on integration = written today']+= base[s][1]==txt(a[s][6]); c['stored on new = written today']+= new[s][1]==txt(b[s][6])
    if d and c['shown']<6:
        c['shown']+=1
        print(s,'\n old today',sorted(txt(a[s][6])),'\n new today',sorted(txt(b[s][6])),'\n stored',sorted(new[s][1]),new[s][0],'aside',a[s][3],b[s][3],'\n',b[s][8],'\n',b[s][9])
print(c)
print('=====')
c=collections.Counter()
for s in b:
    if set(old[s][0])!={'.'}: continue
    R=ref[s][2]; st=new[s][1]; td=txt(b[s][6])
    c['programs']+=1
    g=(old[s][1]&R)-st
    if g:
        c['0.5.1 right, stored loses']+=1
        c['  of these, all back when written today on #2477']+= not(g-td)
        c['  of these, all back when written today on integration']+= not(g-txt(a[s][6]))
        if s in (103,398,899): print(s, sorted(g),'today:',sorted(td),b[s][8],b[s][9],'aside today',b[s][3])
    c['stored right']+=st==R; c['today right on #2477']+=td==R; c['today right on integration']+=txt(a[s][6])==R; c['0.5.1 right']+=old[s][1]==R
    c['any row changed vs 0.5.1, stored']+= st!=old[s][1]
print(c)
