import collections,sys
S='/tmp/claude-0/s/632662052882/scratchpad/'
def load(n):
    d={}
    for l in open(S+f'kept-{n}.txt'):
        f=l.rstrip('\n').split('\t'); d[int(f[0])]=f
    return d
o,n=load('old'),load('new')
c=collections.Counter(); ex=collections.defaultdict(list)
P=lambda x:set(eval(x)) if x not in('[]','{}') else set()
for s in sorted(o.keys()&n.keys()):
    a,b=o[s],n[s]
    if a[2]=='true' or b[2]=='true': c['tie']+=1; continue
    if a[1]!=b[1]: k=f'said {a[1]}->{b[1]}'; c[k]+=1; ex[k].append(s); 
    if a[1]!='all' or b[1]!='all': c['some refused']+=1; continue
    lo,ln,wo,wn=P(a[4]),P(b[4]),P(a[5]),P(b[5])
    for k,t in (('right row lost now',ln-lo),('right row back',lo-ln),('wrong row new',wn-wo),('wrong row gone',wo-wn)):
        if t: c[k]+=1; ex[k].append((s,a[3],b[3],sorted(t)))
    c['same rows' if a[6]==b[6] else 'rows differ']+=1
    c[f'aside {"more" if int(b[3])>int(a[3]) else "fewer" if int(b[3])<int(a[3]) else "same"}']+=1
print(c)
for k in ex:
    print('==',k,len(ex[k]))
    for e in ex[k][:int(sys.argv[1]) if len(sys.argv)>1 else 6]:
        s=e[0] if isinstance(e,tuple) else e
        print(' ',e,'\n     rules',n[s][8].replace('(rule (deduce','\n        (rule (deduce'),'\n     facts',n[s][9],'\n     old',o[s][6],'\n     new',n[s][6],'\n     sure',n[s][7])
print('\n#### LOST AND MORE ASIDE, by whether a lost row is of an entry both versions hold a value of')
lost={e[0]:e for e in ex['right row lost now']}; new={e[0]:e for e in ex['wrong row new']}
more=[s for s in sorted(o.keys()&n.keys()) if o[s][2]==n[s][2]=='false' and o[s][1]==n[s][1]=='all' and int(n[s][3])>int(o[s][3])]
cells=lambda t:{x[:2] for x in P(t)}
rw=[s for s in lost if {x[:2] for x in lost[s][3]}<=cells(n[s][6])]
print('rewritten',rw,'\ngone',[s for s in lost if s not in rw],'\nnew wrong not in lost',[s for s in new if s not in lost],'\nmore aside',more)
open(S+'seeds','w').write(' '.join(map(str,sorted(set(lost)|set(new)|set(more)))))
for s in [s for s in lost if s not in rw]+more:
    print(s,lost.get(s,('','','',''))[1:],n[s][8].replace('(rule (deduce','\n   (rule (deduce'),'\n   facts',n[s][9])
