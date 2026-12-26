# Compares /tmp/warm.old.N (run with ZZ_OLD=1) with /tmp/warm.new.N of zz_warm.
import re,sys,collections
for n in ['135','500']:
    d={}
    for w in ['old','new']:
        try: t=open(f'/tmp/warm.{w}.{n}').read()
        except: continue
        for l in t.splitlines():
            m=re.search(r'%% seed (\d+) peer writes a (\w+): (.*)',l)
            if m: d[w,m[2],int(m[1])]=[int(x.split('=')[1].split('ERR')[0]) for x in m[3].split(', ')]
    acts=['check none','check nest','read t0','|check none','|check nest','|read t0','|read t1','|commit']
    for k in ['rule','fact']:
        S=[s for (w,kk,s) in d if w=='old' and kk==k and ('new',k,s) in d]
        if not S: continue
        print(n,'peer writes a',k,len(S))
        for i,a in enumerate(acts):
            o=[d['old',k,s][i] for s in S]; e=[d['new',k,s][i] for s in S]
            print(f'   {a:12} {sum(o)/len(S):.2f} -> {sum(e)/len(S):.2f}  {sorted(collections.Counter(y-x for x,y in zip(o,e)).items())}')
