from collections import Counter
b,h=Counter(),Counter()
for l in open('st.csv'):
    x,c,i,rest=l.strip().split(',',3); (b if x=='b' else h)[(c,rest[6:])]+=1
for c in '1246': print(c,'conns: base cells',sum(k[0]==c for k in b),'stops',sum(v for k,v in b.items() if k[0]==c),'| head',sum(k[0]==c for k in h),'stops',sum(v for k,v in h.items() if k[0]==c))
for k in sorted(h):
    if h[k]>b[k]: print(k,'base',b[k],'head',h[k])
