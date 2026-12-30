import re,collections,sys
O='/home/user/tools/out/'
def rd(f,i):
    d={}
    for l in open(O+f):
        m=re.match(r'ZZ (\w+) seed (\d+) (q\d)\.(\d) ahead (\w+) .*new \((.*?)\) old \((.*?)\)',l)
        if m: d[m.groups()[1:5]]=tuple(map(int,m[6+i].split(', ')))
    return d
I=rd('r-base.txt',0); print(len(I),sum(1 for k in I if I[k][1]>1))
for name,d in dict(head=rd('r-head.txt',0),without=rd('r-head.txt',1),trial=rd('r-trial.txt',0)).items():
    for first in '01':
        ks=[k for k in I if k in d and k[2]==first]
        print(name,first,len(ks),'longer',sum(d[k][1]>I[k][1] for k in ks),'worst',max(d[k][1]-I[k][1] for k in ks),'shorter',sum(d[k][1]<I[k][1] for k in ks),'trips',sum(d[k][1] for k in ks),sum(I[k][1] for k in ks),'requests',sum(d[k][2] for k in ks),sum(I[k][2] for k in ks),'rows differ',sum(d[k][0]!=I[k][0] for k in ks))
for name,d in dict(head=rd('r-head.txt',0),without=rd('r-head.txt',1),trial=rd('r-trial.txt',0)).items():
    b=collections.Counter()
    for k in I:
        if k[2]=='1': 
            f=k[:2]+('0',)+k[3:]; t=d[k][1]+d[f][1]-I[k][1]-I[f][1] if k in d else 0; b[(t>0)-(t<0)]+=1
            if name=='trial' and k in d and d[k][1]>I[k][1]: print('trial second longer',k,'first',d[f],I[f],'second',d[k],I[k])
    print(name,'both reads together: longer',b[1],'shorter',b[-1])
