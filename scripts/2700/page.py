# page.py <both profile>...: worker and page busy or idle at the same time, ms
import json,sys
def iv(p):
    N={n['id']:n['callFrame']['functionName'] for n in p['nodes']}; t=p['startTime'];o=[]
    for s,dt in zip(p['samples'],p['timeDeltas']):
        a=t;t+=dt
        if N[s] not in('(idle)','(program)'): o.append((a,t))
    m=[]
    for a,b in o:
        if m and a-m[-1][1]<1000: m[-1][1]=max(b,m[-1][1])
        else: m.append([a,b])
    return m
for f in sys.argv[1:]:
    d=json.load(open(f)); w=d['profile'];S=[('w',w)]+[(o['ty'],o['profile']) for o in d['others']]
    a0=min(p['startTime'] for _,p in S); a1=max(p['endTime'] for _,p in S); ST=250
    n=int((a1-a0)/ST)+1; B={}
    for i,(k,p) in enumerate(S):
        b=bytearray(n)
        for a,e in iv(p):
            for j in range(int((a-a0)/ST),min(n,int((e-a0)/ST)+1)): b[j]=1
        key='w' if k=='w' else 'p'; B[key]=bytes(x|y for x,y in zip(B.get(key,bytes(n)),b))
    W,Pg=B['w'],B.get('p',bytes(n)); c={}
    for x,y in zip(W,Pg): c[x,y]=c.get((x,y),0)+ST/1000
    print(f,d['ms'],[k for k,_ in S],'both %.0f | worker alone %.0f | page alone %.0f | neither %.0f'%tuple(c.get(k,0) for k in((1,1),(1,0),(0,1),(0,0))))
