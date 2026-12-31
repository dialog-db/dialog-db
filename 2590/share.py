import re,collections,sys
f=sys.argv[1] if len(sys.argv)>1 else '/home/user/tools/out/syms.txt'
tot=0;env=collections.Counter();sto=collections.Counter();wr=collections.Counter();none=0
W=['Interposing','Failing','Counting','Cells','Metered','RefusingImport','Late','Yielding','AccessEnv','MigrateEnv','Stopping','Garbling','Silent','Holding','AbortOnRemoteBlobImport']
for l in open(f,errors='replace'):
    tot+=1
    s=re.sub(r'\b(?:[a-z_0-9]+(?:\[[0-9a-f]+\])?::)+','',l)
    m=re.search(r'Space<([A-Za-z]+), ([A-Za-z]+),',s)
    if not m: none+=1; continue
    st='Flaky' if m[2]=='Flaky' else m[1]
    i=m.start(); pre=s[:i]
    # wrappers right before the space
    w=[];
    while True:
        k=re.search(r'([A-Za-z]+)<$',pre)
        if not k or k[1] not in W+['Peer']: break
        w.insert(0,k[1]); pre=pre[:k.start()]
    ses='S' if re.match(r'Space<[^>]*>, Session',s[i:]) else ''
    e='<'.join(w)+ses
    if 'Peer' not in w and not set(w)&set(W): e='(space only)'
    env[(e,st)]+=1; sto[st]+=1; wr[e]+=1
print('all',tot,'no space in the name',none); print(sto.most_common()); 
for k,v in wr.most_common(30): print(v,round(100*v/tot,1),k,{s:env[(k,s)] for s in sto if env[(k,s)]})
