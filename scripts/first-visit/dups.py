import sys,re,collections
sys.path.insert(0,'/home/user/tools')
from parts import load
H=re.compile(r'\[[0-9a-f]{5,}\]')
def funcs(p):
    b,s,f=load(p);return [(H.sub('',n),b[o:o+l],l) for n,o,l in f]
def erased(f,sub,only=None):
    g=collections.defaultdict(list)
    for n,b,l in f:
        k=sub(n)
        g[k].append((n,l))
    tot=0;n=0;rows=[]
    for k,v in g.items():
        if len({x for x,_ in v})>1:
            e=sum(l for _,l in v)-max(l for _,l in v);tot+=e;n+=len(v)-1;rows.append((e,len(v),k))
    rows.sort(reverse=True);return tot,n,rows
def strip_generics(n):
    # drop every <...> after '::' (turbofish)
    out=[];i=0
    while i<len(n):
        if n.startswith('::<',i):
            d=0;j=i+2
            while j<len(n):
                if n[j]=='<':d+=1
                elif n[j]=='>' and n[j-1]!='-':
                    d-=1
                    if d==0:break
                j+=1
            i=j+1;continue
        out.append(n[i]);i+=1
    return re.sub(r'\{closure#\d+\}','{c}',''.join(out))
if __name__=='__main__':
    f=funcs(sys.argv[1])
    mode=lambda n:n.replace(', dialog_peer::peer::mode::Session','')
    t,c,r=erased(f,mode);print('peer mode',t,c)
    for x in r[:12]:print('  ',x[0],x[1],x[2][:140])
    t,c,r=erased(f,strip_generics);print('generic args of the function',t,c)
    for x in r[:45]:print('  ',x[0],x[1],x[2][:170])
