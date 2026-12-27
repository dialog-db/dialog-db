"""Draws each view through the YAML and compares its elements with the notation's."""
import json,re,subprocess,sys
from html.parser import HTMLParser
S=''+__import__('os').environ['TONK_DIR']+''
VOID={'input','br','img','hr'}
class P(HTMLParser):
    def __init__(s): super().__init__(); s.root=['',{},[]]; s.st=[s.root]
    def handle_starttag(s,t,a):
        n=[t,dict(a),[]]; s.st[-1][2].append(n)
        if t not in VOID: s.st.append(n)
    def handle_startendtag(s,t,a): s.st[-1][2].append([t,dict(a),[]])
    def handle_endtag(s,t):
        for i in range(len(s.st)-1,0,-1):
            if s.st[i][0]==t: del s.st[i:]; break
    def handle_data(s,d): s.st[-1][2].append(d)
SAY={'data-entity':'entity','data-text':'text','data-content-type':'content-type','data-copy-label':'copy-label','data-success-label':'success-label','data-error-label':'error-label'}
def tidy(n,yaml,top=True):
    t,a,ch=n; b={}
    for k,v in a.items():
        if k.startswith('on:') or k in('data-bound',): continue
        if not yaml: k=SAY.get(k,k)
        if k=='with' and ('@' not in (v or '')): continue
        if not yaml and v and v.startswith(':xyz.tonk'): v='tonk'+v.replace(':xyz.tonk','').replace('/','/' if k=='model' and v.count('.')==1 else ':',1) if False else v
        b[k.replace('html:','')]=re.sub(r'\s+',' ',v or '')
    out=[]
    for c in ch:
        if isinstance(c,str):
            c=re.sub(r'\s+',' ',c)
            if c.strip(): out.append(c.strip())
        elif c[0] in('style','script'): pass
        else:
            x=tidy(c,yaml,False)
            if x[0]=='tonk-component' and not x[1]: continue
            out.append(x)
    return [t,b,out]
def parse(h,y): p=P(); p.feed(h); return tidy(p.root,y)
def diff(a,b,at=''):
    if isinstance(a,str) or isinstance(b,str): return [] if a==b else [f'{at}: yaml {str(a)[:110]!r} port {str(b)[:110]!r}']
    r=[]
    if a[0]!=b[0]: return [f'{at}: yaml <{a[0]}> port <{b[0]}>']
    for k in sorted(set(a[1])|set(b[1])):
        if a[1].get(k)!=b[1].get(k): r.append(f'{at}/{a[0]}@{k}: yaml {str(a[1].get(k))[:90]!r} port {str(b[1].get(k))[:90]!r}')
    for i in range(max(len(a[2]),len(b[2]))):
        x=a[2][i] if i<len(a[2]) else None; y=b[2][i] if i<len(b[2]) else None
        if x is None or y is None: r.append(f'{at}/{a[0]}: yaml has {str(x)[:120]} port has {str(y)[:120]}')
        else: r+=diff(x,y,f'{at}/{a[0]}')
    return r
draws={}; cur=None
for l in open('draw.out'):
    if l.startswith('(select '): cur=l.strip(); draws[cur]=''
    elif cur: draws[cur]+=l
same=0
for key,facet,e,v in json.load(open('draw.json')):
    sel=f'(select ({e or "tonk:"+v} :{v}-view/{facet} {{:html ?h}}))'
    if key=='blank': 
        ids=json.loads(subprocess.run([S+'/tk/t.sh','--space','cmp','query','blank','--json'],capture_output=True,text=True).stdout); e=ids[0]['this']
    route=(f'{e}@{key}!{facet}' if e else key)
    p=subprocess.run([S+'/tk/t.sh','--space','cmp','render',route],capture_output=True,text=True)
    if p.returncode: print('RENDER',route,p.stderr[:200]); continue
    if '-v' in sys.argv: print(route,p.stdout[:3000])
    d=diff(parse(p.stdout,True),parse(draws[sel],False))
    if d: print('DIFF',route); [print('   ',x) for x in d[:8]]
    else: same+=1
print('same',same)
