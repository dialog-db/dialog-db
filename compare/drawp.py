import re,json,subprocess,sys
sys.path.insert(0,'.')
import cmpp as c
exec(open('drawcmp.py').read().split("draws={}")[0])
import viewp as W
VOID|={'link','path'}
def bare(n):
    if n[0]=='tonk-display': return [n[0],n[1],[]]
    return [n[0],n[1],[bare(x) if not isinstance(x,str) else x for x in n[2]]]
def rows(n):
    k=[x if isinstance(x,str) else rows(x) for x in n[2]]
    if k and all(not isinstance(x,str) and 'data-id' in x[1] for x in k): k.sort(key=lambda x:x[1]['data-id'])
    return [n[0],n[1],k]
def fix(n):
    t,a,ch=n; o=[]
    for x in ch:
        if isinstance(x,str): o.append(x); continue
        if x[0]=='link': continue
        if x[0]=='svg':
            d=''.join(p[1].get('d','') for p in x[2]); b={k:v for k,v in x[1].items() if k in('class','role','aria-label','aria-hidden')}
            b['data-name']='logo' if len(d)>200 else 'right' if 'l4 4-4 4' in d else 'down'; o.append(['tonk-icon',b,[]]); continue
        if x[0]=='tonk-display' and x[1].get('model') in W.MODEL: x[1]['model']=':'+W.the(x[1]['model'])
        if x[0]=='command-palette': x[1]['data-profile']=x[1].pop('profile')
        o.append(fix(x))
    return [t,a,o]
def known(x):
    import re
    m=re.search(r"yaml '?(.*?)'? port '?(.*?)'?$",x); a,b=m.groups() if m else ('','')
    return (re.search('@data-(pinned|active)',x) and (a,b) in (('None','false'),('','true'),('{active}','true'))) or a.replace(':','%3A')==b.replace(':','%3A') or a=='{founded-at}' or (a,b)==('None','')
vs=re.findall(r'\(claim :(\S+-view/\S+) .*?\(view/html \((\S+) .*?\(\?this :([\w/-]+) ',open('lib/profile-views.clj').read(),re.S)
key={h:k for k,(h,r) in c.HEADOF.items()}
sel=[];f=[]
for v,subj,rec in vs:
    k=key.get(rec); 
    e='s:9' if rec in('space/chrome','tonk/site') else 'full:'+re.sub('[^a-z0-9]','-',k) if k else 'full:x'
    sel.append((v,subj,k,e))
E2=dict(re.findall(r'(\S+) (\S+)',''))
lines=open('pf/cmp0.txt').read().split('\n')
f=[l for l in lines+open('pf/cmp1.txt').read().split('\n') if re.match(r'\+ \(assert \((full:\S+|\w+:(space|join-status|profile-row)) ',l)]
extra=['> (assert (full:space :space/name "w6"))'] 
for x,y in [('id', '"did:key:z6Mk6rTjZMX9iwNnrLf2Qs7CeutTEUsweQUDQVJz7ivb5uxq"'), ('space-repo', '"did:key:z6Mk6rTjZMX9iwNnrLf2Qs7CeutTEUsweQUDQVJz7ivb5uxq"'), ('space-branch', '"main"'), ('profile-branch', '"main"'), ('rest', '"/a"'), ('path', '"/p"'), ('anchor', '"a"'), ('space', '"sp"'), ('branch', '"main"'), ('branch-entity', 'v:5'), ('replica', 'v:7'), ('route', 'v:8'), ('concept', ':xyz.tonk/not-found')]: f.append(f'+ (assert (s:9 :site/{x} {y} :in :session))')
f=[re.sub(r'(:(?:join/status|account/linking) [^()]*)\)\)',r'\1 :in :session))',l) for l in f]
sels=[f'= (select ({e if s=="?this" else s} :{v} {{:html ?h}}))' for v,s,k,e in sel]
open('pf/draw.txt','w').write('\n'.join(['> '+x for l in f for x in re.findall(r'\(assert \([^()]*\)\)',l)]+sels)+'\n')
S1=S+'/port/'
r=subprocess.run(f'python3 one.py all pf/every.clj lib/profile-views.clj >/dev/null; python3 chk.py pf/every.clj lib/profile-views.clj > pf/v.lines; {S}/z-draw2 pf/v.lines pf/draw.txt > pf/draw.out',shell=True,cwd=S1,capture_output=True,text=True); print(r.stderr[-300:])
draws={};cur=None
for l in open('pf/draw.out'):
    if l.startswith('(select '): cur=l.strip(); draws[cur]=''
    elif l.startswith('ERR') or l.startswith('REFUSED'): print(l[:200])
    elif cur: draws[cur]+=l
same=0
for (v,s,k,e),q in zip(sel,sels):
    facet=v.split('/')[1]; route=f'{k}!{facet}' if s!='?this' else f'{e}@{k}!{facet}'
    p=subprocess.run(['bash',S+'/port/pf/t.sh','--space','pg','render',route],capture_output=True,text=True)
    if p.returncode or not p.stdout.strip(): print('RENDER',route,p.stderr[:200]); continue
    if v in sys.argv: print(p.stdout[:3000]); print(draws[q[2:]][:3000])
    port=rows(bare(parse(draws[q[2:]],False)))
    if port[2] and port[2][0][1].get('class')=='space-chrome-view': port[2]=port[2][0][2]
    y=rows(bare(fix(parse(p.stdout,True)))); d=[x for x in diff(y,port) if not known(x)]
    if d: print('DIFF',v,route,len(d)); [print('   ',x[:260]) for x in d[:6]]
    else: same+=1
print('same',same,'of',len(sel))
