"""Drafts lib/profile-views.clj, its styles and its elements from profile.yaml."""
import re,sys,yaml,os
from html.parser import HTMLParser
S='/tmp/port-2085/port/'
P='/home/user/tonk-labs/tonk/rust/tonk-core/assets/library/profile.yaml'
class Y(yaml.SafeLoader): pass
Y.add_constructor('!include/text',lambda l,n:'INCLUDE '+l.construct_scalar(n))
Y.add_constructor('tag:yaml.org,2002:value',lambda l,n:l.construct_scalar(n))
L=open(P).read().split('\n')
def blocks(kind):
    for i,l in enumerate(L):
        if l.startswith(kind+'!:'):
            j=i+1
            while j<len(L) and (not L[j].strip() or L[j][0] in ' '): j+=1
            yield i+1,l,'\n'.join(['x:']+L[i+1:j])
def load(b): return yaml.load(re.sub(r'(?m)^( +)(\w+): (\S*: \S*)$',r'\1\2: "\3"',b) if False else b,Y)['x']
# the record each model is, and what of it may be absent
MODEL={'space':'tonk/space','tonk:space':'tonk/space','tonk:join/status':'join/status','tonk:join/failure':'join/failure','tonk:site':'tonk/site','tonk:profile/row':'profile/row','tonk:account/registered':'account/registered','tonk:account/name':'account/name','tonk:account/active':'account/active','recovery/phrase':'recovery/phrase','recovery:phrase':'recovery/phrase','tonk:account/passkey':'account/passkey','tonk:hub':'tonk/hub','tonk:join/route':'join/route','tonk:inspector/route':'inspector/route','tonk:seed/route':'seed/route','tonk:repository':'tonk/repository','tonk:space/missing-branch':'space/missing-branch','tonk:space/chrome':'space/chrome','tonk:not-found':'tonk/not-found','tonk:account/linking':'account/linking','account/link':'account/link','state:account-link':'account/link','tonk:account/status':'account/status','state:ceremony':'ceremony/status','space/owned':'space/owned','tonk:space/owned':'space/owned','agent':'tonk/agent','tonk:state':'tonk/state'}
def the(m):
    n=MODEL[m]; a,b=n.split('/'); return f'xyz.tonk/{b}' if a=='tonk' else f'xyz.tonk.{a}/{b}'
prof=open(S+'lib/profile.clj').read()
def fields(rec):
    m=re.search(r'\(claim :'+re.escape(rec)+r' :the \S+ :as \{([^}]*)\}',prof)
    if not m: return None
    return {k:(bool(o),t) for k,o,t in re.findall(r':([\w-]+) (\(option )?([\w]+)',m[1])}
EV={'switch-profile':('click',True,':tonk/switch-profile! {:handle ?name :time .timeStamp}'),
 'add-passkey':('click',True,':tonk/add-passkey! {:account tonk:add-passkey}'),
 'add-recovery-phrase':('click',True,':tonk/add-recovery-phrase! {:account tonk:add-recovery-phrase}'),
 'delete-account':('click',True,':tonk/delete-account! {:email ?email}'),
 'sign-out':('click',True,':tonk/sign-out! {:time .timeStamp}'),
 'authorize-device':('authorize-device',False,':tonk/authorize-device! {:audience .detail.audience :callback .detail.callback :name .detail.name :expected-account .detail.expected-account}'),
 'sign-in-via':('sign-in-via',False,':tonk/sign-in-via! {:via .detail.via}'),
 'finish-sign-in-via':('sign-in-via-return',False,':tonk/finish-sign-in-via! {:url .detail.href}'),
 'join':('mount',False,':tonk/join! {:url .detail.href}'),
 'branch-create':('submit',True,':space/create-branch! {:space ?space-repo :name ?space-branch :base .submitter.value :site ?this}')}
VOID={'link','img','input','br','hr','path'}
RENAME={'entity':'data-entity','text':'data-text',('command-palette','profile'):'data-profile'}
def q(s): return '"'+s.replace('\\','\\\\').replace('"','\\"')+'"'
class T(HTMLParser):
    def __init__(s): super().__init__(convert_charrefs=True); s.root=['',{},[]]; s.st=[s.root]; s.css=[]; s.instyle=False
    def handle_starttag(s,t,a):
        if t=='style': s.instyle=True; return
        n=[t,a,[]]; s.st[-1][2].append(n)
        if t not in VOID: s.st.append(n)
    def handle_startendtag(s,t,a): s.st[-1][2].append([t,a,[]])
    def handle_endtag(s,t):
        if t=='style': s.instyle=False; return
        if t in VOID: return
        assert s.st[-1][0]==t,(s.st[-1][0],t,s.getpos()); s.st.pop()
    def handle_data(s,d):
        if s.instyle: s.css.append(d); return
        if s.st[-1][2] and isinstance(s.st[-1][2][-1],str): s.st[-1][2][-1]+=d
        else: s.st[-1][2].append(d)
INLINE={'span','a','code','strong','small','button','b','i','svg','input','select','tonk-icon','tonk-display','label','img'}
class V:
    def __init__(v): v.used=set()
    def var(v,n):
        n={'this':'this'}.get(n,n); v.used.add(n); return '?'+n
    def value(v,x):
        parts=[p for p in re.split(r'(\{[\w-]+\})',x) if p!='']
        out=[v.var(p[1:-1]) if re.fullmatch(r'\{[\w-]+\}',p) else q(p) for p in parts]
        return out
    def attrs(v,t,a):
        o=[]
        for k,x in a:
            if k.startswith('on:'):
                e,pd,c=EV[k[3:]]; v.used|=set(re.findall(r'\?([\w-]+)',c))
                o.append(f':on{e} '+(f'{{:assert ({c}) :prevent-default true}}' if pd else f'({c})')); continue
            if k.startswith('html:'): k=k[5:]
            if t=='tonk-display' and k=='model' and not x.startswith('{'): o.append(':model :'+the(x)); continue
            k=RENAME.get((t,k),RENAME.get(k,k))
            if x is None: o.append(f':{k} true'); continue
            p=v.value(x)
            o.append(f':{k} '+('""' if not p else p[0] if len(p)==1 else '['+' '.join(p)+']'))
        return o
    def node(v,n,ind):
        if isinstance(n,str): return ' '.join(v.value(n))
        t,a,ch=n
        if t=='link': return None
        if t=='svg':
            d=dict(a); return '[:tonk-icon {:class '+q(d.get('class',''))+' :data-name '+q('logo' if '202' in d['viewbox'] else 'right' if any('l4 4-4 4' in dict(c[1]).get('d','') for c in ch if not isinstance(c,str)) else 'down')+(' :role "img" :aria-label "Tonk"' if d.get('role') else ' :aria-hidden "true"')+'}]'
        at=v.attrs(t,a); head=f'[:{t}'; pad=ind+2
        if at:
            one=' {'+' '.join(at)+'}'
            if len(head)+len(one)+ind>104:
                one=' {'+('\n'+' '*(ind+len(head)+2)).join(at)+'}'
            head+=one
        kids=[]
        for i,c in enumerate(ch):
            if isinstance(c,str):
                x=re.sub(r'\s+',' ',c)
                if x==' ':
                    pr=[k for k in ch[:i] if not isinstance(k,str)]; nx=[k for k in ch[i+1:] if not isinstance(k,str)]
                    if not pr or not nx or pr[-1][0] not in INLINE or nx[0][0] not in INLINE or '\n' in c: continue
                if i==0: x=x.lstrip()
                if i==len(ch)-1: x=x.rstrip()
                if not x: continue
                kids.append(v.node(x,pad))
            else:
                k=v.node(c,pad)
                if k: kids.append(k)
        if not kids: return head+']'
        flat=' '.join(kids)
        if '\n' not in head and '\n' not in flat and len(head)+len(flat)+ind<100: return head+' '+flat+']'
        return head+('\n'+' '*pad)+('\n'+' '*pad).join(kids)+']'
if __name__=='__main__':
    out=[]; css=[]; claimed=set()
    # facets that repeat rows within a wrapper: the element that is a row
    WRAP={('space','directory'):'space-card',('tonk:join/status','directory'):'join-status',('tonk:profile/row','directory'):'account-menu__row'}
    def find(n,cls):
        for i,c in enumerate(n[2]):
            if isinstance(c,str): continue
            if cls in (dict(c[1]).get('class') or '').split(): return n,i
            r=find(c,cls)
            if r: return r
    NAMES={}
    for ln,h,b in blocks('view'):
        d=load(b); this=d['this']; this=this if isinstance(this,str) else ':'.join(*this.items())
        rec=MODEL[this]
        for k,x in (d.get('style') or {}).items():
            css.append(f'/* :{rec} style {k}, profile.yaml {ln} */\n'+(f'/* {x}: that file, as it is */' if x.startswith('INCLUDE') else x.rstrip()))
        f0=fields(rec)
        for facet,tpl in d['show'].items():
            rel=f"{rec.replace('tonk/','').replace('/','-')}-view/{facet}"
            lead,name=rel.split('/')
            p=T(); p.feed(tpl); p.close()
            if p.css: css.append(f'/* :{rel}, profile.yaml {ln} */\n'+'\n'.join(re.sub(r'(?m)^ {0,8}','',c).strip('\n') for c in p.css))
            kids=[c for c in p.root[2] if not isinstance(c,str) or c.strip()]
            v=V(); w=WRAP.get((this,facet)); note=''
            if len(kids)==1 and isinstance(kids[0],str): body=f'[:span {v.node(kids[0].strip(),0)}]'
            elif len(kids)>1: body=v.node(['div',[('class',lead)],kids],11)
            elif w and not w in (dict(kids[0][1]).get('class') or '').split():
                par,i=find(kids[0],w); row=par[2][i]; r=v.node(row,17); par[2][i]='\x00'; o=V(); body=o.node(kids[0],11).replace('"\x00"','... #{'+r+'}').replace(q(' \x00 '),'... #{'+r+'}')
                assert '\x00' not in body,body
                v.used|=o.used
            else: body=v.node(kids[0],11)
            subj='?this' if not w else 'tonk:'+rec.replace('tonk/','')
            pr=[]; used=v.used-{'this'}
            if f0 is None: pr.append(f'(?this :{rec} '+(f"?{rec.split('/')[1]}" if used else '_')+(' :in :session' if rec in('join/status','account/linking') else '')+')')
            else:
                bind=[]; co=[]
                for u in sorted(used,key=lambda u:list(f0).index(u)):
                    if f0[u][0]:
                        bind.append(f':{u} (option ?{u}-)'); co.append(f'({{:source ?{u}- :fallback {"false" if f0[u][1]=="boolean" else chr(34)*2}}} coalesce ?{u})')
                    else: bind.append(f':{u} ?{u}')
                pr.append(f'(?this :{rec} '+('{'+' '.join(bind)+'}' if bind else '_')+')'); pr+=co
            out.append(f'; YAML {ln}, `{facet}`.\n(claim :{rel} :the xyz.tonk.{lead.replace("-view","")}.view/{name} :as {{:html any}})\n\n(view/html ({subj} :{rel} ?view)\n  '+'\n  '.join(pr)+f'\n  (?view = {body}))\n')
    head=open(S+'t2/pvhead.txt').read()
    open(S+'lib/profile-views.clj','w').write(head+'\n'.join(out))
    open(S+'lib/profile-views.css','w').write("/* The styles of the views in profile-views.clj, taken out of tonk's profile.yaml\n   at 1d7b904, for the app to load once. */\n\n"+'\n\n'.join(css)+'\n')
    print(len(out),'views',len(css),'styles')
