"""Drafts the mechanical part of core.clj from core.yaml: a claim for each
attribute, a record for each concept and command. What needs a choice (names,
layers, rules) is said in the tables here and in the parts written by hand."""
import re, textwrap, yaml, collections
SRC='/home/user/tonk-labs/tonk/rust/tonk-core/assets/library/core.yaml'
class L(yaml.SafeLoader): pass
L.add_multi_constructor('!',lambda l,s,n: '')

HAND={
631:"""; Joins the repository name with its ready agent invitation.
(assert (?this :tonk/agent-invite {:name ?name :link ?link :account ?account})
  (?this :tonk/repository {:name ?name})
  (?this :tonk/agent-handoff-state {:status "ready" :link ?link :account ?account}))""",
1236:"""; Renames the repository from a rename-repository command
(induce {:when   #{(_ :tonk/rename-repository! {:subject ?this :name ?name})}
         :assert #{(?this :repo/name ?name)}})""",
1702:"""; The entity a name refers to.
(claim :name/referent :the db.name/referent :as entity)

; A name the library ships applies until the space points the name itself.
(induce {:when   #{(?this :seed/name! {:entity ?entity})
                   (unless (?this :name/referent _))}
         :assert #{(?this :name/referent ?entity)}})""",
1715:"""(assert (id:tonk/space :seed/name! {:entity :xyz.tonk/blank}))""",
1898:"""; A route the library ships applies where no route claims its path.
(induce {:when   #{(?this :seed/route! {:path ?path :concept ?concept})
                   (unless (_ :route/path ?path))}
         :assert #{(?this :route/path ?path :route/concept ?concept)}})""",
2195:"""(assert (tonk:route/shell :seed/route! {:path "/" :concept :xyz.tonk.workspace/shell}))""",
2199:"""(assert (tonk:route/adhoc :seed/route! {:path "/{*entity}@{*model}!{*view}" :concept :xyz.tonk.adhoc/route}))""",
2203:"""(assert (tonk:route/artifact :seed/route! {:path "/{*entity}@{*model}" :concept :xyz.tonk.artifact/route}))""",
2207:"""(assert (tonk:route/directory :seed/route! {:path "/{*model}" :concept :xyz.tonk.directory/route}))""",
2268:"""; A blob recorded with the legacy attributes is an asset.
(assert (?this :tonk/asset {:media-type ?type :name ?name})
  (?this :tonk/blob {:content-type ?type :name ?name}))""",
2275:"""; An asset is a blob, so views that render blobs render it.
(assert (?this :tonk/blob {:content-type ?type :name ?name})
  (?this :tonk/asset {:media-type ?type :name ?name}))""",
2926:"""; Every roster member is an account, named by its membership.
; An account may have several memberships of different names. The star keeps
; them all, and a read of `:member/account` gives the newest.
(assert (?account :member/account* {:name ?name})
  (_ :tonk/member {:member ?account :name ?name}))""",
3017:"""; Which component to install, `tonk:library/<name>`.
(claim :install-component/component* :the xyz.tonk.command.install-component/component :as entity)

; What the palette does with a field, `role:` of the YAML. A command here is one
; record and its fields are no attributes, so the role stands on the attribute
; the intent carries the value on. GAP: nothing ties that attribute to the
; command's field; the palette has to, by its name.
(claim :attribute/role :the tonk.dialog.intent.attribute/role :as text)
(assert (:xyz.tonk.command.install-component/component :attribute/role "object"))
(assert (:xyz.tonk.command.install-component/time :attribute/role "now"))

; A library component is one an install from the palette can name.
(assert (?intent :install-component/component* ?component)
  (?intent :tonk/intent {:command :xyz.tonk.library/install})
  (?component :library/component _))""",
3027:"""; The DID of the member to remove.
(claim :expel-member/member* :the xyz.tonk.command.expel-member/member :as entity)

(assert (:xyz.tonk.command.expel-member/member :attribute/role "object"))

; A member of this space is someone an expel from its palette can name.
(assert (?intent :expel-member/member* ?member)
  (?intent :tonk/intent {:command :xyz.tonk.member/expel})
  (?member :member/account _))""",
3211:"""; A followed command that lands starts its invocation.
(induce {:when   #{(?this :command/invoked {:at ?invoked :concept ?of})}
         :assert #{(?this :invocation/invoked ?invoked :in :session)
                   (?this :invocation/of ?of :in :session)}})""",
}
for line,frm,var,to in ((3218,'command/answered*','answered','invocation/answered'),(3227,'command/failed*','failed','invocation/failed'),(3236,'command/unhandled','unhandled','invocation/unhandled'),(3245,'command/progress','state','invocation/state')):
    HAND[line]="""; %s
(induce {:when   #{(?this :%s ?%s :in :channel)
                   (?this :tonk/invocation _)}
         :assert #{(?this :%s ?%s :in :session)}})"""%({3218:'A followed command a provider answered says so.',3227:'A followed command a provider failed says why.',3236:'A followed command no provider claimed says so.',3245:'A followed command keeps the state its provider last reported.'}[line],frm,var,to,var)
HAND[3254]="""; A state a provider reported keeps its words for the session.
(induce {:when   #{(?this :state/reported ?status :in :channel)}
         :assert #{(?this :state/status ?status :in :session)}})"""
lines=open(SRC).read().split('\n')
forms=[]
for i,l in enumerate(lines):
    m=re.match(r'^([\w/.-]+!?):(\s.*)?$',l)
    if m: forms.append((i,m.group(1),(m.group(2) or '').strip()))
TYPE={'text':'text','entity':'entity','boolean':'boolean','natural':'natural','natural:64':'natural','float':'float','float:64':'float','bytes':'any'}
SESSION=set('credential invitation tonk/agent-handoff-state tonk/agent-invite tonk:connection-invite-controls share/blocked tonk/sync site space/route workspace/shell directory/route artifact/route adhoc/route intent/expression intent intent/answer intent/reading state'.split())
import os
EVERY=bool(os.environ.get('EVERY'))
def layer_of(the,f):
    if EVERY and not re.match(r'dialog\.command/|xyz\.tonk\.command/',the): return ' :in _'
    if f.get('in') or re.match(r'dialog\.(branch|session|replica)/|xyz\.tonk\.(credential|agent-handoff|agent-invite|share|sync|site|state/status)|tonk\.dialog\.intent(/|\.expression|\.answer|\.reading)',the): return ' :in :session'
    if re.match(r'dialog\.command/|xyz\.tonk\.command/|xyz\.tonk\.state/reported',the): return ' :in :channel'
    return ''
COMMANDS={'tonk:agent-handoff','tonk:new-agent-invite'}
HEAD={'intent/expression':'tonk/expression','share/blocked':'tonk/share-blocked'}
attr={}; out=[]; claimed={}; report=collections.Counter(); choices=[]
def comment(t,ind=''):
    t=(t or '').strip()
    return ''.join(f'{ind}; {x}'.rstrip()+'\n' for x in t.split('\n')) if t else ''
def short(the):
    if '/' not in the: return '/'.join(the.split('.')[-2:])
    d,n=the.split('/'); return f"{d.split('.')[-1]}/{n}"
def claim(the,ty,many,desc):
    s=short(the)+('*' if many else '')
    if the in claimed:
        if claimed[the]!=(s,ty): choices.append(('one attribute, two types',the,claimed[the],(s,ty)))
        return claimed[the][0]
    if any(v[0]==s and k!=the for k,v in claimed.items()):
        s='/'.join(['-'.join(the.split('/')[0].split('.')[-2:]),the.split('/')[1]])+('*' if many else '')
    claimed[the]=(s,ty); out.append(comment(desc)+f'(claim :{s} :the {the} :as {ty})\n'); return s
def typ(f):
    a=f.get('as')
    if isinstance(a,dict): return '{text text}'
    return TYPE[a]
def full(anchor,this):
    n=(this or '').removeprefix('tonk:') if this and this.startswith('tonk:') else None
    n=n or anchor.lstrip('&').rstrip(':').removeprefix('tonk/')
    return 'xyz.tonk.'+n.replace('/','/') if '/' in n else 'xyz.tonk/'+n
index={}; HEADOF={}
for k,(i,w,a) in enumerate(forms):
    end=forms[k+1][0] if k+1<len(forms) else len(lines)
    body='\n'.join(lines[i+1:end]).replace('{[symbol]: text}','{symbol: text}')
    if w in ('view!','event!','element!'): report[w]+=1; continue
    if i+1 in HAND: out.append(HAND[i+1]+'\n'); report['by hand']+=1; continue
    if w=='rule!':
        out.append('; HAND rule line %d: %s\n'%(i+1,body.strip().split('\n')[0])); report[w]+=1; continue
    v=yaml.load(body,L) or {}
    name=a.lstrip('&').rstrip(':')
    if w=='attribute!':
        attr[name]=v; continue
    if w=='concept!' and v.get('this') not in COMMANDS:
        key=name or v['this']; rec=full(a,v.get('this')); req=v['with']; opt=v.get('maybe') or {}
        fields=[]
        for n,f,o in [(n,f,False) for n,f in req.items()]+[(n,f,True) for n,f in opt.items()]:
            if isinstance(f,str): f=attr[f]
            fields.append((n,claim(f['the'],typ(f),f.get('pick')==':all',f.get('description')),typ(f),o,layer_of(f['the'],f),f.get('pick')==':all',f['the']))
        if rec in [x[6] for x in fields] and len(fields)==1:
            report['a concept that is its one attribute']+=1; index[key]=(rec,fields); HEADOF[key]=(fields[0][1],False); out.append(f'; `{key}`: the claim `:{fields[0][1]}` above is the concept.\n'); continue
        if rec in claimed or rec in [x[6] for x in fields]:
            choices.append(('a concept named as an attribute is',rec)); rec+='-record'
        index[key]=(rec,fields)
        star='*' if any(x[5] or x[2]=='{text text}' for x in fields) else ''
        head=short(rec) if '.' in rec.split('/')[0].removeprefix('xyz.') else 'tonk/'+rec.split('/')[1]
        if head in [c[0].rstrip('*') for c in claimed.values()]: choices.append(('a short name taken',head)); head='tonk/'+head.replace('/','-')
        head=HEAD.get(key,head); HEADOF[key]=(head+star,True)
        tys=' '.join(f":{n} {'(option '+t+')' if o else t}" for n,_,t,o,*_ in fields)
        hs=' '.join(f":{n} {'(option ?'+n+')' if o else '{?in-'+n+' ?'+n+'}' if t=='{text text}' else '?'+n}" for n,_,t,o,*_ in fields)
        ps='\n'.join(f"  (?this :{c} {'(option ?'+n+')' if o else '{?in-'+n+' ?'+n+'}' if t=='{text text}' else '?'+n}{l})" for n,c,t,o,l,*_ in fields)
        out.append(comment(v.get('description'))+f'(claim :{head}{star} :the {rec} :as {{{tys}}})\n(assert (?this :{head}{star} {{{hs}}})\n{ps})\n'); report['concept']+=1
        continue
    if w=='command!' or (v.get('this') in COMMANDS):
        rec=full(a,v.get('this')); fs=[(n,attr[f] if isinstance(f,str) else f,o) for o,part in ((False,'with'),(True,'maybe')) for n,f in (v.get(part) or {}).items()]
        head=short(rec) if '.' in rec.split('/')[0].removeprefix('xyz.') else 'tonk/'+rec.split('/')[1]
        said=(v.get('description') or '').strip()+'\n'+'\n'.join(f"  :{n} - {' '.join((f.get('description') or '').split())}" for n,f,_ in fs)
        tys=' '.join(f":{n} {'(option '+typ(f)+')' if o else typ(f)}" for n,f,o in fs)
        out.append(comment(said)+f'(claim :{head} :the {rec} :as {{{tys}}})\n')
        for word in v.get('action') or []: out.append(f'(assert (:{rec} :action/name* "{word}"))\n')
        report['command']+=1; continue
    if w=='library/component!': out.append(f'(assert ({v["this"]} :component/name "{v["name"]}"))\n'); report['component']+=1; continue
    out.append(f'; HAND {w} {a} line {i+1}: {(v.get("description") or str(v))}\n'); report[w]+=1
text='\n'.join(out)
if EVERY: text='\n\n'.join(x if '(induce' in x else x.replace(':in :session',':in _') for x in text.split('\n\n'))
text=re.sub(r'\(claim :tonk/element\*.*?\n\n','''; GAP: a member of a record that is a keyed collection, `method`, `getter`,
; `setter` and `attribute`: each is read through its own claim above.
(claim :tonk/element :the xyz.tonk/element :as {:description text})
(assert (?this :tonk/element {:description ?description})
  (?this :element/description ?description))

''',text,flags=re.S)
# GAP: an attribute named `of` has no claim.
text=text.replace('(claim :invocation/of :the xyz.tonk.invocation/of ','; GAP: the attribute is `xyz.tonk.invocation/of`, and no claim may name one\n; whose name is `of`.\n(claim :invocation/of :the xyz.tonk.invocation/command ')
open(os.environ.get('OUT','/tmp/port-2085/port/lib/core.clj'),'w').write("; core: from tonk's rust/tonk-core/assets/library/core.yaml at 1d7b904, without\n; its 29 views, 8 events and 5 elements.\n;\n; How it is written:\n; - A concept is a relation of its own, named in full after its pin: `this:\n;   tonk:seed/install` is `xyz.tonk.seed/install`, and `tonk:site` is\n;   `xyz.tonk/site`. A route or a command is named by that name as a value.\n; - A concept of one field that is its attribute's own name, `invocation/answered`,\n;   is the claim alone.\n; - A command is one record in the channel, `:member/expel!`, where the YAML's is\n;   a fact for each field.\n; - What the worker writes into the session is read `:in :session`. The YAML's\n;   fields say no layer and read every one; a premise here that says none reads\n;   `:memory` alone, and answers no row where the fact is in the session.\n; - `; GAP:` marks what has no spelling or answers otherwise.\n\n"+text)
print(report); print(*choices,sep='\n')
