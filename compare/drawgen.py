"""Writes the facts and the draws of `draw.rs` for each view."""
import cmp as c, re, json
V='''invitation ui;tonk/agent-handoff-state ui agent-handoff-state;share/blocked ui share-blocked;tonk/agent-invite ui agent-invite;member ui;tonk/repository ui repository;tonk/repository label repository;tonk/repository title repository;inspector ui;portal ui;component ui;site ui;space/route ui space-route;workspace/shell ui workspace-shell;directory/route ui directory-route;artifact/route ui artifact-route;adhoc/route ui adhoc-route;blob ui;asset ui;member/account label account;library/component label library-component;state label;agent-connection ui;blank ui'''
views=[(x+[x[0]])[:3] for x in (y.split() for y in V.split(';'))]
out=[];draws=[]
for key,(rec,fs) in c.index.items():
    if key in [v[0] for v in views] and key!='blank':
        for i,(n,cl,t,o,l,m,the) in enumerate(fs): out.append(f'> (assert (full:{re.sub("[^a-z0-9]","-",key)} :{c.attrs[the][0]} {c.val(t,i+1)}{l}))')
for r in (0,1):
    for l in open(c.D+f'cmp{r}.txt'):
        if re.search(r'\((?!full)\w+:(member|agent-connection|component) ',l): out.append('> '+l[2:].strip())
out.append('> '+' '.join(f'(assert (s:9 :site/{k} {v} :in :session))' for k,v in dict(path='"/p"',anchor='"a"',space='"sp"',branch='"main"',replica='v:1',route='v:3',concept=':xyz.tonk.space/route',model='"inspector"',entity='full:inspector',view='"ui"',repo='"r"',**{'branch-entity':'v:2','profile-branch':'"pb"'}).items()))
for key,facet,v in views:
    e='full:'+re.sub('[^a-z0-9]','-',key) if key!='blank' else '?t'
    if v in('site','directory-route','artifact-route','adhoc-route'): e='s:9'
    out.append(f'= (select ({e} :{v}-view/{facet} {{:html ?h}}))'); draws.append((key,facet,e,v))
for v in ('member','agent-connection','component','inspector'): out.append(f'= (select (tonk:{v} :{v}-view/directory {{:html ?h}}))'); draws.append((v,'directory',None,v))
open(c.D+'draw.txt','w').write('\n'.join(out)+'\n'); json.dump(draws,open(c.D+'draw.json','w'))
