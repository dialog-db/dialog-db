#!/usr/bin/env python3
"""Pages in shapes the generator does not draw, checked by what the definition says of any page."""
import itertools,random,re,subprocess,sys,os
V=os.path.dirname(os.path.abspath(__file__))
random.seed(int(sys.argv[1]) if len(sys.argv)>1 else 1)
BIN=os.environ.get('BIN',V+'/suite')
# name: (premises, view, sibling views to compare, condition that every thing meets)
L=lambda inner:'[:div ... #{'+inner+'}]'
S={
 'three deep':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/has* ?c)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L(f"[:p [:b ?b] {L("[:p [:b ?c]]")}]")}]")}{x}]'),
 'three deep, middle shows nothing':(['(?p :s/has* ?a)','(?a :s/by ?b)','(?b :s/has* ?c)','(?c :s/has* ?d)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L(f"[:p [:b ?c] {L("[:p [:b ?d]]")}]")}]")}{x}]'),
 'three deep, inner tied to outer':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/has* ?c)','(?a :s/by ?c)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L(f"[:p [:b ?b] {L("[:p [:b ?c]]")}]")}]")}{x}]'),
 'one list in two places':(['(?p :s/has* ?a)','(?a :s/has* ?b)'],lambda x:f'[:main {L("[:p [:b ?a]]")} [:section {L("[:p [:b ?a]]")}]{x}]'),
 'one list inside and beside':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?p :s/has* ?b)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")} {L("[:p [:b ?b]]")}{x}]'),
 'two lists tied beside':(['(?p :s/has* ?a)','(?p :s/one ?r)','(?r :s/has* ?b)','(?a :s/by ?b)'],lambda x:f'[:main {L("[:p [:b ?a]]")} {L("[:p [:b ?b]]")}{x}]'),
 'two lists tied, nested apart':(['(?p :s/has* ?a)','(?a :s/has* ?c)','(?p :s/has* ?b)','(?b :s/has* ?d)','(?c :s/by ?d)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?c]]")}]")} {L(f"[:p [:b ?b] {L("[:p [:b ?d]]")}]")}{x}]'),
 'unless at the row':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(unless (?a :s/tag* "r"))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'unless of the inner':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(unless (?b :s/tag* "r"))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'unless between them':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(unless (?b :s/by ?a))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'unless between far ones':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/has* ?c)','(unless (?c :s/by ?a))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L(f"[:p [:b ?b] {L("[:p [:b ?c]]")}]")}]")}{x}]'),
 'option at the row':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?a :s/name (option ?m))','({:source ?m :fallback "none"} coalesce ?n)'],lambda x:f'[:main {L(f"[:p [:b ?a] [:i ?n] {L("[:p [:b ?b]]")}]")}{x}]'),
 'option of the inner':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/name (option ?m))','({:source ?m :fallback "none"} coalesce ?n)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b] [:i ?n]]")}]")}{x}]'),
 'option between':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/by (option ?m))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'determined between':(['(?p :s/one ?r)','(?r :s/has* ?a)','(?a :s/by ?w)','(?w :s/has* ?b)'],lambda x:f'[:main [:b ?r] {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'back to the page thing':(['(?p :s/one ?r)','(?r :s/has* ?a)','(?a :s/has* ?b)','(?b :s/by ?r)'],lambda x:f'[:main [:b ?r] {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
}
K=lambda k,inner:'[:div ... {'+k+' '+inner+'}]'
S.update({
 'keyed three deep':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/has* ?c)'],lambda x:f'[:main {K("?a",f"[:p [:b ?a] {K('?b',f'[:p [:b ?b] {L("[:p [:b ?c]]")}]')}]")}{x}]'),
 'unless between lists beside':(['(?p :s/has* ?a)','(?p :s/one ?r)','(?r :s/has* ?b)','(unless (?a :s/by ?b))'],lambda x:f'[:main {L("[:p [:b ?a]]")} {L("[:p [:b ?b]]")}{x}]'),
 'unless of the page thing in a row':(['(?p :s/one ?r)','(?p :s/has* ?a)','(?a :s/has* ?b)','(unless (?r :s/has* ?a))'],lambda x:f'[:main [:b ?r] {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'unless of a determined thing':(['(?p :s/has* ?a)','(?a :s/by ?w)','(?a :s/has* ?b)','(unless (?w :s/tag* "r"))'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")}{x}]'),
 'determined thing written too':(['(?p :s/has* ?a)','(?a :s/by ?w)','(?a :s/has* ?b)','(unless (?w :s/tag* "r"))'],lambda x:f'[:main {L(f"[:p [:b ?a] [:b ?w] {L("[:p [:b ?b]]")}]")}{x}]'),
 'two lists in a row, tied':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?a :s/by ?w)','(?w :s/has* ?c)','(?b :s/by ?c)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")} {L("[:p [:b ?c]]")}]")}{x}]'),
 'list within within beside a list':(['(?p :s/has* ?a)','(?a :s/has* ?b)','(?b :s/has* ?c)','(?a :s/has* ?d)','(?d :s/by ?c)'],lambda x:f'[:main {L(f"[:p [:b ?a] {L(f"[:p [:b ?b] {L("[:p [:b ?c]]")}]")} {L("[:p [:b ?d]]")}]")}{x}]'),
 'inner list in both a row and the page':(['(?p :s/one ?r)','(?r :s/has* ?a)','(?r :s/has* ?b)','(?a :s/by ?b)'],lambda x:f'[:main [:b ?r] {L(f"[:p [:b ?a] {L("[:p [:b ?b]]")}]")} {L("[:p [:b ?b]]")}{x}]'),
})
for k,(ps,v) in list(S.items()): S[k]=(['(?p :s/title _)']+ps,v)
BESIDE=(['(?p :s/has* ?z)','(?z :s/name ?zn)'],' '+L('[:p [:b ?zn]]'))
def expect(name,fs):
    has={};by={};nm={};red=set();one=None
    for f in fs:
        a,r,o=f[1:-1].split(' ',2)
        if r==':s/has*': has.setdefault(a,set()).add(o)
        elif r==':s/by': by[a]=o
        elif r==':s/name': nm[a]=o.strip('"')
        elif r==':s/tag*': red.add(a)
        elif r==':s/one': one=o
    H=lambda x:sorted(has.get(x,())); P=H('page:1')
    B=lambda x:f'<b>{x}</>'
    D=lambda rows:'<div>'+''.join(sorted(rows))+'</>'
    R=lambda *k:'<p>'+''.join(k)+'</>'
    M=lambda *k:'<main>'+''.join(k)+'</>'
    I=lambda x:'<i>'+nm.get(x,'none')+'</>'
    if name=='three deep': return M(D(R(B(a),D(R(B(b),D(R(B(c)) for c in H(b))) for b in H(a))) for a in P))
    if name=='three deep, middle shows nothing': return M(D(R(B(a),D(R(B(c),D(R(B(d)) for d in H(c))) for c in H(by.get(a)))) for a in P))
    if name=='three deep, inner tied to outer': return M(D(R(B(a),D(R(B(b),D(R(B(c)) for c in H(b) if by.get(a)==c)) for b in H(a))) for a in P))
    if name=='keyed three deep': return expect('three deep',fs)
    if name=='unless between lists beside': return None
    if name=='unless of the page thing in a row': return M(B(one),D(R(B(a),D(R(B(b)) for b in H(a))) for a in P if a not in H(one)))
    if name=='unless of a determined thing': return M(D(R(B(a),D(R(B(b)) for b in H(a))) for a in P if a in by and by[a] not in red))
    if name=='determined thing written too': return M(D(R(B(a),B(by[a]),D(R(B(b)) for b in H(a))) for a in P if a in by and by[a] not in red))
    if name=='two lists in a row, tied': return M(D(R(B(a),D(R(B(b)) for b in H(a) if by.get(b) in H(by.get(a))),D(R(B(c)) for c in H(by.get(a)) if any(by.get(b)==c for b in H(a)))) for a in P))
    if name=='list within within beside a list': return None
    if name=='inner list in both a row and the page': return M(B(one),D(R(B(a),D(R(B(b)) for b in H(one) if by.get(a)==b)) for a in H(one)),D(R(B(b)) for b in H(one) if any(by.get(a)==b for a in H(one))))
    if name=='one list in two places': return M(D(R(B(a)) for a in P),'<section>'+D(R(B(a)) for a in P)+'</>')
    if name=='one list inside and beside': return M(D(R(B(a),D(R(B(b)) for b in H(a) if b in P)) for a in P),D(R(B(b)) for b in P if any(b in H(a) for a in P)))
    if name=='two lists tied beside': return M(D(R(B(a)) for a in P if by.get(a) in H(one)),D(R(B(b)) for b in H(one) if any(by.get(a)==b for a in P)))
    if name=='two lists tied, nested apart':
        cs={c for a in P for c in H(a)}; ds={d for b in P for d in H(b)}
        return M(D(R(B(a),D(R(B(c)) for c in H(a) if by.get(c) in ds)) for a in P),D(R(B(b),D(R(B(d)) for d in H(b) if any(by.get(c)==d for c in cs))) for b in P))
    if name=='unless at the row': return M(D(R(B(a),D(R(B(b)) for b in H(a))) for a in P if a not in red))
    if name=='unless of the inner': return M(D(R(B(a),D(R(B(b)) for b in H(a) if b not in red)) for a in P))
    if name=='unless between them': return M(D(R(B(a),D(R(B(b)) for b in H(a) if by.get(b)!=a)) for a in P))
    if name=='unless between far ones': return M(D(R(B(a),D(R(B(b),D(R(B(c)) for c in H(b) if by.get(c)!=a)) for b in H(a))) for a in P))
    if name=='option at the row': return M(D(R(B(a),I(a),D(R(B(b)) for b in H(a))) for a in P))
    if name=='option of the inner': return M(D(R(B(a),D(R(B(b),I(b)) for b in H(a))) for a in P))
    if name=='option between': return M(D(R(B(a),D(R(B(b)) for b in H(a))) for a in P))
    if name=='determined between': return M(B(one),D(R(B(a),D(R(B(b)) for b in H(by.get(a)))) for a in H(one)))
    if name=='back to the page thing': return M(B(one),D(R(B(a),D(R(B(b)) for b in H(a) if by.get(b)==one)) for a in H(one)))
def facts(total):
    f={'(page:1 :s/title "Home")'}
    es=[f'e:{i}' for i in range(5)]
    f.add(f'(page:1 :s/one {random.choice(es)})')
    for e in ['page:1']+es:
        for o in es:
            if random.random()<(.7 if e=='page:1' else .35): f.add(f'({e} :s/has* {o})')
    for e in es:
        if total or random.random()<.8: f.add(f'({e} :s/by {random.choice(es)})')
        if random.random()<.7: f.add(f'({e} :s/name "n{e[2:]}")')
        if random.random()<.4: f.add(f'({e} :s/tag* "r")')
        f.add(f'({e} :s/kind "k")')
    return sorted(f)
def run(fs,pages):
    p=f'{V}/page.{os.getpid()}.txt'
    open(p,'w').write(' '.join(f'(assert {f})' for f in fs)+'\n'+'\n'.join(pages)+'\n')
    o=subprocess.run([BIN,'zy_file','--nocapture'],env={'ZY_FILE':p,'PATH':'/usr/bin','RUST_MIN_STACK':'33554432'},capture_output=True,text=True,cwd=os.environ.get('CRATE','rust/dialog-notation'))
    r=re.split(r'^B ',o.stdout,flags=re.M)[1:]
    r=[x.split('\n   ',1)[1].split('\n')[0] for x in r]
    if len(r)!=len(pages): print('SHORT',len(r),len(pages),o.stdout[-500:],o.stderr[-300:]); sys.exit(1)
    return r
def canon(h):
    # the order of rows is not compared
    def node(i):
        j=h.index('>',i); tag=h[i:j+1]; i=j+1; kids=[]
        if tag.endswith('/>'): return tag,i
        while not h.startswith('</',i):
            if h[i]=='<': k,i=node(i); kids.append(k)
            else: j=h.index('<',i); kids.append(h[i:j]); i=j
        i=h.index('>',i)+1
        tag=re.sub(r' (id|key|data-[a-z-]*)="[^"]*"','',tag)
        return tag+''.join(sorted(kids) if tag.startswith('<div') else kids)+'</>',i
    if not h.startswith('<'): return h
    return node(0)[0]
bad={}
def note(kind,name,*w):
    bad[(name,kind)]=bad.get((name,kind),0)+1
    if bad[(name,kind)]<=1: print(kind,'|',name,'|',*w,sep='\n   ')
rounds=int(sys.argv[2]) if len(sys.argv)>2 else 6
say=lambda ps,v:' '.join(ps)+f' (?view = {v})'
n=0; shown={}
for r in range(rounds):
    total=r%2==0; fs=facts(total)
    for name,(ps,v) in S.items():
        orders=list(itertools.permutations(ps)); random.shuffle(orders); orders=[tuple(ps)]+orders[:23]
        pages=[say(o,v('')) for o in orders]
        # a condition everything met: each entity variable
        vs=sorted({x for p in ps for x in re.findall(r'\?[a-z]\b',p)}-{'?p','?n','?m'})
        conds=[say(list(ps)+[f'({x} :s/kind _)'],v('')) for x in vs]
        beside=[say(list(ps)+BESIDE[0],v(BESIDE[1])),say(BESIDE[0]+list(ps),v(BESIDE[1]))]
        out=run(fs,pages+conds+beside); n+=len(out)
        a=canon(out[0]); shown[name]=shown.get(name,0)+out[0].count('<b>')
        if expect(name,fs) not in (None,a): note('WRONG',name,' '.join(fs),pages[0],'got '+a,'want '+expect(name,fs))
        for p,o in zip(pages,out[:len(pages)]):
            if canon(o)!=a: note('ORDER',name,' '.join(fs),pages[0],out[0],p,o)
        for x,o in zip(vs,out[len(pages):len(pages)+len(vs)]):
            if total and canon(o)!=a: note('CONDITION',name,' '.join(fs),pages[0],out[0],f'with ({x} :s/kind _)',o)
        for p,o in zip(beside,out[-2:]):
            cut=canon(o); 
            # what stands beside is the last list
            m=re.sub(r'<div[^>]*>((?!<div).)*</></>$','</>',cut)
            if m!=a: note('BESIDE',name,' '.join(fs),pages[0],a,p,cut)
        if 'REFUSED' in out[0]: note('REFUSED',name,pages[0],out[0][:300])
print('pages',n); print('entries shown',shown); print('found',{f'{a}/{b}':c for (a,b),c in bad.items()})
