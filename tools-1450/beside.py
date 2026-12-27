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

say=lambda ps,v:' '.join(ps)+f' (?view = {v})'
D=lambda rows:'<div>'+''.join(sorted(rows))+'</>'
B=lambda x:f'<b>{x}</>'
R=lambda *k:'<p>'+''.join(k)+'</>'
def world(fs):
    w={'has':{},'by':{},'red':set(),'one':{}}
    for f in fs:
        a,r,o=f[1:-1].split(' ',2)
        if r==':s/has*': w['has'].setdefault(a,set()).add(o)
        elif r==':s/by': w['by'][a]={o}
        elif r==':s/one': w['one'][a]={o}
        elif r==':s/tag*': w['red'].add(a)
    return w
# ways from the page (or row) to a thing: relation, then a condition of what it reaches
P=lambda *k:list(k)
bad={};n=0
def draw(steps,frm,to,mid):
    out=[];at=frm
    for i,(rel,cond) in enumerate(steps):
        nx=to if i==len(steps)-1 else f'?{mid}{chr(120+i)}'
        out.append(f'({at} :s/{rel}{"*" if rel=="has" else ""} {nx})')
        if cond=='red': out.append(f'({nx} :s/tag* "r")')
        if cond=='not': out.append(f'(unless ({nx} :s/tag* "r"))')
        if cond=='any': out.append(f'({nx} :s/kind _)')
        at=nx
    return out
def find(w,steps,frm):
    now={frm}
    for rel,cond in steps:
        now={o for x in now for o in w[rel].get(x,())}
        if cond=='red': now={x for x in now if x in w['red']}
        if cond=='not': now={x for x in now if x not in w['red']}
    return now
for r in range(int(sys.argv[2])):
    fs=facts(r%2==0); w=world(fs)
    pages=[];want=[];why=[]
    for _ in range(120):
        # a way that leaves what stands above it is tied by relations of one value, but for the last step
        def steps(first):
            k=random.choice([1,1,2,2,3]); out=[]
            for i in range(k):
                last=i==k-1
                rel='has' if last else ('one' if first and i==0 else 'by')
                out.append((rel,random.choice([None,None,None,'any','red','not'])))
            return out
        inrow=random.random()<.4
        sa,sb=steps(not inrow),steps(not inrow)
        top='?c' if inrow else '?p'
        ties=[];t=random.choice([1,1,2])
        for _ in range(t):
            x,y=random.choice([('?a','?b'),('?b','?a')]); rel=random.choice(['by','has']); neg=random.random()<.8
            ties.append((x,y,rel,neg))
        ps=['(?p :s/title _)']+(['(?p :s/has* ?c)'] if inrow else [])+draw(sa,top,'?a','q')+draw(sb,top,'?b','r')
        for x,y,rel,neg in ties:
            q=f'({x} :s/{rel}{"*" if rel=="has" else ""} {y})'; ps.append(f'(unless {q})' if neg else q)
        ps=list(dict.fromkeys(ps)); random.shuffle(ps)
        view=L('[:p [:b ?a]]')+' '+L('[:p [:b ?b]]')
        view=f'[:main {L(f"[:p [:b ?c] {view}]")}]' if inrow else f'[:main {view}]'
        def two(x):
            A,Bs=find(w,sa,x),find(w,sb,x)
            ok=lambda a,b:all((({'?a':a,'?b':b}[q] in w[rel].get({'?a':a,'?b':b}[p],()))!=neg) for p,q,rel,neg in ties)
            pairs=[(a,b) for a in A for b in Bs if ok(a,b)]
            return D({R(B(a)) for a,_ in pairs})+D({R(B(b)) for _,b in pairs})
        # a condition of a thing the page has is the page's: gone where it does not hold
        def stands(x):
            now={x}
            for st in (sa,sb):
                now={x}
                for rel,cond in st[:-1]:
                    now={o for y in now for o in w[rel].get(y,())}
                    if cond=='any' and not now: return False
                    if cond=='red' and not (now&w['red']): return False
                    if cond=='not' and (not now or now&w['red']): return False
            return True
        if inrow: e='<main>'+D(R(B(c),two(c)) for c in w['has'].get('page:1',()) if stands(c))+'</>'
        else: e='<main>'+two('page:1')+'</>' if stands('page:1') else ''
        pages.append(say(ps,view)); want.append(e); why.append((inrow,len(sa),len(sb),tuple(sorted(neg for *_,neg in ties)),tuple(c for _,c in sa),tuple(c for _,c in sb)))
    out=run(fs,pages); n+=len(out)
    for p,o,e,k in zip(pages,out,want,why):
        if canon(o)!=e:
            kk=('REFUSED ' if 'REFUSED' in o else '')+f'inrow={k[0]} steps={k[1]},{k[2]} neg={k[3]}'
            bad.setdefault(kk,[]).append((len(p),k,' '.join(fs),p,canon(o),e))
print('pages',n,'differ',sum(map(len,bad.values())))
for k,v in sorted(bad.items()): print(len(v),k)
for k,v in sorted(bad.items(),key=lambda x:min(y[0] for y in x[1]))[:6]:
    m=min(v,key=lambda y:y[0]); print('---',k,m[1]);[print('  ',x) for x in m[2:]]
import collections
c=collections.Counter()
for v in bad.values():
    for _,k,*_x in v: c[('not on an entry' if 'not' in (k[4][-1],k[5][-1]) else 'other', any(k[3]))]+=1
print(c)
