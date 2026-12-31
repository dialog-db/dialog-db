# views.py N SEED: N documents of random views, each of which may place the ones before it.
import random,sys
N,S=int(sys.argv[1]),int(sys.argv[2]); R=random.Random(S)
claims=open('/home/user/tools/kv/views.txt').read().split('\n====\n')[0]
WAYS=[('card','?c',':card/view'),('tag','?c',':tag/view'),('list','?l',':list/view'),('page','?b',':board/page'),('other','?o',':other/view')]
def premises(kind,done):
    base={'card':[('(?c :card/title ?t)',['t'],[]),('(?c :card/size ?s)',['s'],[]),('(?c :card/size (option ?z))',[],['z']),('(?c :card/tag* ?g)',[],[('g',0)]),('(?c :card/list ?p)',['p'],[]),('(?c :card/size 1)',[],[]),('(?s > 1)',['s'],[]),('(unless (?c :card/tag "x"))',[],[])],
    'tag':[('(?c :card/title ?t)',['t'],[]),('(?c :card/tag* ?g)',[],[('g',0)]),('(?c :card/size (option ?z))',[],['z'])],
    'list':[('(?l :list/name ?n)',['n'],[]),('(?c :card/list ?l)',[],[('c',0)]),('(?l :list/card* {?k ?c})',[],[('c','k')]),('(?c :card/title ?t)',[],[('t',0)]),('(?c :card/size ?s)',[],[('s',0)]),('(unless (?c :card/size 1))',[],[])],
    'page':[('(?b :board/name ?n)',['n'],[]),('(?b :board/note (option ?z))',[],['z']),('(?l :list/board ?b)',[],[('l',0)]),('(?l :list/name ?m)',[],[('m',0)]),('(?l :list/card {?k ?c})',[],[('c','k')]),('(?c :card/title ?t)',[],[('t',0)]),('(unless (?b :board/hidden true))',[],[])],
    'other':[('(?o :board/name ?n)',['n'],[]),('(?o :card/tag* ?g)',[],[('g',0)])]}[kind]
    n=min(len(base),1+R.randrange(4))
    chosen=[base[0]] if R.random()<.8 else []
    chosen+= [p for p in R.sample(base,n) if p not in chosen]
    one,many=[],[]
    for t,o,m in chosen:
        one+=o
        for x in m: (many.append(x) if isinstance(x,tuple) else one.append(('opt',x)))
    texts=[t for t,_,_ in chosen]
    for d in done:
        if R.random()<.5:
            v='h'+d[0][0]
            name=[w for w in WAYS if w[0]==d[0]][0][2]
            sub={'card':'?c','tag':'?c','list':'?l' if kind!='page' or R.random()<.8 else '?b','page':'?b','other':'?b' if kind=='page' else '?c'}[d[0]]
            texts.append('(%s %s {:html ?%s})'%(sub,name,v)); 
            own={'card':'?c','tag':'?c','list':'?l','page':'?b','other':'?o'}[kind]
            (one if sub==own else many).append(v if sub==own else (v,0))
    R.shuffle(texts) if R.random()<.3 else None
    return texts,one,many
TAGS=['li','b','p','div','span','ul','em','section']
def attrs():
    r=R.random()
    return '' if r<.75 else R.choice([' {:class "a"}',' {:class ?%s}',' {:title ?%s :id "x"}'])
def tree(one,many,deep,kids=None):
    out='[:'+R.choice(TAGS)
    a=attrs(); 
    if '%s' in a:
        plain=[o for o in one if isinstance(o,str) and not o.startswith('h')]
        a=a%R.choice(plain) if plain else ''
    out+=a
    for _ in range(R.randrange(1,5)):
        r=R.random()
        if r<.4 and one:
            o=R.choice(one); out+=' (option ?%s)'%o[1] if isinstance(o,tuple) else ' ?'+o
        elif r<.55: out+=R.choice([' "x"',' "a b"',' 1',' 1.5'])
        elif r<.9 and deep: out+=' '+tree(one,many,deep-1)
    if many and R.random()<.6:
        v,k=R.choice(many); rest=[m[0] for m in many if R.random()<.4]
        inner='?'+v if R.random()<.35 else tree([v]+rest+[o for o in one if isinstance(o,str) and R.random()<.2],[],1)
        out+=(' ... {?%s %s}'%(k,inner)) if k and R.random()<.85 else ' ... (distinct %s)'%inner
        if R.random()<.15: out+=' "end"'
    return out+']'
docs=[]
for _ in range(N):
    text=[claims]; done=[]
    for w in WAYS[:]:
        if R.random()<.25: continue
        for _ in range(1 if R.random()<.9 else 2):
            p,one,many=premises(w[0],done)
            extra=''
            plain=[o for o in one if isinstance(o,str) and not o.startswith('h')]
            if plain and R.random()<.15: extra+=' :size ?'+R.choice(plain)
            if many and R.random()<.12: extra+=R.choice([' :count (count ?%s)',' :rows [... (distinct ?%s)]'])%R.choice(many)[0]
            text.append('(rule (deduce (%s %s {:html %s%s})) %s)'%(w[1],w[2],tree(one,many,R.randrange(4)),extra,' '.join(p)))
        done.append(w)
    docs.append('\n'.join(text))
print('\n====\n'.join(docs))
