import json,re,collections
docs=json.load(open('/tmp/ex/docs.json'))
def load(w):
    r={}
    for p in range(4):
        for l in open(f'/tmp/ex/{w}.{p}'): o=json.loads(l); r[o['n']]=o['lines']
    return r
b,h=load('base'),load('head')
norm=lambda l: re.sub(r'(\?[\w-]+?)-[0-9a-f]{12}','\\1-T',l)
def by(ls,pre): return sorted(norm(x) for x in ls if x.startswith(pre))
c=collections.Counter(); groups=collections.defaultdict(list)
for n in range(len(docs)):
    x,y=b[n],h[n]
    ok=not any('REFUSED' in l or 'ERR' in l for l in x if not l.startswith('alone')); c['accepted base' if ok else 'refused base']+=1
    c['steps base']+=any(l.startswith('check step') for l in x)
    if x==y: c['identical']+=1; continue
    if sorted(map(norm,x))==sorted(map(norm,y)): c['same but tags/order']+=1; continue
    for by_ in ['check','alone']:
        X=[norm(l) for l in x if l.startswith(by_)]; Y=[norm(l) for l in y if l.startswith(by_)]
        if sorted(X)==sorted(Y): continue
        rx=[re.search(r'REFUSED\[(.*?)\]',l).group(1) for l in X if 'REFUSED' in l]; ry=[re.search(r'REFUSED\[(.*?)\]',l).group(1) for l in Y if 'REFUSED' in l]
        if not rx and ry: k='NEWLY REFUSED '+ry[0]
        elif rx and not ry: k='NEWLY ACCEPTED '+rx[0]
        elif rx and ry:
            strip=lambda ls:sorted(re.sub(r' at \[.*','',l) for l in ls if 'REFUSED' in l)
            k='refused, other place' if strip(X)==strip(Y) else 'refused, other words '+','.join(sorted(set(rx)))+' > '+','.join(sorted(set(ry)))
        else:
            sx=[l for l in X if ' step ' in l]; sy=[l for l in Y if ' step ' in l]
            k='STEPS differ' if sorted(sx)!=sorted(sy) else 'warnings/analyzed differ'
        groups[by_+' '+k].append(n)
    X=[norm(l) for l in x if l.startswith(('rows','apply','answer','check ERR','ERR','PANIC'))]; Y=[norm(l) for l in y if l.startswith(('rows','apply','answer','check ERR','ERR','PANIC'))]
    if X!=Y: groups['ANSWERS'].append(n)
print(c)
for k,v in sorted(groups.items(),key=lambda e:-len(e[1])): print(len(v),k,collections.Counter(docs[n]['from'].split('/')[-1] for n in v).most_common(4), v[:5])
json.dump(groups,open('/tmp/ex/groups.json','w'))
