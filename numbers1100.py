import json,collections,sys
num=lambda x:isinstance(x,(int,float)) and not isinstance(x,bool)
def isnum(t): 
    if num(t): return True
    return isinstance(t,dict) and len(t)==1 and any(k.rstrip(':').rstrip('0123456789').rstrip(':') in('natural','integer','float','uint','int','decimal','signed-integer','unsigned-integer') for k in t)
def nm(t): return t['?'].get('name') if isinstance(t,dict) and '?' in t and isinstance(t['?'],dict) else None
C=collections.Counter(); kinds=collections.Counter(); show=collections.defaultdict(list)
for l in open(sys.argv[1]):
    b,i,t=l.rstrip('\n').split('\t'); j=json.loads(t); reads=collections.defaultdict(set)
    for part in ('when','unless'):
        for it in j.get(part,[]):
            its=it if isinstance(it,list) else [it]
            for it in its:
                a=it.get('assert'); w=it.get('where',{})
                if isinstance(a,dict) and 'with' in a:
                    for f,d in a['with'].items():
                        k=json.dumps(d.get('as')); kinds[k]+=1; v=w.get(f)
                        if nm(v): reads[nm(v)].add(k)
                        if isnum(v): C['a number written in a read']+=1; show['in a read'].append((i,json.dumps(d),v))
                elif isinstance(a,dict):
                    k='attribute '+json.dumps(a)[:0]+json.dumps(w.get('is'))[:200]
                    if isnum(w.get('is')): C['a number written in a read']+=1; show['in a read'].append((i,json.dumps(a),w.get('is')))
                elif isinstance(a,str):
                    if a=='==' and any(isnum(x) for x in w.values()): C['an = to a number']+=1; show['='].append((i,json.dumps(it)))
                    elif any(isnum(x) for x in w.values()): C['a number in '+a]+=1
    for v,k in reads.items():
        if len(k)>1 and any(n in x for x in k for n in('natural','integer','float')): C['a variable read as a number and as another type']+=1; show['two'].append((i,v,sorted(k)))
print(C); print(kinds.most_common(30))
for k,v in show.items(): print(k); [print('  ',str(x)[:260]) for x in v[:12]]
