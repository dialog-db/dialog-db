"""Writes what channel.rs reads: the command log of a YAML library as rules of the
engine, its own names moved to `xyz.yaml.`, and beside each library's concepts of
the channel a rule that copies what it holds into the session, in the same turn.
channel.py YAML OUT.json OUT.clj"""
import yaml,json,re,sys
src=open(sys.argv[1]).read()
class Y(yaml.SafeLoader): pass
Y.add_multi_constructor('!',lambda l,s,n:l.construct_scalar(n))
WANT=['command/invoked','command/answered','command/failed','command/unhandled','command/progress','invocation','invocation/answered','invocation/failed','invocation/unhandled','invocation/state','state','state/reported']
CHANNEL=['command/invoked','command/answered','command/failed','command/unhandled','command/progress','state/reported']
concepts={}; rules=[]
for b in re.split(r'\n(?=\S+!:)',src):
    m=re.match(r'(concept|rule)!:\s*(?:&(\S+))?',b)
    if not m: continue
    if m[1]=='concept' and m[2] not in WANT: continue
    if m[1]=='rule' and not re.search(r'\n  assert!: (invocation\S*|state)\n',b): continue
    b=re.sub(r'(?<=: )(\?[\w-]+)',r'"\1"',b).split('\n# ')[0]
    body=yaml.load(re.sub(r'^\S+!:[^\n]*','x:',b),Y)['x']
    if m[1]=='rule': rules.append(body)
    else: concepts[m[2]]=body
assert set(concepts)==set(WANT),set(WANT)-set(concepts)
moved=lambda the:re.sub(r'^xyz\.tonk\.(invocation/|state/status)',r'xyz.yaml.\1',the)
def desc(name):
    w={}
    for f,d in concepts[name]['with'].items():
        w[f]={'the':moved(d['the']),'as':re.sub(r':.*','',d['as'])+':'}
        if 'in' in d: w[f]['in']=d['in']
        if d.get('pick')==':all': w[f]['pick']='all'
    return {'with':w}
term=lambda v:{'?':{'name':v[1:]}} if isinstance(v,str) and v.startswith('?') else v
out=[{'assert!':desc(r['assert!']),'when':[{'assert':desc(p['assert']),'where':{k:term(v) for k,v in p['where'].items()}} for p in r['when']],'description':r['description']} for r in rules]
clj=[]
PORT={'command/invoked':'(?this :command/invoked {:at ?at :concept ?concept})','state/reported':'(?this :state/reported ?reported :in :channel)',
 'command/answered':'(?this :command/answered* ?by :in :channel)','command/failed':'(?this :command/failed* ?reason :in :channel)',
 'command/unhandled':'(?this :command/unhandled ?unhandled :in :channel)','command/progress':'(?this :command/progress ?state :in :channel)'}
names=[]
for n in CHANNEL:
    w=desc(n)['with']; at=n.replace('/','-')
    out.append({'assert!':{'with':{f:{'the':f'xyz.yaml.copy.{at}/{f}','as':d['as'],'in':'session:'} for f,d in w.items()}},
      'when':[{'assert':desc(n),'where':{'this':term('?this'),**{f:term('?'+f) for f in w}}}],'description':f'copy {n}'})
    for f,d in w.items(): clj.append(f'(concept :copy/{at}-{f} :the xyz.port.copy.{at}/{f} :as {d["as"][:-1]})')
    clj.append('(induce {:when #{'+PORT[n]+'} :assert #{'+' '.join(f'(?this :copy/{at}-{f} ?{f} :in :session)' for f in w)+'}})')
    names+=[(f'{n} {f}',f'xyz.port.copy.{at}/{f}',f'xyz.yaml.copy.{at}/{f}',d['as'][:-1]) for f,d in w.items()]
for n in WANT:
    if n in CHANNEL: continue
    for f,d in desc(n)['with'].items():
        port=concepts[n]['with'][f]['the'].replace('xyz.tonk.invocation/of','xyz.tonk.invocation/command')
        names.append((f'{n} {f}',port,d['the'],d['as'][:-1]))
json.dump({'rules':out,'names':names},open(sys.argv[2],'w'),indent=1); open(sys.argv[3],'w').write('\n'.join(clj)+'\n')
print(len(rules),'rules of the log,',len(names),'fields')
