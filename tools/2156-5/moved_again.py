# A value a device of 0.5.0 wrote is saved again right after the move.
# TOOLS=<dir with bin/player50 and bin/$NEW> python3 moved_again.py
import subprocess,os,tempfile,shutil,re,random,sys
S=os.environ['TOOLS'].rstrip('/')+'/'; NEW=os.environ.get('NEW','dev-12')
def play(old,new):
    d=tempfile.mkdtemp(dir=S,prefix='ag.');os.symlink('.',d+'/shared')
    r=subprocess.run([S+'bin/player50','play','--nocapture','--exact'],input='\n'.join(old)+'\n',text=True,capture_output=True,env={**os.environ,'OUT':d})
    if 'ERROR' in r.stdout: print('0.5.0',r.stdout[-600:])
    r=subprocess.run([S+'bin/'+NEW,'play_natively','--nocapture','--exact'],text=True,capture_output=True,env={**os.environ,'OUT':d,'SCRIPT':'\n'.join(new)});shutil.rmtree(d)
    return [l for l in r.stdout.splitlines() if re.match(r'(\w+) [ab]\b',l)]
def reads(l):
    body=l.split(': ',1)[1]; parts=re.split(r'(?:^|, )(any|text|entity|float|integer) ',body); return dict(zip(parts[1::2],parts[2::2]))
W=[ # what 0.5.0 stored; the relation, the entity; what is saved again
 ('a text','write a app.user/name user:ann Ann','app.user/name user:ann',['tAnn']),
 ('a text, by a rule','rules a labels; write a app.user/name user:ann Ann','app.out/label user:ann',['tAnn']),
 ('an edit over a rule','rules a labels; write a app.user/name user:ann Ann; write a app.out/label user:ann Edited','app.out/label user:ann',['tEdited']),
 ('an entity','view a id:v alias','view/over id:v',None),
 ('an entity the move carries','rules a alias; view a id:v alias','view/over id:v',None),
 ('a carried entity under a text','rules a alias; view a id:v alias; several a view/over id:v x','view/over id:v',None),
 ('two texts','several a app.user/name user:ann A app.user/name user:ann B','app.user/name user:ann',['read']),
]
bad=0
for name,old,cell,again in W:
  for how in ('put','form'):
    for rest in ('','; push a; pull b'):
      two=bool(rest)
      base=[x.strip() for x in (old+rest).split(';')]
      base+=['close a']+(['close b'] if two else [])
      rel,of=cell.split()
      first=play(base,['migrate a','any a '+rel,'head a'])
      r=reads([l for l in first if l.startswith('any')][0])
      t=re.search(r'String\("(.*?)"\)',r['text']); e=re.search(r'Entity\("?(.*?)"?\)',r['entity'])
      vals=([ 't'+t[1]] if t else [])+(['e'+e[1]] if e else [])
      save=(f'form a {cell} '+' '.join(vals)) if how=='form' else 'put a '+' '.join(f'{cell} {v}' for v in vals)
      out=play(base,['migrate a','any a '+rel,'head a',save,'any a '+rel,'head a',save,'head a'])
      heads=[l for l in out if l.startswith('head')]; anys=[l for l in out if l.startswith('any')]
      errs=[l for l in out if 'ERROR' in l]
      same=heads[0]==heads[1]; ok=anys[0]==anys[1] and heads[1]==heads[2] and not errs
      line=f'{name}, {how}: reads {"alike" if anys[0]==anys[1] else "OTHERWISE"}, the first save {"writes nothing" if same else "WRITES"}, the second {"nothing" if heads[1]==heads[2] else "WRITES"} {errs}'
      if two:
        # b edits each kind; a saves what it had again, later, not having seen it.
        for v in vals:
          edit='tZZ' if v[0]=='t' else 'eid:zz'
          for order in ('b pulls a','b moves alone'):
            s=['migrate a','push a','pull b','migrate b'] if order=='b pulls a' else ['migrate b','migrate a','push b','pull a','push a','pull b']
            s+=[f'put b {cell} {edit}','push b',save,'pull a','push a','pull b','any a '+rel,'any b '+rel]
            o=play(base,s); x,y=[l.split(': ',1)[1] for l in o if l.startswith('any')][-2:]
            kept=edit[1:] in x and x==y
            errs=[l[:300] for l in o if 'ERROR' in l]
            line+=f'\n    edit of the {"text" if v[0]=="t" else "entity"} on b, {order}: {"kept" if kept else "LOST or apart: "+x[:200]+" | "+y[:200]} {errs}'
            bad+=not kept or bool(errs)
      bad+=not ok
      print(line)
print(bad,'to look at')
