import sys,re
for f in sys.argv[1:]:
  prog=[];
  for l in open(f):
    if l.startswith('RV') : 
      prog=[l.rstrip()]
      if 'WRONG n=' not in l: print(l.rstrip()[:300])
    elif l.startswith('  rules') or l.startswith('  log'): prog.append(l.rstrip())
    elif l.startswith('  '):
      if l.startswith('  induced'):
        a,b=l.replace('natural','integer').split('] and [')
        x=set(re.findall(r'"(.*?)"',a)); y=set(re.findall(r'"(.*?)"',b))
        if x==y: continue
      if prog: print('\n'.join(prog)); prog=[]
      print(l.rstrip()[:420])
