import json,re,sys,collections
name=sys.argv[1]; K={o['rules']:o['k'] for o in json.load(open(f'/tmp/ex/{name}.json'))}
g=collections.defaultdict(list); n=collections.Counter()
key=lambda v:(re.search(r'#(\S*) w(\d+)$',v) or re.match('(.*)()',v[:12])).groups()
for p in range(4):
  for l in open(f'/tmp/ex/{sys.argv[2]}.{p}'):
    x=json.loads(l);h,t=x['here'],x['there'];k=K[x['rules']]
    r=lambda v:v[0].split(' ')[0] in('RULES','STORE','TOLD','ERR')
    if r(h) and r(t): n['both refuse']+=1
    elif r(h): n['written refuses']+=1; g['W '+h[0][-70:]].append((k,t[:2]))
    elif r(t): n['stored refuses']+=1; g['S '+t[0].split(' ')[0]+' '+re.sub(r'.*?\)\): |.*\): ','',t[0])[-120:]].append((k,h[0][:40],t[0][:230]))
    elif [key(a) for a in h]==[key(a) for a in t]: n['same']+=1; n['same, some match']+=any('app/' in a for a in h)
    else: n['DIFF']+=1; g['DIFF'].append((k,[a[:40] for a in h],[a[:40] for a in t]))
print(n)
for q,v in sorted(g.items(),key=lambda a:-len(a[1])):
    print('##',len(v),q); [print('    ',e) for e in (v[:40] if q=='DIFF' or q[0]=='W' else v[:2])]
