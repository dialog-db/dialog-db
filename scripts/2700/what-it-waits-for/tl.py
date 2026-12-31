import json,sys,re,collections as C
d=json.load(open(sys.argv[1])); t0=d['t0']; w=d['wk']; ms=d['ms']; r=lambda x:'%5.0f'%(x-t0) if x else '    -'
print(sys.argv[1],'drawn',ms,'worker start',r(w['t']['a']),'program',r(w['t'].get('i')),'ready',r(w['t']['o']))
io=[o for o in w['io'] if o['a']-t0<ms]
g=C.defaultdict(lambda:[0,0])
for o in io: g[o['k'],o['s']][0]+=1; g[o['k'],o['s']][1]+=(o.get('b') or o['a'])-o['a']
for k,v in sorted(g.items(),key=lambda x:-x[1][1])[:12]: print('   io',k,v[0],'sum %.0f'%v[1])
L=[]
for f in d['fr']:
    if not f['f']: continue
    for e in f['f']['f'] or []:
        if 'msg' in e: 
            if len(sys.argv)>3: L.append((e['a'],'MSG '+e['msg']))
        else: L.append((e['a'],'%s hdr %s c %s end %s  %s'%(e['m'],r(e.get('h')),' '.join(r(c[0]).strip()+':'+str(c[1]) for c in e['c'][:8]),r(e.get('b')),re.sub(r'did:key:\w+|%3A\w{20,}','DID',e['u'])[-110:])))
print('frames',[ (f['u'][:60],len((f['f'] or {}).get('f') or [])) for f in d['fr']])
for a,s in sorted(L):
    if a-t0<ms+30: print(r(a),s[:250])
if len(sys.argv)>2:
  for e in w['ev']:
    if e['t']-t0<ms: print('  EV',r(e['t']),e['m'],e['u'][21:110])
