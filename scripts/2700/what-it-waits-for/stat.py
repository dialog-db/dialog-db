import json,sys
for f in sys.argv[1:]:
    d=json.load(open(f)); t0=d['t0']; top=[e for e in (d['fr'][0]['f']['f'] or []) if 'u' in e and '/api/' not in e['u'] and e['a']-t0<d['ms']]
    print(f,d['ms'])
    for e in top: print('   %5.0f +%4.0f %s'%(e['a']-t0,(e.get('b') or e.get('h') or e['a'])-e['a'],e['u'][-70:]))
