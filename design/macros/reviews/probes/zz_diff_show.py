import json,sys
s=lambda t:'-' if t.startswith('refused: nothing') else t[:70]
for l in open(sys.argv[1]):
    x=json.loads(l);print('#',x['ok'],x['rules'][25:])
    if not all(x['ok']): print('  I',x['inv'][0][:250],'\n  E',x['eng'][0][:250]);continue
    for f,a,b in zip(x['forms'],x['inv'],x['eng']): print('  ','DIFF' if a!=b else '    ',f,'| I',s(a),'| E',s(b))
