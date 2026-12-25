import json,sys
sys.path.insert(0,'.')
from bodies import item
from populate import written
a=json.load(open(sys.argv[1]+'/answers.json'))
for n in sys.argv[2:]:
    c=a[n]; r=written(item(bytes.fromhex(c['rules'][0]['body']),0)[0]['rule'])
    print('==',n,'pushed',c['pushed'],'layers',c.get('layers')); 
    for k,v in r.items(): print('  ',k,json.dumps(v)[:900])
    print('   ask',json.dumps(c['ask']))
    for i,s in enumerate(c['steps']): print('   step',i+1,s.get('at',''),json.dumps(s.get('assert'))[:700]); print('      ->',json.dumps(c['answers'][i+1][0])[:400])
