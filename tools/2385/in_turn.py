# 0.5.1 and this release in turn on a branch that has not moved, then the move
# on one device while the other is on 0.5.1.  python3 in_turn.py <device binary>
import sys,os; sys.path.insert(0,os.path.dirname(os.path.abspath(__file__)))
import spelled as m
dev=sys.argv[1]; O='player51c'
def run(name,P):
    print('##',name)
    for (w,_),o in zip(P,m.play([(w,[m.re.sub('@(.)',lambda x:m.SAME[x[1]],s) for s in st]) for w,st in P])):
        for l in o.splitlines():
            if l.startswith(('cell','level','migrate','ERROR')) or 'ERROR' in l: print('  ',{O:'0.5.1'}.get(w,'0.6  '),l[:900])
C='app.c/v'; al=lambda x:' '.join(f'{C} id:{x} @{v}' for v in 'TEB')
noise=lambda w,k,p:[f'add {w} app.n/n id:{p}{i} t{i}' for i in range(k)]
see=lambda *w:[f'cell {x} {C}' for x in w]
start=['add a '+al('x')+' '+al('y'),'push a','pull b']+noise('a',12,'a')+[f'cut a {C} id:x @T']+noise('b',12,'b')+[f'cut b {C} id:y @E','push a']
shut=['close a','close b']
rest=[f'cut a {C} id:x @B','push a','pull b',f'cut b {C} id:y @T','push b','pull a']+see('a','b')
run('0.5.1 alone',[(O,start+['pull b','push b','pull a']+see('a','b')+rest+shut)])
first=['add a '+al('x')+' '+al('y'),'push a','pull b']+noise('a',12,'a')+[f'cut a {C} id:x @T','push a']
def turns(opens): return [(O,first+shut)]+([(dev,['pull a','push a','pull b','level a','level b','push b']+see('a','b'))] if opens else [])+[(O,noise('b',12,'b')+[f'cut b {C} id:y @E','push b','pull a']+see('a','b')+shut)]+([(dev,['pull a','push a','pull b','level a','level b']+see('a','b'))] if opens else [])+[(O,[f'cut a {C} id:x @B','push a','pull b']+see('a','b')+shut)]
m.SAME=m.APART
run('0.5.1 alone, no merge',turns(False))
run('the same, and 0.6 opens, pulls and pushes both devices in between',turns(True))
m.SAME={'T':'tid:a','E':'eid:a','B':'bid:a'}
run('a moves and pushes; b stays on 0.5.1, saves, then moves too',[(O,start+shut),
 (dev,['migrate a','level a',f'cut a {C} id:x @B']+noise('a',12,'m')+['push a']+see('a')),
 (O,['pull b']+see('b')+[f'cut b {C} id:y @T']+see('b')+['push b']+shut),
 (dev,['pull b','level b','migrate b','level b']+see('b')+['pull b','push b','pull a']+see('a','b')+[f'cut b {C} id:y @B']+noise('b',12,'z')+['push b','pull a']+see('a','b')),
 (O,['pull a']+see('a')+shut)])
run('both had commits: 0.6 pulls on b and merges, and 0.5.1 opens b, then a',
 [(O,start+shut),(dev,['level b','pull b','level b']),(O,see('b')),(O,see('a'))])
