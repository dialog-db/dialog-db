from importlib.machinery import SourceFileLoader as L
t = L('t', '/home/user/tools/two-releases.py').load_module()
for step in ['peer-open', 'peer-again', 'peer-connect', 'peer-space', 'peer-save', 'contact', 'up', 'use', 'write', 'delete', 'migrate', 'push']:
    got = t.play('p-' + step, f'5:make,create,up,switch-a 6:{step} 5:look')
    print(step, got[1][1], '=>', 'as before' if len(got[2][1]) == 7 and not any('ERROR' in l for l in got[2][1]) else got[2][1])
