import json,sys,re
docs=json.load(open('/tmp/ex/docs.json'))
def load(w):
    r={}
    for p in range(4):
        for l in open(f'/tmp/ex/{w}.{p}'): o=json.loads(l); r[o['n']]=o['lines']
    return r
b,h=load('base'),load('head')
W=int(sys.argv[1])
for n in map(int,sys.argv[2:]):
    print('=',n,docs[n]['from'].split('/')[-1],docs[n]['text'][-W:].replace('\n',' '))
    for l in b[n]:
        if l not in h[n]: print('  -',l[:W])
    for l in h[n]:
        if l not in b[n]: print('  +',l[:W])
