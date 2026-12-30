import json,collections,glob,sys
d,p=sys.argv[1:3]
late={l.split('\t')[0]:l.rstrip('\n').split('\t') for l in open(f'{d}/new.txt')}
w=json.load(open(f'{d}/{p}.wrong.json')); by=collections.defaultdict(list)
for k,v in w.items():
    for i in v: by[i].append(k)
said={}
for f in glob.glob(f'{d}/{p}.?.out'):
    for l in open(f):
        i,s=l.split('\t',1)
        if i in by: said[i]=json.loads(s)
c=collections.defaultdict(list)
for i,ks in by.items():
    es=[x for x in (late[i][4]+' '+late[i][3]).split() if x[1:4] in(':e:',':l:')]
    lost=sorted({k.split('|')[1].split(',')[1].strip() for k in ks}); all_=sorted({x[4:] for x in es})
    r=said[i]['reads'][0]; there=[n for n,v in r['derived'].items() if v] if 'derived' in r else None
    c[(ks[0].split('|')[0][:20],tuple(lost),'rule.remove' in all_, 'rule derives' if 'alias' in (there or []) else 'rule gone')].append(i)
for k,v in sorted(c.items(),key=lambda x:-len(x[1])):
    m=sorted(v,key=lambda i:(len((late[i][3]+late[i][4]).split()),len(late[i][3]+late[i][4])))
    print(len(v),k); 
    for i in m[:2]: print('      ',i,'0.5.1 [',late[i][4],'] 0.6 [',late[i][3],']')
