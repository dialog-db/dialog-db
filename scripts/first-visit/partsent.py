"""partsent.py: each part of the worker, raw and as sent (the file packed without it, brotli 11), 0.6 beside 0.5"""
import sys,os,re,subprocess; sys.path.insert(0,'/home/user/tools')
from modules import owner,H,load; from concurrent.futures import ThreadPoolExecutor
R=[ # first that fits
('converter of 0.5',r'^(tonk_migration|dialog_reactor::moving|tonk_schema::upgrade|dialog_repository::repository::branch::(migrate|upgrade)|dialog_query::migration|dialog_reactor::branch::reference::migrate)'),
('notation: views',r'^(dialog_notation::(view|phase::view)|dialog_html|tonk_document|tonk_template)'),
('notation: reader',r'^(dialog_notation::(syntax(::|$)|written|form|parse|data|print)|tonk_notation|saphyr)'),
('notation: expander',r'^dialog_notation::(syntax_rules|phase::expand)'),
('notation: checker and compiler',r'^(dialog_notation|tonk_analyzer|tonk_evaluator)'),
('dialog-query',r'^dialog_query'),
('dialog-repository: rules at a save',r'^dialog_repository::repository::branch::transaction::induce'),
('dialog-repository: the rest',r'^dialog_repository'),
('stores and trees',r'^dialog_(corpus|search_tree|storage)'),
('tonk',r'^(tonk_|worker|dialog_reactor)'),
('no owner: std, serde and others',r'')]
def job(t):
    p,k,skip=t; b,s,f=D[p]; d=b''.join(b[i:i+n] for sid,nm,i,n in s if sid!=10 and nm!='name')+b''.join(b[o:o+l] for i,(n,o,l) in enumerate(f) if i not in skip)
    fn=f'/home/user/out/ps-{abs(hash((p,k)))}'; open(fn,'wb').write(d); subprocess.run(['/home/user/tools/brotli/bin/brotli','-q','11','--lgwin=24','-f',fn,'-o',fn+'.br'],check=True); r=(len(d),os.path.getsize(fn+'.br')); os.remove(fn); os.remove(fn+'.br'); return r
D={p:load(f'/home/user/out/{p}/named.wasm') for p in ('pin','old')}
J=[]
for p in D:
    g={k:set() for k,_ in R}
    for i,(n,o,l) in enumerate(D[p][2]):
        w='::'.join(owner(n))
        g[next(k for k,x in R if re.search(x,w))].add(i)
    J+=[(p,'whole',set())]+[(p,k,v) for k,v in g.items()]+[(p,'data and tables',set(range(len(D[p][2]))))]
with ThreadPoolExecutor(3) as e: Z=dict(zip([(p,k) for p,k,_ in J],e.map(job,J)))
for k in [k for k,_ in R]: print('%-36s'%k,*['%9d %8d  '%(Z[p,'whole'][0]-Z[p,k][0],Z[p,'whole'][1]-Z[p,k][1]) for p in D])
print('data and tables',[Z[p,'data and tables'] for p in D],'whole',[Z[p,'whole'] for p in D])
