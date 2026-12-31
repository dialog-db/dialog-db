# Lost machines per day and job: finished "Tests (...)" jobs of the workflow 'Test', and those among
# the failed ones whose check run says the runner was lost. Usage: lost.py FROM [TO] (UTC days)
import json,subprocess,sys,collections,re,os
R='repos/dialog-db/dialog-db'; C=os.path.dirname(os.path.abspath(__file__))+'/lost/'; os.makedirs(C,exist_ok=True)
def api(p):
    r=subprocess.run(['gh','api',p],capture_output=True,text=True)
    if r.returncode: print('failed:',p,r.stderr[:100],file=sys.stderr); return None
    return json.loads(r.stdout)
frm=sys.argv[1]; to=sys.argv[2] if len(sys.argv)>2 else '2099-01-01'
import datetime as D
runs=[]; d=D.date.fromisoformat(frm); end=min(D.date.fromisoformat(to),D.datetime.utcnow().date())
while d<=end:
    for page in range(1,11):
        x=api(f'{R}/actions/workflows/test.yml/runs?created={d}&per_page=100&page={page}')
        w=x['workflow_runs'] if x else []; runs+=w
        if len(w)<100: break
    d+=D.timedelta(1)
n=collections.defaultdict(collections.Counter); msgs=collections.Counter(); lost=[]
for r in runs:
    f=C+f"{r['id']}-{r['run_attempt']}.json"
    if os.path.exists(f): jobs=json.load(open(f))
    else:
        x=api(f"{R}/actions/runs/{r['id']}/jobs?filter=all&per_page=100"); 
        if not x: continue
        jobs=[]
        for j in x['jobs']:
            if not j['name'].startswith('Tests (') or not j['completed_at']: continue
            m=''
            if j['conclusion']=='failure': m=' | '.join(a['message'] for a in api(f"{R}/check-runs/{j['id']}/annotations") or [])
            jobs.append([j['name'][7:-1],j['conclusion'],j['started_at'],j['completed_at'],m,j['id'],r['head_branch']])
        if r['status']=='completed': json.dump(jobs,open(f,'w'))
    for name,c,s,e,m,i,b in jobs:
        if c not in('success','failure'): continue
        t=(D.datetime.fromisoformat(e[:19])-D.datetime.fromisoformat(s[:19])).seconds/60
        L=bool(re.search(r'lost communication|shutdown signal|runner has received',m))
        if c=='failure': msgs[re.sub(r'\d+','N',m)[:110]]+=1
        if L: lost.append((s[:16],name,round(t),b,i))
        n[(s[:10],name)]['lost' if L else c]+=1
print(len(runs),'runs')
for k in sorted(n): print(*k,dict(n[k]))
print('messages of failed jobs:'); [print(v,k) for k,v in msgs.most_common(8)]
print('lost:'); [print(*x) for x in sorted(lost)]
