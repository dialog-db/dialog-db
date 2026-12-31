import json,subprocess,os,sys
os.chdir('/home/user/base')
env=dict(os.environ,RUSTC_BOOTSTRAP='1',CARGO_TARGET_DIR='/home/user/target-n-ci')
def graph(args):
    r=subprocess.run(f'cargo test --no-run {args} --unit-graph -Zunstable-options',shell=True,capture_output=True,text=True,env=env)
    if r.returncode: print(r.stderr[-600:]); return None
    return json.loads(r.stdout)
def closure(g):
    u=g['units']; memo={}
    def h(i):
        if i in memo: return memo[i]
        x=u[i]; k=(x['pkg_id'],x['target']['name'],tuple(x['target']['kind']),x['mode'],x['platform'],tuple(sorted(x['features'])),json.dumps(x['profile'],sort_keys=True),tuple(sorted(str(hash(h(d['index']))) for d in x['dependencies'])))
        memo[i]=k; return k
    for i in range(len(u)): h(i)
    return {i:memo[i] for i in memo}
def lib(g,name='dialog_repository'):
    for i,x in enumerate(g['units']):
        if x['mode']=='test' and x['target']['name'] in(name,name.replace('_','-')) and ('lib' in x['target']['kind'] or 'rlib' in x['target']['kind']): return i
def cmp(a,b):
    ga,gb=graph(a),graph(b)
    if not ga or not gb: return
    ca,cb=closure(ga),closure(gb); sb=set(cb.values())
    miss=[k for k in ca.values() if k not in sb]
    print(f'{a!r}: {len(ca)} units, {len(miss)} not in the archive; repository test same: {ca[lib(ga)] in sb}; test programs built: {sum(1 for x in ga["units"] if x["mode"]=="test")}')
    fb={(k[0],k[1],k[3],k[4]):set(k[5]) for k in cb.values()}
    for k in miss:
        d=fb.get((k[0],k[1],k[3],k[4]))
        if d is not None and d!=set(k[5]): print('  differs:',k[0].split('/')[-1][:50],k[1],k[3],'archive has more:',sorted(d-set(k[5])),'less:',sorted(set(k[5])-d))
if __name__=='__main__':
    for r in ['','--release ']:
        full=r+'--features integration-tests --tests'
        cmp(r+'--features integration-tests --lib -p dialog-repository',full)
        cmp(r+'--features integration-tests --lib --workspace --exclude dialog-query',full)
    w='--workspace --exclude wbg-pool --exclude dialog-baseline --target wasm32-unknown-unknown'
    for r in ['',' --release']:
        cmp('-p dialog-repository --lib --target wasm32-unknown-unknown'+r, w+r+(' --tests' if r else ''))
