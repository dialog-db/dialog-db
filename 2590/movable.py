import json,os,re,shutil,subprocess,sys
os.chdir('/home/user/base/rust/dialog-repository')
cand=json.load(open('/home/user/tools/out/cand.json')); 
D='tests/moved'; shutil.rmtree(D,ignore_errors=True); os.makedirs(D)
name=lambda p:p[4:-3].replace('/','__')
fix=lambda s:re.sub(r'\bcrate::',"dialog_repository::",s)
H=lambda s:re.sub(r'dialog_repository::helpers\b','crate::helpers',fix(s))
h=fix(open('src/helpers.rs').read()); h=re.sub(r'^#\[cfg\((test|any\(test[^\n]*)\)\]\n','',h,flags=re.M); h=h.replace('#[cfg(all(test, not(target_arch = "wasm32")))]','').replace('#[cfg(feature = "helpers")]\n','')
open(D+'/helpers.rs','w').write(h)
shutil.copy('src/helpers/rounds.rs',D+'/rounds.rs')
for p in cand:
    n=name(p); os.makedirs(f'{D}/{n}'); open(f'{D}/{n}/{n}.rs','w').write(H(open(p).read()))
    src=os.path.dirname(p)
    for e in ('fixtures','transaction'):
        if os.path.isdir(f'{src}/{e}'): os.symlink(os.path.abspath(f'{src}/{e}'),f'{D}/{n}/{e}')
    d=p[:-3]
    if os.path.isdir(d):
        for r,_,fs in os.walk(d):
            for f in fs:
                q=os.path.join(f'{D}/{n}',os.path.relpath(os.path.join(r,f),d)); os.makedirs(os.path.dirname(q),exist_ok=True)
                x=open(os.path.join(r,f),'rb').read()
                open(q,'wb').write(H(x.decode()).encode() if f.endswith('.rs') else x)
env=dict(os.environ,CARGO_INCREMENTAL='0',CARGO_PROFILE_DEV_DEBUG='0',CARGO_TARGET_DIR='/home/user/target-n-ci')
live={name(p):p for p in cand}; why={}
for it in range(20):
    open('tests/moved.rs','w').write('#![recursion_limit = "512"]\n'+'#[path = "moved/helpers.rs"]\nmod helpers;\n'+''.join(f'#[path = "moved/{n}/{n}.rs"]\nmod {n};\n' for n in live))
    r=subprocess.run('cargo check -p dialog-repository --test moved --features integration-tests,helpers --message-format=json',shell=True,env=env,capture_output=True,text=True)
    bad={}; hb=set()
    for l in r.stdout.splitlines():
        try:m=json.loads(l)
        except: continue
        m=m.get('message') if isinstance(m.get('message'),dict) else None
        if not m or m['level']!='error': continue
        for s in m['spans']:
            while s:
                k=re.search(r'tests/moved/([^/.]+)',s['file_name'])
                if k: bad.setdefault(k[1],m['message'][:120]+(' '+str(s['line_start']) if k[1]=='helpers' else ''))
                if k and k[1]=='helpers': hb.add((m['message'][:140],s['line_start']))
                s=(s.get('expansion') or {}).get('span')
    print(it,'live',len(live),'bad',len(bad),r.returncode,flush=True)
    if not bad: 
        if r.returncode: print(r.stderr[-1500:])
        break
    if hb: print('helpers',sorted(hb,key=lambda x:x[1])[:40]); break
    for b,w in bad.items():
        if b in live: why[b]=w; del live[b]
def cnt(p):
    fs=[p]+[os.path.join(r,f) for r,_,x in os.walk(p[:-3]) for f in x if f.endswith('.rs')]
    t=''.join(open(f).read() for f in fs); return t.count('\n'),len(re.findall(r'dialog_common::test\b|tokio::test|#\[test\]',t))
c=[cnt(p) for p in live.values()]; print('movable',len(live),'files',sum(x[0] for x in c),'lines',sum(x[1] for x in c),'test marks')
import collections
print(collections.Counter(re.sub(r'`[^`]*`','`_`',w) for w in why.values()).most_common(12)); print(collections.Counter(why.values()).most_common(25))
json.dump(live,open('/home/user/tools/out/movable.json','w'))
