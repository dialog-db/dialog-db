"""mutant.py <binary> <n> <full?>: runs the tests with guard n out, stops at the first that fails."""
import subprocess,sys,os,re,time
binary,n,full=sys.argv[1],sys.argv[2],len(sys.argv)>3
groups=[[]] if full else [['migrate_once_tests','malformed_tests'],['--skip','migrate_once_tests','--skip','malformed_tests','migrat','upgrade','older','persona','replicate','induction']]
env=dict(os.environ,ZZ_OUT=n,RUST_MIN_STACK='16777216'); t=time.time()
for g in groups:
    p=subprocess.Popen([binary,'--test-threads','2' if full else '4','--skip','zz_','--skip','it_works_out_what_the_upgrade_does_only_where_it_is_said']+g,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,env=env,text=True,errors='replace')
    said=False
    for l in p.stdout:
        if re.search(r'\.\.\. FAILED',l) or 'overflowed its stack' in l:
            print(n,'HELD',re.sub(r'repository::branch::','',l.strip()),round(time.time()-t),flush=True); said=True; p.kill(); break
        if 'test result: ok' in l: said=None
    p.wait()
    if said: sys.exit()
    if said is False: print(n,'DIED',p.returncode,flush=True); sys.exit()
print(n,'SURVIVED',round(time.time()-t),flush=True)
