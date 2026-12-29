"""differ.py <binary> <guards…>: which of this review's programs answer something else with a guard out."""
import subprocess,sys,os,re
P='repository::branch::migrate_once_tests::'
T=['zz_first::zz_'+t for t in 'edit_beside_carry body_gone old_value_beside_new never_ran page_parameter body_gone_before withdrawn_rule edit_after_move ends_at_any_poll'.split()]+['zz_second::zz_'+t for t in 'waits_are_passed_on a_commit_races_the_pull layers back_and_forth taken_back_after a_reference_under_a_later_value old_goes_on'.split()]
def run(t,n):
    p=subprocess.run([sys.argv[1],'--exact',P+t,'--nocapture'],env=dict(os.environ,ZZ_OUT=str(n),ZSTEP='9'),stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,errors='replace',timeout=120)
    return sorted(re.sub(r'finished in.*|blake3#\w+|cut at \d+|\d+ ends, up to poll \d+|\d+ x |thread .*','',l) for l in p.stdout.split('\n'))
base={t:[run(t,0),run(t,0)] for t in T}
print('not the same twice:',[t for t,(a,b) in base.items() if a!=b])
for n in sys.argv[2:]:
    d=[]
    for t in T:
        if base[t][0]!=base[t][1]: continue
        r=run(t,n)
        if r!=base[t][0]: d.append((t.split('zz_')[-1],next((x for x in r if x not in base[t][0]),'')[:230]))
    print(n,d or 'the same',flush=True)
