import re,subprocess
K='/SCRATCH/'
def rd(d):
    o=subprocess.run(['callgrind_annotate','--threshold=100',K+d+'/subscribe-recursive.callgrind'],capture_output=True,text=True).stdout
    r={}
    for l in o.splitlines():
        m=re.match(r'\s*([\d,]+) \([^)]*\)\s+(.*)',l)
        if not m: continue
        n=re.sub(r'\[.*?\]$','',m[2]).split(':',1)[-1]
        r[n]=r.get(n,0)+int(m[1].replace(',',''))
    return r
a,b=rd('pf-base'),rd('pf-head')
for v,k in sorted(((b.get(k,0)-a.get(k,0),k) for k in set(a)|set(b)),key=lambda x:-abs(x[0]))[:22]: print(v,b.get(k,0),k[:230])
