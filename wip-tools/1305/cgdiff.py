import re,sys,subprocess
S='/tmp/claude-0/s/610851845494/scratchpad/'
def l(w,s,callee):
    t=subprocess.run(['callgrind_annotate','--tree=caller','--inclusive=yes','--threshold=100',S+f'{w}/{s}.callgrind'],capture_output=True,text=True).stdout
    block=[];best=[]
    for x in t.split('\n'):
        if not x.strip(): block=[]; continue
        block.append(x)
        if ' * ' in x and callee in x: best=block[:-1]; break
    d={}
    for x in best:
        m=re.match(r'\s*([\d,]+) \([^)]*\)\s+<\s+(.*?) \(([\d,]+)x\)',x)
        if not m: continue
        n=re.sub(r'^\S*?:','',m[2]); n=re.sub(r'\[[0-9a-f]{16}\]|::h[0-9a-f]{16}| \[.*$','',n)
        n=n[:int(sys.argv[5]) if len(sys.argv)>5 else 200]
        o=d.get(n,(0,0)); d[n]=(o[0]+int(m[1].replace(',','')),o[1]+int(m[3].replace(',','')))
    return d
a,b=(l(w,sys.argv[3],sys.argv[4]) for w in sys.argv[1:3])
for k in sorted(set(a)|set(b),key=lambda k:-abs(b.get(k,(0,0))[0]-a.get(k,(0,0))[0]))[:14]: print(b.get(k,(0,0))[0]-a.get(k,(0,0))[0],a.get(k),b.get(k),k)
