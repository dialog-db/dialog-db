import os,sys,time,re
out=open(sys.argv[1],'w',1); t0=time.time()
while True:
    mi={l.split(':')[0]:int(l.split()[1]) for l in open('/proc/meminfo')}
    rows=[]
    for p in os.listdir('/proc'):
        if not p.isdigit(): continue
        try:
            c=open(f'/proc/{p}/comm').read().strip()
            if c not in('rustc','ld','cc1','collect2','lld','ld.lld','rust-lld') and not c.startswith('rustc'): continue
            a=open(f'/proc/{p}/cmdline').read().split('\0')
            s=dict(l.split(':',1) for l in open(f'/proc/{p}/status') if ':' in l)
            m=(int(s['VmRSS'].split()[0])+int(s['VmSwap'].split()[0]))//1024
            n=a[a.index('--crate-name')+1] if '--crate-name' in a else c
            if '--test' in a: n+=':test'
            if m>200: rows.append((m,n))
        except Exception: pass
    rows.sort(reverse=True)
    print(int(time.time()-t0),'used',(mi['MemTotal']-mi['MemAvailable'])//1024,'swap',(mi['SwapTotal']-mi['SwapFree'])//1024,' '.join(f'{n}={m}' for m,n in rows),file=out)
    time.sleep(3)
