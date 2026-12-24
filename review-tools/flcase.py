from flrun import *
def fresh(n):
    d=f'{W}fld/c{n}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d); return d
def say(r,*c):
    for x in c: print(f'  {r.v}{r.i} {x:10} -> {r.do(x)[:260]}')
for v in sys.argv[1]:
    print('== stale cache, replica of',v); d=fresh('s'+v); a=R(0,'f',d); b=R(1,v,d)
    say(b,'put mine'); say(a,'put a','push'); say(b,'pull','look'); b.to('f'); print('  upgraded'); say(b,'look','level','assume','assume','push','pull','assume','look','level','push'); a.stop(); b.stop()
