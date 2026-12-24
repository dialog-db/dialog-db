from flrun import *
def fresh(n):
    d=f'{W}fld/c{n}'; shutil.rmtree(d,ignore_errors=True); os.makedirs(d); return d
def say(r,*c):
    for x in c: print(f'  {r.v}{r.i} {x:10} -> {r.do(x)[:260]}')
print('== a newer head, read as a snapshot'); d=fresh('n'); a=R(0,'g',d); b=R(1,'f',d); say(b,'put mine'); say(a,'put a','push'); say(b,'pull','peek','peekin','look','level','assume','push')
print('== the head in its own storage is newer'); b.stop(); b.v='g'; b.start(False); say(b,'level','pull','level'); b.to('f'); print('  reopened:',b.ready); a.stop()
print('== a clone reads while a refresh is refused')
d=fresh('m'); a=R(0,'f',d); say(a,'put a','level'); g=R.__new__(R); g.i,g.v,g.d=0,'g',d; g.start(False); say(g,'put b','level'); say(a,'refresh','race 2000','look','put c','look'); g.stop(); a.stop()
