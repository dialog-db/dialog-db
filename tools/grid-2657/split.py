import sys,io,contextlib,collections,runpy
d,a,b=sys.argv[1:4]
with contextlib.redirect_stdout(io.StringIO()): v=runpy.run_path(__import__('os').path.join(__import__('os').path.dirname(__import__('os').path.abspath(__file__)), 'versus.py'))
late,W,wrote,unsent=v['late'],v['wrongs'],v['wrote'],v['unsent']
for p in (a,b):
    c=collections.Counter(); ex={}
    for i in W[p]:
        k=('written before the push' if wrote(late[i][3]) else 'nothing written before the push','unsent on 0.5' if unsent(late[i][4]) else 'all sent on 0.5'); c[k]+=1
        if k not in ex or len(late[i][3]+late[i][4])<len(ex[k][0]+ex[k][1]): ex[k]=(late[i][4],late[i][3])
    print(p); [print('  ',c[k],k,ex[k]) for k in c]
# #2676: an edit on 0.6 made after the editor's own push, both moved by themselves
def after(i):
    st=[s.split(':') for s in late[i][3].split()]; out=False
    for w in 'ABC':
        m=[k for k,s in enumerate(st) if s[0]==w and s[1]=='m']
        if not m: continue
        s_=[k for k,s in enumerate(st) if s[0]==w and s[1]=='s' and k>m[0]]; e=[k for k,s in enumerate(st) if s[0]==w and s[1]=='e']
        if s_ and e and e[0]>s_[0] and any(s[0]!=w and s[1]=='m' for s in st): out=True
    return out
rows=[i for i in late if after(i) and ':e:' not in late[i][4]]
print('edit after the own push, another moved by itself, nothing written on 0.5:',len(rows)); 
for p in (a,b):
    x=[i for i in rows if i in W[p]]; print(p,len(x)); 
    for i in sorted(x,key=lambda i:len(late[i][3]))[:4]: print('   ',late[i][3],W[p][i])
