s=open('gen9.py').read()
def sub(a,b):
    global s
    assert a in s,a
    s=s.replace(a,b)
sub("L=[':memory','memory:a','memory:b']","L=[':memory',':memory','memory:a','memory:b',':session',':session']")
sub("s.c={'memory:a':0,'memory:b':0}","s.c={'memory:a':0,'memory:b':0,':session':0}")
sub("if l!=':memory': s.c[l]+=k","if l!=':memory': s.c[l]+=k\n        if l==':session': s.p-=k")
sub("k=max(0,max(E)+3-at-1)","k=r.choice([0,0,4])")
sub("while any(abs(at+k+1-e)<2 for e in E): k+=1","")
sub("r.choice([1,1,2]),r.choice(L)","r.choice([1,2,3]),r.choice(L)")
sub("c.append('!watch\\n'+'\\n'.join(q))","c.append('!one\\n'+'\\n'.join(q[k] for k in ONE)); c.append('!watch\\n'+'\\n'.join(q[:3]+[q[4]]))")
sub("                c.append(q[4])\n","")
s=s.replace("import random","ONE=[0,1,2,3]\nimport random",1)
open('gen11.py','w').write(s)
