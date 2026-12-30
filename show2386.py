import re
def rd(f):
    out=[]
    for r in open(f,errors='replace').read().split('RUN ----')[1:]:
        ls=[l for l in r.split('\n') if l.startswith('RUN')]
        out.append([(ls[i][4:],ls[i+1][7:]) for i in range(0,len(ls)-1,2)])
    return out
A,B=rd('/home/user/tools/out/2386-fix.txt'),rd('/home/user/tools/out/2386-base.txt')
bad=[q for q in A[0][:2]+B[0][:2] if '!!' in q[1]]
if bad: print('SETUP',[q[1][:400] for q in bad]); raise SystemExit
def s(a):
    a=a.strip()
    if a.startswith('!!'): return 'REFUSED['+re.sub(r'^!! line \d+, column (\d+): ',r'\1: ',a)[:170]+']'
    return re.sub(r':(l|o)/(any|v2?)\*? ','',a[3:])[:140]
for a,b in zip(A,B):
    print('*',a[2][0][len('(rule (deduce (?s :o/v* ?u)) '):-1])
    for i,n in ((2,'rule'),(3,'  rows'),(4,'select'),(6,'  rows v2')):
        x,y=s(a[i][1]),s(b[i][1])
        if x==y: print('   ',n,'both:',x or 'ok')
        else: print('   ',n,'HERE:',x or 'ok','\n    '+' '*len(n),'WAS: ',y or 'ok')
