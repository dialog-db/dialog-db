import re,glob,collections
def forms(t):
    # top forms, comments and strings minded
    out=[];d=0;s=None;i=0;ins=False
    while i<len(t):
        c=t[i]
        if ins:
            if c=='\\': i+=1
            elif c=='"': ins=False
        elif c==';':
            while i<len(t) and t[i]!='\n': i+=1
        elif c=='"': ins=True
        elif c in '([{':
            if d==0: s=i
            d+=1
        elif c in ')]}':
            d-=1
            if d==0: out.append(re.sub(r';[^\n"]*\n','\n',t[s:i+1]))
        i+=1
    return out
names={};one={}
F=[(f,x) for f in sorted(glob.glob('*.clj')) for x in forms(open(f).read())]
for f,x in F:
    m=re.match(r'\((?:concept|claim)\s+(:[\w./\-*!]+)\s+:the\s+([\w./\-]+)\s+:as\s+(\{.*)?',x,re.S)
    if m:
        n,the=m[1],m[2]
        if m[3] and ':' in m[3] and re.match(r'\{:\w',m[3]):
            a,b=the.rsplit('/',1)
            names[n]=[(k,f'{a}.{b}/{k}') for k in re.findall(r':([\w\-]+)\s',m[3])]
        else: names[n]=[(None,the)]
def rel(attr,rest):
    base=attr.rstrip('!').rstrip('*')
    r=names.get(base) or names.get(base+'*')
    if not r: return {base+'?'}
    if r[0][0] is None: return {r[0][1]}
    return {t for k,t in r if ':'+k in rest}
derived=collections.defaultdict(set);written=collections.defaultdict(set);sess=set()
PAIR=re.compile(r'(:[a-zA-Z][\w./\-]*/[\w\-]+[*!]?)\s')
for f,x in F:
    if x.startswith('(rule'):
        h=x[x.index('(deduce'):]; d=0
        for i,c in enumerate(h):
            d+=(c=='(')-(c==')')
            if d==0: break
        h=h[:i+1]
        for a in PAIR.findall(h)[:1]: 
            for r in rel(a,h): derived[r].add(f)
    elif x.startswith('(deduce'):
        h=x[x.index(':assert'):]
        for a in PAIR.findall(h):
            for r in rel(a,h): derived[r].add(f)
    elif x.startswith('(induce'):
        for part in re.findall(r':(?:assert|retract)\s+#\{(.*?)\}\}',x+'}',re.S) or [x[x.index(':assert') if ':assert' in x else x.index(':retract'):]]:
            for a in PAIR.findall(part):
                if a in(':session','xyz'): continue
                for r in rel(a,part): written[r].add(f+' effect')
    elif x.startswith('(assert'):
        for a in PAIR.findall(x):
            if a.startswith(':xyz') : continue
            for r in rel(a,x): written[r].add(f+' assert')
print(len(names),'names;',len(derived),'derived;',len(written),'written')
print('derived and written:')
for r in sorted(set(derived)&set(written)): print('  ',r,derived[r],written[r])
print('derived under a plain claim name:')
plain={v[0][1]:k for k,v in names.items() if v[0][0] is None}
for r in sorted(set(derived)&set(plain)): print('  ',r,plain[r],derived[r])
