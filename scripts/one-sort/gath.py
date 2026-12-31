import re,sys,os
c=0
for root in sys.argv[1:]:
    for d,_,fs in os.walk(root):
        for f in fs:
            p=os.path.join(d,f)
            if not f.endswith('.rs') or re.search(r'tests?([/_.]|\b)',p[len(root):]): continue
            s=open(p).read(); cut=len(s); m=re.search(r'\n#\[cfg\((all\()?test[^\n]*\n(#\[[^\n]*\n)*mod \w+ \{',s)
            if m: cut=m.start()
            h,t=s[:cut],s[cut:]
            n=re.sub(r'\.collect::<\s*((std::collections::)?BTree)',r'.gather::<\1',h)
            def last(m):
                b=m.group(0); i=b.rfind('.collect()'); return b[:i]+'.gather()'+b[i+10:]
            n=re.sub(r'let (mut )?\w+: BTree(?:Map|Set)<[^;={}]*> =[^;]*?\.collect\(\);',last,n)
            if n==h: continue
            c+=len(re.findall(r'\.gather',n))
            if 'Arrange as _;' in n: n=n.replace('use dialog_common::Arrange as _;','use dialog_common::{Arrange as _, Gather as _};',1)
            else:
                m=re.search(r'^(pub )?use |^(pub )?mod ',n,re.M); at=m.start() if m else 0
                while at and n[:at].rstrip('\n').split('\n')[-1].startswith(('#[','///')): at=n[:at-1].rfind('\n')+1
                n=n[:at]+'use dialog_common::Gather as _;\n'+n[at:]
            open(p,'w').write(n+t)
print(c)
