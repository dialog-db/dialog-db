import re,sys,os
for root in sys.argv[1:]:
    for d,_,fs in os.walk(root):
        for f in fs:
            p=os.path.join(d,f)
            if not f.endswith('.rs') or re.search(r'tests?([/_.]|\b)',p[len(root):]): continue
            s=open(p).read(); cut=len(s)
            m=re.search(r'\n#\[cfg\((all\()?test',s)
            if m and re.match(r'\n#\[cfg\([^\n]*\n(#\[[^\n]*\n)*mod \w+ \{',s[m.start():]): cut=m.start()
            h,t=s[:cut],s[cut:]
            n=re.sub(r'\.sort(_unstable)?\(\)','.arrange()',h); n=re.sub(r'\.sort(_unstable)?_by\(','.arrange_by(',n); n=re.sub(r'\.sort(_unstable|)(_by_key|_by_cached_key)\(','.arrange_by_key(',n)
            if n==h: continue
            m=re.search(r'^(pub )?use |^(pub )?mod ',n,re.M)
            at=m.start() if m else 0
            # above attributes of that line
            while at and n[:at].rstrip('\n').split('\n')[-1].startswith(('#[','///')): at=n[:at-1].rfind('\n')+1
            n=n[:at]+'use dialog_common::Arrange as _;\n'+n[at:]
            open(p,'w').write(n+t); print(p)
