"""slim.py <checkout>: leaves of dialog-repository's unit tests those this review's programs need."""
import re,os,sys
os.chdir(sys.argv[1]+'/rust/dialog-repository/src')
keep={'migrate_once_tests','cold_lookup_tests'}
for d,_,fs in os.walk('.'):
    for f in fs:
        p=os.path.join(d,f)
        if not f.endswith('.rs') or any(k in p for k in keep): continue
        o=s=open(p).read()
        s=re.sub(r'(#\[cfg\((?:test|all\([^\n]*test[^\n]*\))\)\]\n(?:#\[[^\n]*\]\n)*)(?:pub(?:\(\w+\))? )?mod (\w+);\n',lambda m:m.group(0) if m.group(2) in keep else '',s)
        while (m:=re.search(r'\n#\[cfg\(test\)\]\n(?:#\[[^\n]*\]\n)*(?:pub(?:\(crate\))? )?mod (\w*tests\w*) \{\n',s)):
            s=s[:m.start()+1]+s[s.index('\n}\n',m.end())+3:]
        s=re.sub(r'#\[cfg\(test\)\]\n(?:pub(?:\(\w+\))? )?use [^;]*_tests[^;]*;\n','',s)
        if s!=o: open(p,'w').write(s)
