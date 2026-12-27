"""Compares each element's method, getter, setter and attribute dictionaries of a
YAML file with the entries of the ported one."""
import re,sys,yaml
L='/home/user/tonk-labs/tonk/rust/tonk-core/assets/library/'
class T(yaml.SafeLoader): pass
T.add_constructor('!include/text',lambda l,n:open(L+l.construct_scalar(n)).read())
T.add_multi_constructor('',lambda l,s,n:None if s not in() else None)
for f in sys.argv[1:]:
    src=open(L+f+'.yaml').read(); i=src.index('\nelement!:')+1
    m=re.search(r'\n\S',src[i+5:]); b=src[i:i+5+m.start()+1] if m else src[i:]
    d=yaml.load(b,T)['element!']
    want={(k,n):v for k in('method','getter','setter','attribute') for n,v in d.get(k,{}).items()}
    t=open(f't2/{f}.clj').read()
    got={(k,n):re.sub(r'\\(.)',r'\1',v) for k,n,v in re.findall(r':element/(method|getter|setter|attribute) \{"([\w-]+)" "((?:[^"\\]|\\.)*)"\}',t)}
    print(f,'entries',len(want),'same',sum(got.get(k)==v for k,v in want.items()),'other',[k for k in set(want)|set(got) if want.get(k)!=got.get(k)][:5])
