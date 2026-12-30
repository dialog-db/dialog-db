# ceil.py: what groups of functions weigh in the finished program, by emptying them (names from its name section)
import re,sys,collections,subprocess
sys.argv=['x','opt/named.opt.wasm']
src=open('crates.py').read().split("    by=collections")[0]; exec(src)
f='opt/named.opt.wasm'; raw=[names.get(k+imp,'?') for k in range(len(sizes))]
open('opt/n.txt','w').write('\n'.join(raw)); d=subprocess.run(['c++filt','-s','rust'],stdin=open('opt/n.txt'),capture_output=True,text=True).stdout.split('\n')
dem=[re.sub(r'\[[0-9a-f]+\]','',x) for x in d][:len(sizes)]
open('opt/named.txt','w').write('\n'.join('%d\t%s'%x for x in zip(sizes,dem))); print(len(sizes),sum(sizes),sum(x=='?' for x in raw))
