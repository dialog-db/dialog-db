import sys,re,collections; sys.path.insert(0,'/home/user/tools')
from parts import load
import table
H=re.compile(r'\[[0-9a-f]{5,}\]')
def owner(n):
    """crate::module that a function is about: its first name that is no helper's"""
    n=H.sub('',n)
    for m in re.finditer(r'(?<![\w:])([a-z_][a-z0-9_]*)((?:::[a-z_][a-z0-9_]*)*)',n):
        if m[2] and m[1] not in table.GEN: return m[1],m[2][2:]
    return 'generic',''
if __name__=='__main__':
    b,s,f=load(sys.argv[1]); C=collections.Counter(); K=collections.Counter()
    for n,o,l in f:
        c,m=owner(n); C[c]+=l; K[c+'::'+'::'.join(m.split('::')[:2 if c!='dialog_repository' else 4])]+=l
    print(C.most_common(48)); 
    for c in sys.argv[2:]: print('\n'.join(f'{l:8} {k}' for k,l in K.most_common() if k.startswith(c) and l>8000))
