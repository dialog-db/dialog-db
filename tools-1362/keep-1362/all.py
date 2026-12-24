import sys,glob; sys.path.insert(0,__import__('os').environ['S']+'/keep-1362')
from shr import live
for t in ('vh','vb'):
    for f,x in live(t,sorted(glob.glob(sys.argv[1]))).items(): print(t,f.split('/')[-1],x[:420])
