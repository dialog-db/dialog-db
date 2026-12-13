import re, sys
for p in sys.argv[1:]:
    s = open(p).read()
    n0 = s
    s = re.sub(r'\s*key: \?\w+(?: by: \?\w+)?\)', ')', s)
    s = re.sub(r'\s*by: \?\w+ key: \?\w+\)', ')', s)
    if s != n0:
        open(p, 'w').write(s)
        print('changed', p)
