"""chk.py's forms less the views, as one document a file for the probe."""
import sys
P='/tmp/claude-0/s/098252638912/scratchpad/port/'
src=open(P+'one.py').read().split("a=sys.argv[2:]")[0]
a=sys.argv; sys.argv=['x','n']; g={}; exec(src,g)
print('# all')
for f in a[1:-1]: print('+ '+' '.join(x for x in g['forms'](open(f).read()) if not x.startswith('(view/html')))
print(open(a[-1]).read())
