"""Writes the facts of cmp.py/cmpp.py where the library reads them: layered.py LIB.clj FACTS... > script lines."""
import re,sys
lib=open(sys.argv[1]).read()
layer={}
for head in re.finditer(r'\((?:\?\S+|_|[a-z]\S*) ((?::\S+ \S+|:\S+ \(option \S+\))(?: :\S+ (?:\(option \S+\)|\?\S+))*) :in (:session|:channel)\)',lib):
    for name in re.findall(r'(?:^| ):(\S+) ',head.group(1)): layer[name]=head.group(2)
both=set(re.findall(r'\(\?\S+ :(\S+) \?\S+(?: :\S+ \?\S+)*\)',re.sub(r';.*','',lib)))
for f in sys.argv[2:]:
    for l in open(f):
        def fix(m):
            also=m.group(0)+' ' if m.group(1) in both else ''
            return also+m.group(0)[:-2]+f' :in {layer[m.group(1)]}))' if m.group(1) in layer and layer[m.group(1)] and ' :in ' not in m.group(0) else m.group(0)
        sys.stdout.write(re.sub(r'\(assert \(\S+ :(\S+) (?:"(?:[^"\\]|\\.)*"|[^\s()"]+)\)\)',fix,l))
