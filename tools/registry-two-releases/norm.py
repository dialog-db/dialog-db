
import sys,re
out=[];cur=[]
def flush():
    global cur
    if not cur: return
    names={}
    for l in cur:
        m=re.search(r'(did:key:\S+) dialog.branch/name String\("(.*)"\)',l)
        if m: names[m[1]]='<'+m[2]+'>'
    txt=[]
    for l in cur:
        for k,v in names.items(): l=l.replace(k,v)
        l=re.sub(r'did:key:[A-Za-z0-9]+','<did>',l); txt.append(l)
    out.append(sorted(txt)); cur=[]
for l in sys.stdin:
    l=l.rstrip()
    if 'DUMP' in l: cur.append(l[2:].replace('DUMP ',''))
    elif 'dump: done' in l: flush()
    elif 'done' in l: out.append(l[2:])
    else: flush(); out.append(l)
for x in out:
    print(x if isinstance(x,str) else '\n'.join('    '+y for y in x))
