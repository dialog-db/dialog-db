# python3 zw.py ONE.txt [OTHER.txt]: compares what an effect that waited fired for
# with what one that never waited did, in each output of zz_withdrew_steps, and
# the steps of each save between the two outputs.
import re,sys
def r(f):
    s,fi={},{}
    for l in open(f):
        m=re.match(r'ZW (\d+) (\d+) away (\w+) (\[".*?"\]) (\[\[.*\]\]|refused.*) blocks (\d+)',l)
        if m: s[(int(m[1]),m[3],int(m[2]))]=(m[4],m[5],int(m[6])); continue
        m=re.match(r'ZW (\d+) away (\w+) held (\[.*?\]) fired \[(.*)\]',l)
        if m: fi[(int(m[1]),m[2])]=(set(re.findall(r'doc:\d+ String\(.*?\)',m[4])),m[3])
    return s,fi
R=[r(f) for f in sys.argv[1:]]
for f,(s,fi) in zip(sys.argv[1:],R):
    runs=sorted({k[0] for k in fi}); more=[x for x in runs if fi[(x,'true')][0]-fi[(x,'false')][0]]; less=[x for x in runs if fi[(x,'false')][0]-fi[(x,'true')][0]]
    print(f.split('/')[-1],'runs',len(runs),'the one away fires more',len(more),'less',len(less),'refused',sum('refused' in v[1] for v in s.values()))
    for x in more[:4]: print('  more',x,fi[(x,'true')][1],[s[(x,'true',i)][0] for i in range(4)],sorted(fi[(x,'true')][0]-fi[(x,'false')][0]))
if len(R)>1:
    (a,fa),(b,fb)=R; print('saves',len(a),len(b),'steps differ',sum(a[k][1]!=b[k][1] for k in a),'blocks more',sum(b[k][2]>a[k][2] for k in a),'fewer',sum(b[k][2]<a[k][2] for k in a),'retract while away',sum(k[1]=='true' and '-rule' in b[k][0] for k in b))
