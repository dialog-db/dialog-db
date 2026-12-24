import json,glob,os,sys
k='instructions_outside_allocator'
for f in sorted(glob.glob(sys.argv[1]+'/*.json')):
    n=os.path.basename(f); a=json.load(open(f))
    try: b=json.load(open(sys.argv[2]+'/'+n))
    except Exception as e: print(n,e); continue
    x,y=a.get(k),b.get(k); q=lambda d:d['allocations']['alloc.calls']
    if x: print("%-22s %11d %11d %+9d %+.2f%% allocs %+d %s%s"%(n[:-5],x,y,y-x,100*(y-x)/x,q(b)-q(a),'' if a['outcome']==b['outcome'] else 'OUTCOME ','' if a['counters']==b['counters'] else 'counters'))
