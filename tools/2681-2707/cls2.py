import re,subprocess,os
B='/tmp/claude-0/s/811115276875/scratchpad/bin/m1'
new=[('2','A',[70,202]),('3','A',[26,53,54,70,88,154,163,174,199]),('2','REVIEW_Y',[1130,1241,1278]),('3','REVIEW_Y',[1002,1008,1022,1137,1148]),('2','REVIEW_RULE',[2241]),('3','REVIEW_RULE',[2131,2282])]
un=[('3','A',[113]),('2','REVIEW_Y',[1130,1180]),('3','REVIEW_Y',[1021,1102,1269])]
def cell(l,name):
    m=re.search(re.escape(name)+r':(.*?);',l)
    return [(v,frozenset(re.findall(r'"([^"]+)"',e))) for v,e in re.findall(r' ?([^\[\]]+)(\[[^\]]*\])',m.group(1))] if m else []
ed=lambda e:max(int(x.split('@')[0]) for x in e)
for call,jobs in (('2',new),(None,un)):
 for d,x,seeds in jobs:
  for s in seeds:
    env={**os.environ,x:'1','REVIEW_SEEDS':f'{s}..{s+1}','REVIEW_DEVICES':d,'REVIEW_TRACE':'1','RUST_MIN_STACK':'134217728'}
    if call: env['REVIEW_CALL']=call
    o=subprocess.run([B,'review::c1','--nocapture'],env=env,capture_output=True,text=True).stdout
    head=[l for l in o.split('\n') if l.startswith('C1 seed')]
    if not head: print(call,s,d,'RIGHT this time'); continue
    c='NEW' if ': rule on' in head[0] or '| rule on' in head[0] else 'id:view'
    if c=='NEW': twin='id:ruletwin'
    else: twin='id:twin'
    ls=[l for l in o.split('\n') if re.match(r'T   (\d):',l)]
    r=sorted(cell(ls[-1],c),key=lambda v:-ed(v[1])); t=sorted(cell(ls[-1],twin),key=lambda v:-ed(v[1]))
    win=r[0]; line=None; prev={}
    for l in ls:
        n=l[4]
        if any(v==win for v in cell(l,c)) :
            old=cell(prev.get(n,''),c)+(cell(prev.get(n,''),'OLD') if c=='NEW' else [])
            line=(n,[(v,sorted(e)) for v,e in old],[(v,sorted(e)) for v,e in cell(prev.get(n,''),twin)]); break
        prev[n]=l
    print(call,s,d,c,'read',win[0],sorted(win[1]),'| twin reads',[(v,sorted(e)) for v,e in t],'| before it was written, device',line[0] if line else None,'held',line[1:] if line else None)
