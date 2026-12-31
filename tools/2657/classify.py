import re,subprocess,os,sys
B='/tmp/claude-0/s/811115276875/scratchpad/bin/ca6'
jobs=[(2,'A',[70,202,207]),(3,'A',[26,53,54,70,88,154,163,174,199]),(2,'REVIEW_Y',[1002,1130,1224,1241,1278]),(3,'REVIEW_Y',[1002,1008,1022,1137,1148]),(2,'REVIEW_RULE',[2026]),(3,'REVIEW_RULE',[2131,2282])]
def cell(l,name):
    m=re.search(re.escape(name)+r':(.*?);',l); return [(v,int(max(int(x) for x in re.findall(r'"(\d+)@',e))),e) for v,e in re.findall(r' ?([^\[\]]+)(\[[^\]]*\])',m.group(1))] if m else []
for d,x,seeds in jobs:
  for s in seeds:
    o=subprocess.run([B,'review::c1','--nocapture'],env={**os.environ,x:'1','REVIEW_SEEDS':f'{s}..{s+1}','REVIEW_DEVICES':str(d)},capture_output=True,text=True).stdout
    ls=[l for l in o.split('\n') if l.startswith('T   ') and re.match(r'T   (\d|hub):',l)]
    c='NEW' if ': rule on' in o else 'id:view'
    fin=max((cell(l,c) for l in ls if l.startswith('T   0:')),key=lambda r:0) if 0 else cell([l for l in ls if l.startswith('T   0:')][-1],c)
    r=sorted(fin,key=lambda v:-v[1])
    if len(r)<2: print(s,d,c,'only',r); continue
    win=r[0]
    hits=[]
    prev={}
    for l in ls:
        n=l[4:l.index(':')]
        now=cell(l,c)
        me={'Hco6':'0','Hv9a':'1','Lv4m':'2'}[re.findall(str(win[1])+'@(....)',win[2])[0]]
        if n==me and any(v[0]==win[0] and v[2]==win[2] for v in now):
            old=prev.get(n,''); 
            print(s,d,c,'read',win[0],win[1],'over',[(v[0],v[1]) for v in r[1:]],'| carrier',n,'held the other when it wrote:',any(v[0]==w[0] and v[2]==w[2] for w in r[1:] for v in cell(old,c)),[(v[0],v[1]) for v in cell(old,c)+(cell(old,'OLD') if c=='NEW' else [])]); break
        prev[n]=l
