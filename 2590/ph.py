import re
from datetime import datetime as D
p=lambda s:D.fromisoformat(s[:19])
for l in open('jobs'):
    j,r,c,_,n,s,e=l.split()
    if 'native' not in n: continue
    try:t=open(j+'.log',errors='replace').read()
    except: continue
    m=re.search(r'^(\S+)\s+Starting \d+ tests',t,re.M)
    if not m: continue
    ts=lambda pat:next((round((p(x[1])-p(s)).total_seconds()/60) for x in re.finditer(r'^(\S+) .*'+pat,t,re.M)),None)
    h=re.search(r'Highest use: (\d+)',t)
    print(n[6:-1],s[5:16],'deps',ts(r"building '/nix/store/\S+-tests-\S*deps"),'arch',ts(r"building '/nix/store/\S+-tests-native-(?:debug|release)-[\d.]+\S*\.drv"),'tests',ts(r'Starting \d+ tests'),'end',ts(r'Summary \['),'swap',h and h[1])
