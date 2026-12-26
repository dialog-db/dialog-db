import json,sys,collections,re
xs=[json.loads(l) for f in sys.argv[1:] for l in open(f)]
c=collections.Counter(); g=collections.defaultdict(list)
for x in xs:
    h,t=x['here'],x['there']
    hr=h[0][:5] in('RULES','ERR n','ERR c') ; tr=t[0].split(' ')[0] in('RULES','STORE','TOLD','ERR')
    k=('both refuse' if hr and tr else 'WRITTEN only refuses' if hr else t[0].split(' ')[0]+' stored refuses' if tr else 'same' if h==t else 'DIFFERENT')
    c[k]+=1; g[k].append(x)
print(c)
for k in g:
    if k in('same','both refuse'): continue
    m=collections.Counter(); 
    for x in g[k]:
        w=re.sub(r'\?\S+|#\w+|\d+','_',(x['there'][0] if 'stored' in k else x['here'][0])[-120:]) if k!='DIFFERENT' else 'd'
        m[w]+=1
        if m[w]<=(12 if k=='DIFFERENT' else 2): print('##',k,'\n  ',x['rules'][-330:],'\n   H',x['here'][:2],'\n   T',[a[-260:] for a in x['there'][:2]],'\n   B',x['back'][-330:] if k=='DIFFERENT' else '')
    print(k,m.most_common(12))
