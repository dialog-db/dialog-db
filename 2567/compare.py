import re,sys
def cases(w):
    out=[]
    for l in open(f'{sys.argv[1]}-{w}.txt'):
        l=l.rstrip(); m=re.search(r'"case" "(.*?)"',l)
        if m and l.startswith('RUN (select'): out.append([m.group(1),'raw','','']); continue
        if not out: continue
        if 'RUN upgrade' in l: out[-1][1]='upgraded'
        if '-> [' in l and ':k/s' in l: out[-1][2]=' '.join(re.findall(r'p:\d :k/s \{\\"\w\\" \\"\w+\\"\}',l)).replace(' :k/s','').replace('\\"','')
        if ':r/aside*' in l and '->' in l: out[-1][3]='ASIDE'
        if '!!' in l: out[-1][3]+=l[:220]
    return out
for a,b in zip(cases('base'),cases('fix')): print('DIFF' if a!=b else 'same',a[0],a[1],'| base',a[2],a[3],'| here',b[2],b[3])
