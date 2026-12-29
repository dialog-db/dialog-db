"""Writes the examples of MOVING.md for both sides: moving.py OUT_DIR. new.txt has
them with facts and reads; facts.yaml has the facts of the old side.
A pair is a ```yaml block and the ```clojure block after it. OUT_DIR gets old-N.yaml,
one for each, and new.txt, a script of the checker (a branch for each pair)."""
import os,re,sys
sys.path.insert(0,os.path.join(os.path.dirname(os.path.abspath(__file__)),'..'))
here=os.path.dirname(os.path.abspath(__file__))
t=open(os.path.join(here,'MOVING.md')).read()
def forms(t):
    out=[];d=0;cur='';q=False;i=0
    while i<len(t):
        c=t[i]
        if q:
            if c=='\\': cur+=t[i:i+2]; i+=2; continue
            q=c!='"'; cur+=c
        elif c==';':
            while i<len(t) and t[i]!='\n': i+=1
            continue
        else:
            q=c=='"'; d+=c in '([{'; d-=c in ')]}'; cur+=' ' if c=='\n' else c
            if d==0 and cur.strip(): out.append(' '.join(cur.split())); cur=''
        i+=1
    return out
pairs=re.findall(r'\n## ([^\n]*)\n(?:(?!\n## ).)*?```yaml\n(.*?)```(?:(?!```).)*```clojure\n(.*?)```',t,re.S)
os.makedirs(sys.argv[1],exist_ok=True); new=[]
for n,(title,old,clj) in enumerate(pairs):
    open(f'{sys.argv[1]}/old-{n}.yaml','w').write(old); new.append([title,forms(clj)])
    print(n,title)
import json; json.dump(new,open(f'{sys.argv[1]}/new.json','w'),indent=1)
