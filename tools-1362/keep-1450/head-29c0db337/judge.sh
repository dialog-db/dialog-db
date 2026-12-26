for s in 9101 9102 9103 9104 9105 9106; do for k in p q; do
python3 - $k$s.out <<'P'
import sys,re
o=open(sys.argv[1]).read().split('\n'); cur=[]; A=open('A.out','w'); B=open('B.out','w')
for l in o:
    if l.startswith('LIVE '): (B if l.split()[1].endswith('.t') else A).write('\n'.join(cur+[l])+'\n'); cur=[]
    elif l.startswith('  '): cur.append(l)
P
echo "== $k$s $(grep -h '^LIVE' $k$s.out | awk '{print $3}' | sort | uniq -c | tr '\n' ' ')"; TWICE=$([ $k = q ] && echo 1) python3 w3.py lived $s 100 12 x A.out | cut -c1-900 | head -14 | tr '\n' ' '; echo; [ $k = p ] && python3 lit.py judge A.out B.out | cut -c1-500 | tail -4; done; done
