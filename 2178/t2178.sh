# sh t2178.sh DB AHEAD 'fields': the blocks of each trip on both builds
for w in base fix; do echo "== $w"; (cd /home/user/$w/rust/dialog-notation; ZZ_TRACE=1 ZZ_FROM=$1 ZZ_TO=$(($1+1)) ZZ_FIELDS="$3" RUST_MIN_STACK=33554432 CARGO_MANIFEST_DIR=$PWD /home/user/tools/zt-$w.bin --nocapture 2>&1) | A=$2 python3 -c "
import sys,os
buf=[]
for l in sys.stdin:
    l=l.strip()
    if 'TRIP ' in l or l.startswith('WHY'): buf.append(l[l.find('TRIP') if 'TRIP ' in l else 0:])
    if 'OPT ' in l:
        if '|'+os.environ['A']+'|' in l[l.index('OPT'):][:60].replace('|true|true','|T|true') or True:
            out=[];last=None;n=0
            for b in buf:
                if b.startswith('TRIP'):
                    d=int(b.split()[1])
                    if d==1 and last not in (1,None): out=[];n=0
                    if d!=last and n: out.append(str(n)); n=0
                    last=d; n+=1
                else:
                    if n: out.append(str(n)); n=0; last=None
                    out.append('['+b[4:]+']')
            if n: out.append(str(n))
            print(l[l.index('OPT'):][:150]); print('   ',' '.join(out)[:900])
        buf=[]
"; done
