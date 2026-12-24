K=/SCRATCH; cd $K/gen; B=$K/win/target/debug/build/dialog-notation/4b9385683fa11cc3/out/zz_gen-4b9385683fa11cc3; export RUST_MIN_STACK=33554432
g() { for i in 0 1 2 3; do ZZ_IN=$1.txt.$i ZZ_OUT=$2.$i $B zz_gen --nocapture > $K/gen/p$i.log 2>&1 & done; wait; cat $2.[0-3] > $2; echo "$1 $(wc -l < $2)"; grep -h "panicked" $K/gen/p?.log | head -3; }
g multi multi.out; python3 multi.py ck 400 5 multi.out | tail -12
g samer samer.out; M=ck python3 same.py | tail -5
g prop1 prop1.win; grep -c STANDING prop1.win; python3 propck.py prop1.win 4 | tail -5
g all all.win; grep -v STANDING all.m5 | grep . | sort > a1; grep -v STANDING all.win | grep . | sort > a2; wc -l a1 a2; diff a1 a2 | grep -c "^>"; diff a1 a2 | cut -c1-300 | head -16
