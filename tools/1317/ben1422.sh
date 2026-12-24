K=/SCRATCH
export CARGO_INCREMENTAL=0 RUST_MIN_STACK=33554432
git -C $K/basewt checkout -q --detach refs/scratch/int
for w in basewt soakwt; do
  case $w in basewt) export CARGO_TARGET_DIR=$K/tbase;; *) export CARGO_TARGET_DIR=$K/t1422;; esac
  cp $K/zz_bench1422.rs $K/$w/rust/dialog-notation/tests/zz_bench1422.rs
  cd $K/$w/rust; B=$(cargo test --release -p dialog-notation --test zz_bench1422 --no-run 2>&1 | tee $K/out/bb-$w.log | sed -n 's/.*(\(.*\))$/\1/p' | tail -1)
  rm $K/$w/rust/dialog-notation/tests/zz_bench1422.rs
  case $B in /*) ;; *) B=$K/$w/rust/$B;; esac; cp $B $K/pbins/bench-$w; echo $w $B
done
for i in 1 2 3 4 5 6; do for w in basewt soakwt; do $K/pbins/bench-$w --nocapture 2>&1 | grep "^MS\|^ROWS\|panicked" | sed "s/^/$w /"; done; done > $K/out/ben1422.txt
cmp $K/pbins/bench-basewt $K/pbins/bench-soakwt && echo SAME BINARY
python3 - <<'P'
import re,statistics as st,collections
d=collections.defaultdict(list)
for l in open('/SCRATCH/out/ben1422.txt'):
    m=re.match(r'(\w+) MS (\S+) ([\d.]+) rows (\d+)',l)
    if m: d[m[2],m[1]].append(float(m[3]))
    elif 'panick' in l: print(l)
for k in dict.fromkeys(a for a,_ in d): print(k,*[f"{w} {st.median(d[k,w]):.1f} [{min(d[k,w]):.1f}-{max(d[k,w]):.1f}]" for w in ('basewt','soakwt') if d[k,w]])
P
