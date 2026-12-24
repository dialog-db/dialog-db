K=/SCRATCH; cd $K/keyed
export CARGO_TARGET_DIR=$K/rtarget CARGO_INCREMENTAL=0
[ -d $K/soakwt ] || git worktree add -q --detach $K/soakwt cb16ba81c
for b in base:cb16ba81c fix:fix/layer-reads-agree; do
  cd $K/soakwt; git checkout -q -f --detach ${b#*:}; python3 $K/sp1423.py $K/soakwt
  cargo build --release -p dialog-soak > $K/out/sk-${b%%:*}.log 2>&1; echo soak ${b%%:*} $?
  cp $K/rtarget/release/soak $K/soak-l${b%%:*}
done
cd $K; for n in none broadband browser; do for b in base fix; do ./soak-l$b run --network $n --entities 300 --commits 4 --json-only > out/l-$n-$b.json 2> out/l-$n-$b.err; done; done
python3 - <<'P'
import json
K='/SCRATCH/out/'
for n in ['none','broadband','browser']:
  for b in ['base','fix']:
    try: r=json.load(open(f'{K}l-{n}-{b}.json'))
    except Exception as e: print(n,b,e); continue
    for p in r['phases']: print(f"{n:10} {b:5} {p['name']:9} trips {p['round_trips']} blocks {p['unique_blocks']} dup {p['duplicate_requests']}")
P
grep -H ROWS out/l-none-*.err
