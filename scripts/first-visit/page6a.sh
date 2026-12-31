#!/bin/bash
# page6a.sh TREE NAME WORKER: the whole page of TREE around the worker /home/user/out/WORKER, with an analytics key whose host is nobody
set -e
export PATH=/home/user/tools/trunk/bin:/home/user/tools/wb/bin:/home/user/tools/binaryen/bin:$PATH CARGO_INCREMENTAL=0 RUSTUP_TOOLCHAIN=1.99.0 CARGO_NET_OFFLINE=true
export TONK_POSTHOG_KEY=measure TONK_POSTHOG_HOST=http://127.0.0.1:9
T=$1; N=$2; O=/home/user/out/$3; D=/home/user/dist/$N; export CARGO_TARGET_DIR=/home/user/tonk-exp/target
cd $T; date
cargo build --target wasm32-unknown-unknown --profile wasm-release --manifest-path rust/tonk-guest/Cargo.toml --bin guest
cd rust/tonk-ui
python3 -I - <<'P'
import re
s=open('index.html').read(); n=re.sub(r'<link\s+data-trunk\s+rel="rust"\s+data-bin="worker".*?/>','',s,flags=re.S); assert n!=s
open('.index.rel.html','w').write(n)
P
cp scripts/hash-guest.sh /tmp/hg-$N.sh; grep -v 'stamp-service-worker.sh" "' /tmp/hg-$N.sh > scripts/hash-guest.sh
trap "cp /tmp/hg-$N.sh $T/rust/tonk-ui/scripts/hash-guest.sh; rm -f $T/rust/tonk-ui/.index.rel.html" EXIT
rm -rf $D; mkdir -p $D
trunk build --release true "$PWD/.index.rel.html" --html-output index.html --dist $D --config Trunk.toml
cp $O/worker.js $D/; cp $O/ship.wasm $D/worker_bg.wasm; mkdir -p $D/snippets; cp -rn $O/snippets/. $D/snippets/
sh scripts/stamp-service-worker.sh $D; echo PAGE $N; date
