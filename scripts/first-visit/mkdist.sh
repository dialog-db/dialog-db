#!/bin/bash
# mkdist.sh NAME: the page of tonk-new around the worker /home/user/out/NAME
set -e
export PATH=/home/user/tools/trunk/bin:/home/user/tools/wb/bin:/home/user/tools/binaryen/bin:$PATH CARGO_INCREMENTAL=0 RUSTUP_TOOLCHAIN=1.99.0
D=/home/user/dist; B=$D/base; mkdir -p $D
if [ ! -f $B/index.html ]; then
 cd /home/user/tonk-new/rust/tonk-ui; export CARGO_TARGET_DIR=/home/user/tonk-new/target
 # the worker's link is taken out: each worker is put in below
 python3 -I - <<'P'
import re
s=open('index.html').read()
n=re.sub(r'<link\s+data-trunk\s+rel="rust"\s+data-bin="worker".*?/>','',s,flags=re.S); assert n!=s
open('.index.rel.html','w').write(n)
P
 mkdir -p $B
 mv scripts/hash-guest.sh /tmp/hg.sh; grep -v 'stamp-service-worker.sh" "' /tmp/hg.sh > scripts/hash-guest.sh
 trap 'mv /tmp/hg.sh /home/user/tonk-new/rust/tonk-ui/scripts/hash-guest.sh; rm -f /home/user/tonk-new/rust/tonk-ui/.index.rel.html' EXIT
 trunk build --release true "$PWD/.index.rel.html" --html-output index.html --dist $B --config Trunk.toml
fi
for n in "$@"; do rm -rf $D/$n; cp -r $B $D/$n; O=/home/user/out/$n
 cp $O/worker.js $D/$n/worker.js; cp $O/ship.wasm $D/$n/worker_bg.wasm; mkdir -p $D/$n/snippets; cp -r $O/snippets/. $D/$n/snippets/
 sh /home/user/tonk-new/rust/tonk-ui/scripts/stamp-service-worker.sh $D/$n; done
ls -la $D/base | head -40
