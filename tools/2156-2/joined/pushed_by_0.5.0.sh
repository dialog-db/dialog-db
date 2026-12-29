#!/bin/bash
# R14: a head this release minted, pushed by 0.5.0 from the same replica.
# OLD and NEW name the binaries of `web/device.rs` as a native test
# (`cargo test -p dialog-remote-fs --test device --no-run`) in each checkout.
O=$(mktemp -d)
p() { echo "== $1"; local bin=$NEW; [ "$1" = old ] && bin=$OLD
  OUT=$O SCRIPT="$2" RUST_MIN_STACK=134217728 $bin --exact play_natively --nocapture --test-threads 1 2>&1 | grep -E "^(vault|[a-z]+ [abc]\b)"; }
p old "vault
new a
rules a labels
write a app.user/name user:ann Ann
push a
new b
pull b"
p new "migrate b
write b app.user/name user:bob Bob"
p old "push b"
p new "new c
pull c
show c
write c app.user/name user:cat Cat
push c
pull b
show b"
rm -r "$O"
