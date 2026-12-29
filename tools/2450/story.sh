#!/bin/bash
# OLD and NEW name the device programs of 0.5.0 and of the release under review.
p() { echo "== step"; local bin=$NEW; [ "$1" = old ] && bin=$OLD
  OUT=$O SCRIPT="$2" RUST_MIN_STACK=134217728 $bin --exact play_natively --nocapture --test-threads 1 2>&1 | grep -E "^(vault|[a-z]+ [abc]\b)"; }
story() { O=$(mktemp -d)
p old "vault
new a
rules a labels
write a app.user/name user:ann Ann
push a
new b
pull b"
p new "$2 b
write b app.user/name user:bob Bob"
p $1 "push b"
p new "new c
pull c
needs c
write c app.user/name user:cat Cat
push c
show c"
p old "write a app.user/name user:amy Amy
write b app.user/name user:ben Ben"
p new "pull a
push a
pull b
push b
pull c
show c
pull a
show a"
rm -r "$O"; }
for how in open migrate; do diff <(story new $how) <(story old $how) && echo "$how: the same in every step"; done
