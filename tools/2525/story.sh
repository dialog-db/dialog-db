#!/bin/bash
# OLD, NEW: the device programs of 0.5.0 and of the release under review.
p() { local bin=$NEW; [ "$1" = old ] && bin=$OLD
  OUT=$O SCRIPT="$2" RUST_MIN_STACK=134217728 timeout 200 $bin --exact play_natively --nocapture --test-threads 1 2>&1 | grep -aE "^(vault|[a-z]+ [a-z]\b)|panicked|Error|error|damaged" | cut -c1-330; }
begin() { O=$(mktemp -d -p $T); echo "=== $1"; }
head_of() { find $O/shared -type f -printf '%T@ %p\n' | grep -v "/archive/\|/blob\|credential" | sort -n | tail -3; }
hurt() { find $O/shared -type f | grep -i "memory" | grep -v "credential\|/archive/" > $O/list; cat $O/list | sed "s,$O,,"; while read f; do printf 'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx' > "$f"; done < $O/list; }
begin "0.5.0 a and b synced; both move to 0.6, the head is damaged; a new device c"
p old "vault
new a
rules a labels
write a app.user/name user:ann Ann
push a
new b
pull b"
echo "-- a 0.6 device joins a remote 0.5.0 wrote"
p new "new d
pull d
needs d
show d"
hurt
echo "-- c never synced"
p new "new c
pull c"
p new "migrate c
write c app.user/name user:cat Cat
push c"
echo "-- b, synced on 0.5.0, in the middle: not yet migrated"
p new "needs b
pull b
push b"
p new "migrate b
push b"
p new "pull c
push c
show c"
rm -rf $O
begin "0.5.1/0.5.0 first push to a new remote read by 0.6, and 0.6 first push to a new remote"
p new "vault
new a
pull a
write a app.user/name user:ann Ann
push a
new b
pull b
show b"
rm -rf $O
