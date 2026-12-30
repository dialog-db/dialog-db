S=/tmp/claude-0/s/811115276875/scratchpad
r(){ OUT=$1 SCRIPT="$3" timeout 100 $S/bin/$2 play_natively --nocapture --exact 2>&1 | grep "ERROR\|show\|migrate\|panicked"; }
new="$1"; m="$2"
for who in "a alone" "a, then b" "b, then a"; do for case in 1 2; do d=$(mktemp -d $S/arr.XXXX)
r $d dev-old "vault
new a
new b
write a app.user/name user:bob Bob
push a
pull b
write a app.user/name user:ann Ann
$( [ $case = 1 ] && echo 'push a')
rules b labels
$( [ $case = 1 ] && echo 'pull b')
push b
pull a"
echo "== $new $m, $who, ann $( [ $case = 1 ] && echo 'came to b after' || echo 'only on a')"
mv(){ echo "pull $1"; echo "$m $1"; echo "show $1"; echo "write $1 app.user/note id:$1 x"; echo "show $1"; echo "pull $1"; echo "push $1"; }
case "$who" in "a alone") s="$(mv a)";; "a, then b") s="$(mv a; mv b)";; *) s="$(mv b; mv a)";; esac
r $d $new "$s
pull a
push a
pull b
push b
pull a
show a" | grep -v "^migrate.*rules converted" | cut -c1-330; rm -r $d; done; done
