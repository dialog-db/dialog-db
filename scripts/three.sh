cd "$(dirname "$0")"
for i in 0 1 2; do for s in 3 2 1; do for v in 0 1 2; do echo "$i $v $s $(node firstvisit.mjs http://localhost:90${v}${s} /tmp/tonk-first)"; done; done; done; echo ENDED
