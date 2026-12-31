cd /tmp/claude-0/s/020706514805/scratchpad/app
for i in 1 2 3; do for s in 3 2; do for v in 0 3 4; do echo "$i $v $s $(node fv3.mjs http://localhost:90${v}${s} /tmp/claude-0/s/020706514805/scratchpad/rel/st-four)"; done; done; done
for i in 1 2 3; do for v in 0 3 4; do echo "$i $v 1 $(node fv3.mjs http://localhost:90${v}1 /tmp/claude-0/s/020706514805/scratchpad/rel/st-four)"; done; done; echo ENDED
