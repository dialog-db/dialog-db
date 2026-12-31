cd /home/user/base/rust/dialog-repository; O=/home/user/tools/out
for b in bin-opt1 bin-opt0; do $O/$b --list 2>/dev/null | grep ': test$' | sed 's/: test$//' > $O/$b.list; done
sort $O/bin-opt1.list > /tmp/claude-0/s/301417822180/scratchpad/a; sort $O/bin-opt0.list > /tmp/claude-0/s/301417822180/scratchpad/b
comm -12 /tmp/claude-0/s/301417822180/scratchpad/a /tmp/claude-0/s/301417822180/scratchpad/b > $O/common; awk 'NR%25==7' $O/common > $O/sample; wc -l $O/common $O/sample
for b in bin-opt0 bin-opt1; do s=$(date +%s%N); xargs -P4 -I{} sh -c 'timeout 300 '$O/$b' --exact "{}" >/dev/null 2>&1 || echo "FAIL {}"' < $O/sample > $O/$b.res; echo "$b ms $(( ($(date +%s%N)-s)/1000000 )) fails $(wc -l < $O/$b.res)"; head -5 $O/$b.res; done
