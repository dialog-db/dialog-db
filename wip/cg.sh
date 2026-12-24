cd /home/user/dialog-db/rust/dialog-repository; S=/tmp/claude-0/s/470504024691/scratchpad; B=$1; IFS='|' read L D T R W <<<"$2"
o=$(mktemp -p $S); ZZ_L=$L ZZ_D=$D ZZ_T=$T ZZ_R=$R ZZ_W=$W valgrind --tool=callgrind --collect-atstart=no --toggle-collect='*zz_measured*' --callgrind-out-file=$o $B zz_layouts --test-threads=1 > $o.log 2>&1
echo "$2|$(grep -o 'Collected : [0-9]*' $o.log | grep -o '[0-9]*$')|$(grep -c 'test result: ok. 1 passed' $o.log)"; rm -f $o $o.log
