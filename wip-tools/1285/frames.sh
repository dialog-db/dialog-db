S=/tmp/claude-0/s/141014236422/scratchpad; cd $S/fr; rm -f table.tsv err.txt
for n in 500 2000 8000; do for s in relation join rule rule-chain closure-short carry-chain carry-elected pick-max derived-one record optional; do for v in int 1243; do
timeout 240 $S/frame-$v $s $n 2>$S/fr/e | sed "s/^/$v\t/" >> table.tsv; c=${PIPESTATUS[0]}; [ $c = 0 ] || echo "$v $s $n exit $c $(tail -2 e)" >> err.txt
done; done; echo "done $n $(date +%T) load $(cut -d' ' -f1 /proc/loadavg)"; done
