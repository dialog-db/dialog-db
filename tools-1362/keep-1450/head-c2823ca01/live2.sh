S=$S; K=$S/keep-1450/tw; cd $S/r1650/rust/dialog-notation; mkdir -p $K/o
for b in "" .t .b; do ls -d $K/[pq]9*-* | grep -E -- "-[0-9]+$(echo "$b" | sed 's/\./\\./')\$" | split -n l/4 - $K/o/L$b.
for p in $K/o/L$b.a?; do (FILES=$(paste -sd, $p) SHOW=1 timeout 1700 $S/zn-r1650 view::zz_own::zz_live --exact --nocapture > $p.out 2>&1) & done; wait; cat $K/o/L$b.a?.out > $K/o/N$b.out; done; echo LDONE
