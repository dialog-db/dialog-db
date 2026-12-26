# run.sh BIN TAG FILES... : live, four processes
S=/path/to/scratch
K=$S/keep-1450/kr
b=$1
t=$2
shift 2
cd $S/r1650/rust/dialog-notation
printf '%s\n' "$@" | split -n r/4 - $K/L.$t.
for p in $K/L.$t.a?; do
  (FILES=$(paste -sd, $p) SHOW=1 timeout 1700 $S/$b view::zz_own::zz_live --exact --nocapture > $p.out 2>&1) &
done
wait
cat $K/L.$t.a?.out > $K/$t.out
