# live.sh TREE PREFIX OUT : 4 processes
cd $S/$1/rust/dialog-notation; ls $S/keep-1450/tw/$2 | sort -V | split -n l/4 - $S/keep-1450/tw/L.$3.
for p in $S/keep-1450/tw/L.$3.a?; do (FILES=$(paste -sd, $p) SHOW=1 timeout 1700 $S/zv-$1 view::zz_own::zz_live --exact --nocapture > $p.out 2>&1) & done; wait; cat $S/keep-1450/tw/L.$3.a?.out > $S/keep-1450/tw/$3.out; rm $S/keep-1450/tw/L.$3.*
