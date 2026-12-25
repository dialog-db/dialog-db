S=${S}; cd $S/keep-1688
bash r.sh base ph4 1500 > all2.log 2>&1
for w in r1650 base; do for p in ph ph2 ph3 p1 p60; do bash r.sh $w $p 1500; done; done >> all2.log 2>&1
for w in r1650 base; do cd $S/$w/rust/dialog-notation; export CARGO_MANIFEST_DIR=$PWD; WINDOWS=$S/keep-1688/windows timeout 1500 $S/zk-$w zz_trips::zz_trips --exact --nocapture > $S/keep-1688/t-$w 2>&1; done; cd $S/keep-1688
for p in pL p900; do for w in r1650 base; do bash r.sh $w $p 1800; done; done >> all2.log 2>&1; echo ALL2END >> all2.log
