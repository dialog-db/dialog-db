S=/tmp/claude-0/s/610851845494/scratchpad; cd /home/user/round/rust/dialog-notation; export RUST_MIN_STACK=67108864 TMPDIR=$S/tmp ZRUNS=1
rm -f $S/zn-*.log
( ZBARE=1 ZONLY=quarter+text timeout 1500 $S/zm.exe zz_num --nocapture > $S/zn-1.log 2>&1; ZBARE=1 ZONLY=third timeout 900 $S/zm.exe zz_num --nocapture > $S/zn-5.log 2>&1 ) &
( ZN=1000 timeout 2400 $S/zm.exe zz_num --nocapture > $S/zn-2.log 2>&1 ) &
( ZN=5000 timeout 2400 $S/zm.exe zz_num --nocapture > $S/zn-3.log 2>&1 ) &
( ZN=5000 ZBARE=1 ZONLY=quarter+text timeout 1200 $S/zm.exe zz_num --nocapture > $S/zn-4.log 2>&1; ZN=1000 ZWIDE=3000 timeout 1200 $S/zm.exe zz_num --nocapture > $S/zn-6.log 2>&1 ) &
wait; echo done
