# two.sh NAME FIRST LAST: two devices on wl-NAME.bin
O=/home/user/tools/out/two; mkdir -p $O; export RUST_MIN_STACK=67108864; cd /home/user/fix/rust/dialog-soak
seq $2 6 $3 | xargs -P2 -I{} sh -c 'ZZ_FIRST={} ZZ_COUNT=6 timeout 900 /home/user/tools/wl-'$1'.bin zz_two_devices --nocapture > '$O'/'$1'-{}.txt 2>&1'
touch $O/$1-done$2
