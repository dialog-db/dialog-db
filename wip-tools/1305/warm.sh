S=/tmp/claude-0/s/610851845494/scratchpad; export RUST_MIN_STACK=67108864; while pgrep -f "bin-[yz] zz" >/dev/null; do sleep 3; done
for p in "probe-main V4" "probe-integration VB"; do set -- $p; bash $S/steps.sh $1 w-$2 zz_nothing
B=$(grep -oE "target/debug/build/[^)]*" $S/w-$2.log | head -1); cp /home/user/$1/$B $S/bin-w$2; done
cd /home/user/probe-main/rust/dialog-repository
for k in VB V4 VB V4; do echo "-- $k"; $S/bin-w$k zz_warm --nocapture --test-threads=1 2>&1 | grep -aE "WARM|panicked|Error"; done
echo done
