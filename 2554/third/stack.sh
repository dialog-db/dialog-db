W=$1; cd /home/user/$W/rust/dialog-repository
for t in it_runs_a_rule_of_many_premises_on_a_volatile_branch it_reads_a_chain_of_long_rules_on_a_volatile_branch; do
lo=512; hi=65536
RUST_MIN_STACK=33554432 ZZ_STACK=$hi timeout 200 /home/user/tools/long-$W.bin $t >/tmp/claude-0/s/301417822180/scratchpad/long.$W 2>&1 || { echo "$W $t fails at 64 MiB"; tail -5 /tmp/claude-0/s/301417822180/scratchpad/long.$W; continue; }
while [ $((hi-lo)) -gt 32 ]; do m=$(((hi+lo)/2)); if RUST_MIN_STACK=33554432 ZZ_STACK=$m timeout 200 /home/user/tools/long-$W.bin $t >/dev/null 2>&1; then hi=$m; else lo=$m; fi; done
echo "$W $t needs $hi KiB"; done
