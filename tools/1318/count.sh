# count.sh <worktree> <target> <name>
S=/tmp/claude-0/s/859081668780/scratchpad; cd $1; export CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$2
python3 $S/putgate.py $1
cargo test -j2 -p dialog-repository --lib --no-run > $S/g-$3.log 2>&1; r=$?; echo "$3 build $r"
if [ $r = 0 ]; then cargo test -p dialog-repository --lib -- --test-threads=1 --nocapture rules_cost > $S/rc-$3.log 2>&1; echo "$3 run $?"
for t in "x/n 1000 one-held" "x/n 0 one-held" "x/d 1000 rule"; do set -- $1 $2 $3 $t; echo "--- $3 $4 $5 $6"; KIND=$6 TRACE=1 THE=$4 RULES=$5 cargo test -p dialog-repository --lib -- --test-threads=1 --nocapture rules_cost 2>/dev/null > $S/tr.$3.log; python3 $S/who.py $S/tr.$3.log; done; fi
git checkout -q -- rust; rm -f rust/dialog-repository/src/repository/branch/probe_rules.rs; git status --short
