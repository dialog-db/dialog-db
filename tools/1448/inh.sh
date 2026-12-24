S=/tmp/claude-0/s/859081668780/scratchpad; cd $S/k-base; export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=$S/t-k-base
for r in origin/feat/notation-integration origin/wip/notation-c5-2a v0.5.0; do
git checkout -qf --detach $r || { echo "no $r"; continue; }; echo "## $r $(git rev-parse --short HEAD)"
ls rust/dialog-notation/tests/support/session.rs 2>&1 | tail -1
cp $S/zz_inherit.rs rust/dialog-notation/tests/; cargo test -j2 -p dialog-notation --test zz_inherit -- --nocapture > $S/inh.log 2>&1; rm -f rust/dialog-notation/tests/zz_inherit.rs
grep -E "^== |^  \(|^  REF|^error|^test " -A1 $S/inh.log | grep -v "^--" | cut -c1-380; done
