# steps.sh <worktree> <name> <filter>
S=/tmp/claude-0/s/610851845494/scratchpad; cd /home/user/$1; export RUST_MIN_STACK=67108864 CARGO_TARGET_DIR=$PWD/target CARGO_BUILD_JOBS=3
cargo test --config 'profile.dev.package.dialog-repository.opt-level=0' --config 'profile.dev.debug=0' --config 'profile.dev.incremental=false' -p dialog-repository --lib --features integration-tests $3 -- --nocapture --test-threads=1 > $S/$2.log 2>&1; echo "$2 exit $?"; grep -E "^error" -A9 $S/$2.log | head -50
