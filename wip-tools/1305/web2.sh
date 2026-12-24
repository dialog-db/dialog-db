# web2.sh <worktree> <out> <filter..>
S=/tmp/claude-0/s/610851845494/scratchpad; W=/home/user/$1; O=$2; shift 2; cd $W
export CARGO_BUILD_JOBS=3 CARGO_TARGET_DIR=${TD:-/home/user/dialog-db/target} WBG_POOL_BROWSER=/opt/pw-browsers/chromium WBG_POOL_NO_SANDBOX=1 WBG_POOL_DIR=$S/pool PATH=/home/user/dialog-db/target/debug:$PATH
[ -x /home/user/dialog-db/target/debug/wbg-pool ] || cargo build --config 'profile.dev.debug=0' -p wbg-pool > $S/pool.log 2>&1
cargo test --config 'profile.dev.debug=0' -p dialog-repository --features helpers --target wasm32-unknown-unknown --lib -- "$@" > $S/$O.log 2>&1; echo "$O $?"
