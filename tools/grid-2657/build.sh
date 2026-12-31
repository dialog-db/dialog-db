# build.sh <05|06> : the grid's program on that worktree
S=/tmp/claude-0/s/885255843343/scratchpad; W=$S/k/g$1; V=new; [ $1 = 05 ] && V=old
G=zz_grid.rs; case $1 in 08|09) G=zz_call.rs;; esac; cp $S/grid/$G $W/rust/dialog-remote-fs/tests/zz_grid.rs; mkdir -p $W/rust/dialog-remote-fs/tests/zz_ver; cp $S/grid/$V/mod.rs $W/rust/dialog-remote-fs/tests/zz_ver/mod.rs
grep -q "^dialog-query" $W/rust/dialog-remote-fs/Cargo.toml || sed -i 's/^dialog-peer = { workspace = true, features = \["helpers"\] }/&\ndialog-query = { workspace = true }/' $W/rust/dialog-remote-fs/Cargo.toml
cd $W; CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=$S/gt$1 cargo test -j 4 --config 'profile.dev.package."*".opt-level=2' --config profile.dev.opt-level=1 -p dialog-remote-fs --test zz_grid --no-run > $S/grid/b$1.log 2>&1
echo "build $1 $?"; grep -E '^error' -A12 $S/grid/b$1.log | head -${2:-70}
# Worktrees never share a target directory: cargo takes the crates of one for those of the other.
B=$(grep -oE '[^ (]*/zz_grid-[0-9a-f]+' $S/grid/b$1.log | tail -1); [ -n "$B" ] && cp $B $S/grid/${3:-grid$1}
nm $S/grid/${3:-grid$1} | grep -c "migrate.*carried" | sed "s/^/symbols of the cure: /"
