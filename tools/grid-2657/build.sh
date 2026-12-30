#!/bin/bash
# build.sh <worktree> <old|new> <program> : the grid's test program on a checkout.
# old is for v0.5.1, new for this release. It adds files to the checkout's
# dialog-remote-fs and one dev-dependency; use a worktree made for it.
set -e
HERE=$(cd "$(dirname "$0")" && pwd); T=$1/rust/dialog-remote-fs
mkdir -p "$T/tests/zz_ver"; cp "$HERE/zz_grid.rs" "$T/tests/"; cp "$HERE/$2/mod.rs" "$T/tests/zz_ver/"
grep -q '^dialog-query' "$T/Cargo.toml" || sed -i 's/^dialog-peer = { workspace = true, features = \["helpers"\] }/&\ndialog-query = { workspace = true }/' "$T/Cargo.toml"
cd "$1"; cargo test --config 'profile.dev.package."*".opt-level=2' --config profile.dev.opt-level=1 -p dialog-remote-fs --test zz_grid --no-run 2>&1 | tee /tmp/zz_grid.log
cp "$(grep -oE '[^ (]*/zz_grid-[0-9a-f]+' /tmp/zz_grid.log | tail -1)" "$3"
