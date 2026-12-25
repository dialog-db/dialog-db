#!/bin/sh
# build.sh TREE LABEL: builds the probe in the checkout TREE and keeps it as ./zz-LABEL.
# It copies two files into TREE and adds a line to dialog-soak's lib.rs: use a worktree you can throw away.
set -e
here=$(cd "$(dirname "$0")" && pwd)
soak="$1/rust/dialog-soak"
cp "$here/zz.rs" "$soak/src/zz.rs"
mkdir -p "$soak/src/bin" && cp "$here/main.rs" "$soak/src/bin/zz.rs"
grep -q 'pub mod zz;' "$soak/src/lib.rs" || echo 'pub mod zz;' >> "$soak/src/lib.rs"
# A target directory shared by several trees must not take the crates of the last one for this one's.
find "$1/rust" -name '*.rs' -exec touch {} +
out=$(cd "$1" && cargo build --release -p dialog-soak --bin zz --message-format=json | sed -n 's/.*"executable":"\([^"]*\/zz\)".*/\1/p' | tail -1)
cp "$out" "$here/zz-$2"
echo "built zz-$2"
