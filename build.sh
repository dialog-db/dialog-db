# usage: build.sh <checkout> <old|new> <program>   old: 0.5.0 (875cc7f15), new: 0.6
set -e; here=$(cd "$(dirname "$0")" && pwd); program=$(realpath -m "$3"); cd "$1"
case $2 in old) one=Pick::Last; use=Pick;; new) one=Cardinality::One; use=Cardinality;; esac
sed "s/PICK::One_/$one/g; s/\bPICK\b/$use/" "$here/play.rs" > rust/dialog-remote-fs/tests/zz_play.rs
grep -q '^dialog-query' rust/dialog-remote-fs/Cargo.toml || sed -i '/^\[dev-dependencies\]/a dialog-query = { workspace = true }' rust/dialog-remote-fs/Cargo.toml
cp "$(cargo test -p dialog-remote-fs --test zz_play --no-run 2>&1 | sed -n 's/.*Executable.*(\(.*\))/\1/p')" "$program"
