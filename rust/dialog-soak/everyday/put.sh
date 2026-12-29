# put.sh WORKTREE 05|06
cp "$(dirname "$0")/../src/everyday_tests.rs" $1/rust/dialog-soak/src/
if [ $2 = 05 ]; then echo 'pub use dialog_corpus::Pick; pub const ONE: Pick = Pick::Last;' ; else echo 'pub use dialog_corpus::Cardinality; pub const ONE: Cardinality = Cardinality::One;'; fi > $1/rust/dialog-soak/src/everyday_shim.rs
grep -q everyday_tests $1/rust/dialog-soak/src/lib.rs || printf '\n#[cfg(test)]\nmod everyday_shim;\n#[cfg(test)]\nmod everyday_tests;\n' >> $1/rust/dialog-soak/src/lib.rs
