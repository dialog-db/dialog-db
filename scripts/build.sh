#!/usr/bin/env bash
# build.sh TREE OUT: the shipped web build of a tree, by the flake's own steps.
set -euo pipefail
export PATH="$HOME/.local/bin:$PATH" CARGO_INCREMENTAL=0 CARGO_BUILD_JOBS=4
cd "$1/rust/tonk-ui"
sed -e 's/data-bin="ui"/data-bin="ui" data-cargo-features="connection-invites"/' -e 's/data-bin="worker"/data-bin="worker" data-cargo-features="connection-invites"/' index.html > .index.rel.html
date
W="--target wasm32-unknown-unknown"
cargo build $W --profile wasm-release --manifest-path ../tonk-guest/Cargo.toml --bin guest
cargo build $W --profile wasm-ui-release --bin ui --features connection-invites
cargo build $W --profile wasm-worker-release --bin worker --features connection-invites
date; trunk build --release true "$PWD/.index.rel.html" --html-output index.html --dist "$2" --config Trunk.toml
sh scripts/stamp-service-worker.sh "$2"; date; echo BUILT
