#!/usr/bin/env bash
# build.sh <tonk checkout> <main|new> [names]: the pages and the two programs a round needs, into dist-<V> and bin-<V> here.
# With "names" the pages keep their function names, for both.mjs: call that build maing or newg.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd); TREE=$1 V=$2; cd "$TREE/rust/tonk-ui"
cp index.html .index.kept; trap 'mv "$TREE/rust/tonk-ui/.index.kept" "$TREE/rust/tonk-ui/index.html"' EXIT
sed -i -e 's/data-bin="ui"/data-bin="ui" data-cargo-features="connection-invites"/' -e 's/data-bin="worker"/data-bin="worker" data-cargo-features="connection-invites"/' index.html
[ "${3:-}" != names ] || sed -i 's/data-wasm-opt="z"/data-wasm-opt="z" data-wasm-opt-params="-g" data-keep-debug/' index.html
trunk build --release --dist "$HERE/dist-$V"; python3 "$HERE/mark.py" "$HERE/dist-$V/service_worker.js"
cd "$TREE"; cargo build --profile ci-release -p tonk-access-service -p tonk-perf --features tonk-access-service/helpers --bin tonk-access-local --bin tonk-perf
mkdir -p "$HERE/bin-$V"; cp "${CARGO_TARGET_DIR:-target}"/ci-release/{tonk-access-local,tonk-perf} "$HERE/bin-$V/"
