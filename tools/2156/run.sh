#!/bin/sh
# Run the two temporary tests on a checkout of #2156: `run.sh <checkout>`.
# The file they are appended to is put back afterwards.
set -e
here=$(cd "$(dirname "$0")" && pwd)
cd "$1"
file=rust/dialog-repository/src/repository/branch/migrate_once_tests/joined.rs
stores=$PWD/rust/dialog-repository/src/repository/branch/transaction/fixtures
git diff --quiet -- "$file"
cat "$here/temporary_tests.rs" >> "$file"
trap 'git checkout -- "$file"' EXIT
ZZ=$stores/v0.5.0-shared-20.json.zst,$here/shared-300.zst,$stores/v0.5.0-shared-1000.json.zst,$here/shared-4000.zst \
CARGO_BUILD_JOBS=1 CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
  cargo test -p dialog-repository --features integration-tests --lib zz_ -- --nocapture --test-threads 1
