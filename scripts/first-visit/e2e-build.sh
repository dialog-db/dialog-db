#!/bin/bash
# e2e-build.sh: tonk's command line and its end-to-end test binary, for this machine
set -e
export CARGO_TARGET_DIR=/home/user/tonk-new/target CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0; cd /home/user/tonk-patch
cargo +1.99.0 build --offline -p tonk-cli
cargo +1.99.0 test --offline --no-run -p tonk-ui --features integration-tests,connection-invites
echo E2E BUILT
