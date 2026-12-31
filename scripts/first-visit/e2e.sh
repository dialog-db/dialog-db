#!/bin/bash
# e2e.sh DIST [test arguments]: tonk's end-to-end suite against a built page, one test at a time, each up to three times as CI does
export TONK_BIN=/home/user/tonk-new/target/debug/tonk TONK_UI_TEST_ARTIFACT=$1 TONK_UI_TEST_SERVER=/home/user/tools/tonk-ui-test-server DO_NOT_TRACK=1 CHROME=/opt/pw-browsers/chromium CHROMEDRIVER=/opt/node22/bin/chromedriver CARGO_MANIFEST_DIR=/home/user/tonk-patch/rust/tonk-ui TONK_E2E_DIAGNOSTICS_DIR=/home/user/out/e2e-diag NO_PROXY=127.0.0.1,localhost,tonk.network no_proxy=127.0.0.1,localhost,tonk.network
B=$(ls -t /home/user/tonk-new/target/debug/deps/tonk_ui-* | grep -v '\.' | head -1); cd $CARGO_MANIFEST_DIR; shift
O=${OUT:-/home/user/out/e2e}; mkdir -p $O
for t in $($B --list --format terse "$@" 2>/dev/null | sed -n 's/: test$//p'); do for k in 1 2 3; do s=$(date +%s); if timeout ${LIMIT:-600} $B --exact $t --test-threads=1 --nocapture > $O/$t.$k.log 2>&1; then echo "ok $t try$k $(($(date +%s)-s))s"; break; else echo "FAIL $t try$k $(($(date +%s)-s))s"; fi; done; done
echo E2E DONE
