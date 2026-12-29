# The tests the pull request changes, and those of the upgrade from 0.5.0.
O=/home/user/tools/out
until [ -f $O/suite-done ]; do sleep 5; done
cd /home/user/corpus; unset REVIEW_DUMP
export CARGO_TARGET_DIR=/home/user/target-corpus CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0
cargo test -p dialog-query --test labelling --test rule_identity > $O/own-query.txt 2>&1
cargo test -p dialog-query --lib -- canonical > $O/own-query-lib.txt 2>&1
cargo test -p dialog-repository --lib -- upgrade migration refuse_tests > $O/own-repository.txt 2>&1
echo done > $O/own-done
