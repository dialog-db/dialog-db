O=/home/user/tools/out; export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0; rm -f $O/long-built
for w in fix base; do cd /home/user/$w
CARGO_TARGET_DIR=/home/user/target-n-$w cargo test -j2 --config profile.test.package.dialog-repository.opt-level=0 --config profile.dev.package.dialog-repository.opt-level=0 -p dialog-repository --features integration-tests --lib --no-run > $O/long-$w.txt 2>&1
cp "$(grep -oE '/[^ )]*dialog_repository-[0-9a-f]+' $O/long-$w.txt | tail -1)" /home/user/tools/long-$w.bin; done
touch $O/long-built
