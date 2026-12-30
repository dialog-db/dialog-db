cd /home/user/fix; export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/user/target-n-fix
CARGO_PROFILE_TEST_CODEGEN_UNITS=64 cargo test -j2 --config profile.dev.package.dialog-repository.opt-level=0 --config profile.test.package.dialog-repository.opt-level=0 -p dialog-repository --lib --no-run > /home/user/tools/out/$2.txt 2>&1
cp "$(grep -oE "/[^ )]*dialog_repository-[0-9a-f]+" /home/user/tools/out/$2.txt | tail -1)" /home/user/tools/$2.bin; touch /home/user/tools/out/$2-built
