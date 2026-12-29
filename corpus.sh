# Run the notation tests in the /home/user/corpus worktree (corpus-hook.patch
# applied) and gather each distinct stored body, one hex line each. Three parts.
cd /home/user/corpus/rust/dialog-notation
export REVIEW_DUMP=/home/user/bodies RUST_MIN_STACK=16777216
rm -rf $REVIEW_DUMP; mkdir -p $REVIEW_DUMP
suite=$(grep -o "(.*suite-[0-9a-f]*)" /home/user/tools/corpus-build.log | tr -d '()')
lib=$(grep "unittests src/lib.rs" /home/user/tools/corpus-build.log | grep -o "(.*)" | tr -d '()')
export CARGO_MANIFEST_DIR=$PWD
at() { case $1 in /*) echo $1;; *) echo /home/user/corpus/$1;; esac; }
$(at $lib) --test-threads=1 > /home/user/tools/out/lib.txt 2>&1 &
$(at $suite) --test-threads=3 > /home/user/tools/out/suite.txt 2>&1 &
wait
sort -u $REVIEW_DUMP/* > /home/user/bodies.hex; wc -l /home/user/bodies.hex
