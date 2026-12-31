# one.sh NAME [flags]: the library tests of dialog-repository as the tree stands, alone: highest memory, time
cd /home/user/fix
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/home/user/target-n-ci RUSTC_BOOTSTRAP=1
O=/home/user/tools/out; n=$1; shift; mkdir -p $O/mono-$n
python3 /home/user/tools/sample.py $O/var-$n-mem.txt & S=$!
s=$(date +%s)
cargo rustc -p dialog-repository --lib --profile test --features integration-tests -- -Ztime-passes -Clto=off -Zdump-mono-stats=$O/mono-$n -Zdump-mono-stats-format=json "$@" > $O/var-$n.txt 2>&1; c=$?
kill $S
echo "$n exit $c seconds $(( $(date +%s)-s )) peak $(grep -o "dialog_repository:test=[0-9]*" $O/var-$n-mem.txt | cut -d= -f2 | sort -n | tail -1) swap $(awk '{print $5}' $O/var-$n-mem.txt | sort -n | tail -1) before-codegen $(grep partition_and $O/var-$n.txt | awk '{print $6}') $*" >> $O/variants.txt
