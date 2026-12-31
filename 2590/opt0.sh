cd /home/user/base; O=/home/user/tools/out
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/home/user/target-n-ci RUSTC_BOOTSTRAP=1
m() { n=$1; cn=$2; shift 2
python3 /home/user/tools/sample.py $O/var-$n-mem.txt & S=$!
s=$(date +%s); cargo rustc -p dialog-repository "$@" --profile test --features integration-tests,helpers -- -Ztime-passes -Clto=off -Copt-level=0 > $O/var-$n.txt 2>&1; c=$?; kill $S
echo "$n exit $c seconds $(( $(date +%s)-s )) peak $(grep -o "$cn:test=[0-9]*" $O/var-$n-mem.txt | cut -d= -f2 | sort -n | tail -1) swap $(awk '{print $5}' $O/var-$n-mem.txt | sort -n | tail -1) type $(grep type_check_crate $O/var-$n.txt | awk '{print $6}') before-codegen $(grep partition_and $O/var-$n.txt | awk '{print $6}') total $(grep 'total$' $O/var-$n.txt | awk '{print $2}')" >> $O/variants.txt; }
m opt0 dialog_repository --lib
