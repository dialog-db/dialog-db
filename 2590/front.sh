# front.sh NAME COMMIT [flags]: the library tests of dialog-repository up to the start of code generation
n=$1; c=$2; shift 2; O=/home/user/tools/out
cd /home/user/fix && git fetch -q origin $c; git checkout -q --detach $c || exit 1
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_TARGET_DIR=/home/user/target-n-ci RUSTC_BOOTSTRAP=1
mkdir -p $O/mono-$n
cargo rustc -p dialog-repository --lib --profile test --features integration-tests -- -Ztime-passes -Clto=off -Zdump-mono-stats=$O/mono-$n -Zdump-mono-stats-format=json "$@" > $O/front-$n.txt 2>&1 & 
P=$!
while kill -0 $P 2>/dev/null; do
  grep -q "partition_and_assert" $O/front-$n.txt && [ -n "$(ls $O/mono-$n)" ] && { sleep 2; pkill -P $P rustc; pkill -f 'crate-name dialog_repository.*--test'; kill $P; break; }
  sleep 2
done
wait $P 2>/dev/null
echo "$n $(git rev-parse --short HEAD) $(git show -s --format=%cI HEAD) lines $(find rust/dialog-repository/src -name '*.rs' | xargs cat | wc -l) $(grep -E 'coherence|type_check_crate|MIR_borrow|graph_walk|partition_and' $O/front-$n.txt | awk '{print $NF"="$2"s/"$6}' | tr '\n' ' ')" >> $O/front.txt
