S=${S:?the directory of the worktrees}; t=$1; bash $S/keep-1315b/setup.sh $t; . $S/env.sh; cd $S/$t
rm -f $S/bz-$t.log; CARGO_TARGET_DIR=$S/t-$t cargo test -p dialog-repository --features integration-tests --lib --no-run > $S/bz-$t.tmp 2>&1
x=$(grep -oE '\(.*dialog_repository-[0-9a-f]+\)' $S/bz-$t.tmp | tr -d '()'); [ -n "$x" ] && case $x in /*) cp $x $S/z-$t;; *) cp $S/$t/$x $S/z-$t;; esac; mv $S/bz-$t.tmp $S/bz-$t.log
