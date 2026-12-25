# run.sh TREE CASES OUT: each case in a process of its own
D=$(mktemp -d $S/tmp.XXXX); awk -v d=$D '/^#case /{close(f); f=sprintf("%s/%07d",d,$2)} {print > f}' $2
cd $S/$1/rust/dialog-notation; ls $D | xargs -P ${P:-2} -I{} sh -c "CASES=$D/{} timeout 120 $S/zk-$1 zz1733::zz_run --exact --nocapture > $D/{}.o 2>&1 || echo \"FAILED \$(grep -a -A1 panicked $D/{}.o | tail -1 | cut -c1-600)\" >> $D/{}.o"
cat $D/*.o > $3; rm -rf $D
