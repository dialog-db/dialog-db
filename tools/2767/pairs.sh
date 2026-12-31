S=/tmp/claude-0/s/632662052882/scratchpad
export W_SEED=s TMPDIR=$S/tmp2767 RUST_MIN_STACK=134217728; cd $S/wt-2767t/rust/dialog-repository; while read a b c d; do echo "== cells $a times $b many $c space $d"; W_SPACE=$d W_CELLS=$a W_MANY=$c W_TIMES=$b timeout 1500 $S/new2767b w2767_pairs --nocapture 2>&1 | grep -E "^W|panicked|Error|left|right" | sort | uniq -c | cut -c1-420; done
