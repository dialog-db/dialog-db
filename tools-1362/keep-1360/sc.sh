S=${S:?the directory of the worktrees}; cd $S/$1/rust/dialog-notation; ONLY=$2 LAYERS=$3 SCRIPT="$4" $S/z-$1 zz_walk --nocapture 2>&1 | grep -E "^S |WRONG|kept|fresh|SKIP|ERR|told"
