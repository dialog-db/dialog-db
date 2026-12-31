#!/bin/bash
# three.sh: the page of 1cb4e5ab1c, of it with the first commit, and with both (its worker too)
set -e
T=/home/user/tonk-join; cd $T; C1=$(git rev-parse HEAD)
git checkout -q 1cb4e5ab1c; find rust -name "*.rs" | xargs touch
bash /home/user/tools/page6a.sh $T before join; git checkout -q $C1
bash /home/user/tools/page6a.sh $T mid join
find /home/user/tonk-patch/rust /home/user/tonk-patch/Cargo.toml -name "*.rs" -o -name "*.toml" | xargs touch
bash /home/user/tools/build-6a.sh /home/user/tonk-patch both
bash /home/user/tools/page6a.sh /home/user/tonk-patch after both
echo THREE DONE
