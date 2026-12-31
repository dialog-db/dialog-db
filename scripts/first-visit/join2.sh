#!/bin/bash
# the worker with the pinned dialog, then with the one commit on top; same paths, so nothing else differs
export CARGO_INCREMENTAL=0; cd /home/user/dialog-pin && git reset -q --hard 79709dfcec65e566f7c5e1c838dfc19a5f877bc2
sed -e 's/^set -e/set -e/' -e 's#^export CARGO_TARGET_DIR=.*#export CARGO_TARGET_DIR=/home/user/tonk-exp/target#' -e 's#^cp target/#cp $CARGO_TARGET_DIR/#' -e 's/--bin worker/--bin worker --features connection-invites/' /home/user/tools/build-exp.sh > /home/user/tools/build-6a.sh
date; sh /home/user/tools/build-6a.sh /home/user/tonk-6a pin; echo pin $?; date
cd /home/user/dialog-pin && git apply --index /home/user/out/onejoin.patch && sh /home/user/tools/build-6a.sh /home/user/tonk-6a join; echo join $?; date
