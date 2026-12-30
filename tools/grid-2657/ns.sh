#!/bin/bash
# ns.sh <n> <command> : a space keeps the path of its remote, so every program
# sees its own directory in memory under the one path /mnt/grid. Needs root.
N=$1; shift; mkdir -p /dev/shm/g/w$N /mnt/grid
unshare -m bash -c 'mount --make-rprivate /; mount --bind /dev/shm/g/w'$N' /mnt/grid; export GRID_AT=/mnt/grid RUST_MIN_STACK=67108864; exec "$@"' _ "$@"
