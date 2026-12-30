#!/bin/bash
# ranked.sh TONK: writes the space `ranked` with the released tonk 0.9.5 in
# $HOME: a field for each `pick`, and lists of values that people save and
# that rules conclude. `ranked.json.zst` is made of it as `garden.json.zst`
# is of its own.
set -e
cd "$(dirname "$0")"
"$1" space new ranked
for file in ranked ranked-facts; do "$1" --space ranked eval "$PWD/$file.yaml"; done
