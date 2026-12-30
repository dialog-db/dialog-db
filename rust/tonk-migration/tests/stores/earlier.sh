#!/bin/bash
# earlier.sh TONK: writes the space `earlier` with the released tonk 0.9.5 in
# $HOME: a rule of tonk's library in the words of an earlier one, and a page
# with an address of its own. `earlier.json.zst` is made of it as
# `garden.json.zst` is of its own.
set -e
cd "$(dirname "$0")"
"$1" space new earlier
"$1" --space earlier eval "$PWD/earlier.yaml"
