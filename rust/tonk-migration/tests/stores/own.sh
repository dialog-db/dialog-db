#!/bin/bash
# own.sh TONK: writes the space `own` with the released tonk 0.9.5 in $HOME:
# fields of a person's own on tonk's concepts, and the first notebook as tonk
# seeds it on the branch of the first version, and as a person changed it on
# `main`. `own.json.zst` is made of it as `garden.json.zst` is of its own.
set -e
cd "$(dirname "$0")"
"$1" space new own
for file in own-seed own own-notebook; do "$1" --space own eval "$PWD/$file.yaml"; done
