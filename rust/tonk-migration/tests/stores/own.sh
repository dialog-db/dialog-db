#!/bin/bash
# own.sh TONK: writes the space `own` with the released tonk 0.9.5 in $HOME:
# fields of a person's own on tonk's concepts, and the first notebook as a
# person changed it on `main`. A second branch is at what stood before that
# change. `own.json.zst` is made of it as `garden.json.zst` is of its own.
set -e
cd "$(dirname "$0")"
"$1" space new own
for file in own-seed own; do "$1" --space own eval "$PWD/$file.yaml"; done
version=$("$1" --space own log | sed -n '2s/ .*//p')
"$1" --space own eval "$PWD/own-notebook.yaml"
"$1" --space own restore --revision "$version" --json
"$1" --space own branch
