#!/bin/bash
# garden.sh TONK: writes the space `garden` with the released tonk 0.9.5 in
# $HOME. `main` has a pet more than the branch that is made of the version
# before it.
set -e
cd "$(dirname "$0")"
"$1" space new garden
for file in garden garden-facts garden-commands garden-names; do "$1" --space garden eval "$PWD/$file.yaml"; done
version=$("$1" --space garden log | sed -n '2s/ .*//p')
"$1" --space garden eval "$PWD/garden-late.yaml"
"$1" --space garden restore --revision "$version" --json
"$1" --space garden branch
