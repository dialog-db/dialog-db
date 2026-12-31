#!/bin/bash
# unsent.sh TONK: writes the space `unsent` with the released tonk 0.9.5 in
# $HOME. A person changed on `main` what names a command and what is said of
# it; the branch that is made of the version before has none of that. Its files
# are packed as those of `garden.sh` are.
set -e
cd "$(dirname "$0")"
command=concept:D8ey8dVMDcUgNfCjvVgsVrSpzRhgAHsGdzkie4ghb7Kn
"$1" space new unsent
for file in garden garden-facts garden-names unsent; do "$1" --space unsent eval "$PWD/$file.yaml"; done
version=$("$1" --space unsent log | sed -n '2s/ .*//p')
"$1" --space unsent eval "$PWD/unsent-changed.yaml"
"$1" --space unsent eval "$PWD/unsent-back.yaml"
"$1" --space unsent retract shortcut k:4 --field command
"$1" --space unsent retract about "$command" --field mark
"$1" --space unsent restore --revision "$version" --json
"$1" --space unsent branch
