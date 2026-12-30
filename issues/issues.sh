#!/bin/bash
# issues.sh TONK LIBRARY: writes the space `issues` with the released tonk
# 0.9.5 in $HOME: tonk's own issue, table, notebook and tasks, from the files
# in LIBRARY (rust/tonk-core/assets/library at v0.9.5), three issues, and two
# cells in the first notebook that ask for them.
set -e
here=$(cd "$(dirname "$0")" && pwd)
"$1" space new issues
for file in issue tasks table notebook; do "$1" --space issues eval "$2/$file.yaml"; done
"$1" --space issues eval "$here/issues.yaml"
