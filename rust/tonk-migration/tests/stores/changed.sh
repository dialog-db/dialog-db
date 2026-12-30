#!/bin/bash
# Makes the space of `changed.json.zst` with tonk 0.9.5: on `main` a person
# declared again what the rules of `changed.yaml` read and conclude, each
# another way, and left the rules alone. The other branch is before that.
# Its files are packed as those of `garden.sh` are.
set -e
here=$(dirname "$0")
tonk space new changed
tonk --space changed eval "$here/changed.yaml"
before=$(tonk --space changed log | sed -n '2p' | cut -d' ' -f1)
tonk --space changed eval "$here/changed-since.yaml"
tonk --space changed restore --revision "$before"
