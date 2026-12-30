#!/bin/bash
# Makes the space of `late.json.zst` with tonk 0.9.5: `main` holds what a
# person changed on one device, and the other branch what was there before.
# Its files are packed as those of `garden.sh` are.
set -e
here=$(dirname "$0")
tonk space new late
tonk --space late eval "$here/late.yaml"
before=$(tonk --space late log | sed -n '2p' | cut -d' ' -f1)
tonk --space late eval "$here/late-change.yaml"
tonk --space late restore --revision "$before"
