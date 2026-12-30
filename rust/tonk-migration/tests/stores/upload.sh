#!/bin/bash
# upload.sh TONK: writes the space `upload` with the released tonk 0.9.5 in
# $HOME. `upload.json.zst` is made of it as `garden.json.zst` is of its own.
set -e
cd "$(dirname "$0")"
"$1" space new upload
"$1" --space upload eval "$PWD/upload.yaml"
