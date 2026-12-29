#!/bin/bash
# playreg.sh DIR "5:make 6:create,up 5:dump": 5 is v0.5.1, 6 is this release
S=. # registry-wt-051.bin and registry-wt-2401.bin: this test built with each release
for it in $2; do case ${it%%:*} in 5) b=$S/registry-wt-051.bin;; *) b=$S/registry-wt-2401.bin;; esac
OUT=$D STEP=${it#*:} $b --nocapture 2>&1 | grep -vE '^(running|test |$)' | sed "s/^/${it%%:*} /" | cut -c1-400; done
