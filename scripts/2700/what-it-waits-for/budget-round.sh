: "${P:?the folder that holds run and the binaries}"; cd $P/run; rm -f b.done tb.*.json bplain.jsonl; exec > b.log 2>&1
for i in $(seq 20); do for a in "main1 8845" "p6 8846"; do timeout 100 node trace.mjs $a 1 bplain.jsonl plain; timeout 100 node trace.mjs $a 1 tb.l$i light; done; done
for i in $(seq 6); do for a in "main1 8845" "p6 8846"; do timeout 100 node trace.mjs $a 1 tb.c$i cpu; done; done
echo ok > b.done
