# r2.sh: spaces made and opened, then the board, the click and the notebook, by turns
cd "${P:?the folder that holds run, fv and the checkouts}/run"; exec > r2.log 2>&1; rm -f r2.done; mv new.jsonl new0.jsonl; mv p2.jsonl p20.jsonl
for i in 1 2 3 4; do for a in "main1 8845" "p6 8846"; do timeout 280 node prep2.mjs $a; done; done
for i in 1 2 3 4 5 6; do for a in "main1 8845" "p6 8846"; do timeout 200 node pages2.mjs $a p2.jsonl; done; done; touch r2.done
