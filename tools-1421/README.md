# Joins over random stores (#1421)

A reviewer's probe, not product code. Nothing builds it here.

It makes random stores (60 to 700 entities, up to three layers beside the replica's own, rules that derive some of the relations also written), joins two relations of one entity in five forms, and compares each join with the same two reads made alone and joined by the script.

    git worktree add --detach /tmp/tree <commit>
    tools-1421/build.sh /tmp/tree now
    python3 tools-1421/joins.py 45001 12 now

`build.sh TREE LABEL` copies the probe into the checkout, so give it one you can throw away. `joins.py FIRST COUNT LABEL...` takes seeds and one or more builds, and prints each join that lost, added or repeated rows, then the totals. Twelve stores take about a minute; a few stores take over three minutes each.

For seeds 45001 to 45012:

| build | rows wanted | missing | stores that lose rows |
|---|---|---|---|
| e1d614e83, before #1599 | 12,639 | 1,888 | 7 of 12 |
| d8e4f0e15, integration with #1599 and #1688 | 12,639 | 0 | 0 |

Seeds 48001 to 48090 on d8e4f0e15: 180,375 rows wanted, none missing, extra or twice.

It does not see a fault of a read made alone, nor joins on keyed collections, long values, blank entities or texts by their beginning. `queries` holds the reads, one a line: 0 to 4 are the joins, 5 to 10 the reads alone. To ask your own, `Q=<file> SHOW=20 tools-1421/zz-now SEED 1 <number of lines>`; a line ends in `| TRIPS REQUESTS`.
