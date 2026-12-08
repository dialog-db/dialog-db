# Split value index: results, 2026-12-07

One sitting on one machine (macOS, Apple silicon, no valgrind), working
tree on `5a64e18c` with the variant and the prefix fix, release build of
`dialog-perf`. `main` is that build with `DIALOG_TREE_VALUE_ORDER` unset,
`split` the same binary with it set to 1. Runs alternate main and split.
The scripts that took and tabulated them are in
[`2026-12-07/scripts/`](2026-12-07/scripts/) (`queue.sh` is the order
they ran in); the binaries and the run files are not committed.

**Dataset.** Synthetic, from `overlap-read` / `overlap-commit` /
`overlap-append` (`rust/dialog-perf/src/scenario/overlap.rs`): N rows,
each with K integer timestamps, K floats, K texts and 4 entity
references, identities derived from the row index and a fixed signer.
Named by (N, K); every run of one (N, K) writes the same blocks.

**Measures.** Blocks and bytes are what the measured phase read from or
wrote to the archive (`archive.get`, `archive.put`); they repeated
exactly across every run. Instructions are the process's retired
instructions (`proc_pid_rusage`, `ri_instructions`) over the phase:
median of the runs, ± the spread (max − min over median). "Cold" is the
first pass of a query kind after every cache is let go of; "warm" is the
second pass. Each read kind is 20 probes on attribute 0. "Rows ok" says
every run returned the rows the kind must return.

N = 100,000 was run once per variant at K = 1 and 16; it is in the
tables, not in the Mermaid charts (its two-point SVGs are in the folder).
Its K = 16 split run was taken alone, after the others, because the
queue that held it hit its time limit; the rest alternate.

## Reads: K sweep

Charts carry one series each (the variants along the axis); the table
under each has the numbers. The two-series SVGs of every kind are in
[`2026-12-07/`](2026-12-07/).

{charts}
## Reads: every kind

{read}
## Commit cost

`overlap-commit`, the batched seeding (about 20,000 claims per
transaction), three runs each:

{commit}
The same at N = 300, where the whole seed is one transaction:

{single}
`overlap-append`: N rows seeded, then 50 rows committed one transaction
each (only those 50 are measured), three runs each:

{append}
```mermaid
xychart-beta
  title "overlap-append, 50 one-row commits: MB written"
  x-axis ["main 1k K1", "split 1k K1", "main 1k K16", "split 1k K16", "main 10k K1", "split 10k K1", "main 10k K16", "split 10k K16"]
  y-axis "MB written" 0 --> 80
  bar [5.7, 5.9, 40.1, 72.1, 9.2, 7.1, 54.3, 59.3]
```

The same numbers are the KB column of the table above.

## Existing `dialog-perf` scenarios

`perf sweep --no-callgrind`, three rounds alternating main and split.
Bold cells moved; counters other than instructions repeated in every
round.

{catalog}
What the gate's own comparator (`perf compare --base main split`) reports
past its tolerances, other than retired instructions (which it would
count under callgrind, at 1%, and so cannot judge here), round 0. The
other two rounds report the same lines (round 2's subscribe-fanout
allocation counts differ by two calls):

```text
{gate}
```
