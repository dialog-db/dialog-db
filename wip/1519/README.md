# A cold read over a slow link fetches some blocks twice (#1519)

Not for merging. This is `perf/moved-window` at da3d4b191 with one line
changed in `integration_tests/windows.rs`: the followers' remote answers
after `WDELAY` milliseconds (`Counting::delayed`), or at once where it is
    unset.

    wip/1519/run.sh 1 40

A list of messages, a window of 50 over it, and a replica that holds
nothing and fetches what it reads. The window moves to 3,000, 5,000 and
1,500. Each line has, for the last move, `(blocks fetched, times waited)`:
`kept` of the live query that followed the window, `asked` of a query asked
afresh on another cold replica. The pairs are of a run where each fetch
waits for its answer, one test at a time.

Of 40 runs each, on a busy machine:

| `WDELAY` | both 46 blocks | one or both 86 | did not come to the last move |
|---|---|---|---|
| unset | 39 | 0 | 1 |
| 0 | 25 | 15 | 0 |
| 1 | 27 | 11 | 2 |

So no delay is needed: at 0 the answer only gives way to the runtime once,
and that is enough. A run counts as failed where the live query fetched the
86. Which blocks those are and who asks for them (the read, or the fetching
ahead beside it) was not looked for, nor why three runs did not finish.

The query asked afresh does not go through what that branch changes, so
the fault is not its. It has not been run on integration alone.
