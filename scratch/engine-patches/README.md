# perf/notation-read-cached: notation/read's rows kept by the reader and the text

On main `771eb9a6f`, four commits, head `a475049ce`:

- `94f9b9a85` test: the failing tests first, in `dialog-repository/src/repository/branch/supplied_tests.rs`, with a counting reader. It does not build alone: it names `READ_CACHE_CAPACITY`, which the next commit adds. Its message says the cache "lets the oldest go"; that is wrong, the cache is SIEVE, which does not evict the oldest first, and the test asserts an inequality for that reason. The message is left as it is, since nothing is amended.
- `ed16a2344` perf: `NotationReadQuery::expand` computes a text's rows through a `FormulaCache` of the read's own, held under `dialog-query/supplied/notation/read/rows`, bounded at `READ_CACHE_CAPACITY` = 128 entries (one shard, SIEVE), keyed by the reader's supplying (a generation, so a reader supplied after another recomputes) and the text. It does not share the `#[formula(cached)]` capacity (`FORMULA_CACHE_CAPACITY`, 4096). An entry is a text's rows: 5.9 KB for `fixtures/todo.clj` (57 lines, 11 forms), 34 KB for `fixtures/notebook.clj` (613 lines), so 128 entries are about 0.75 to 4.3 MB. A failed read, or rows that break the declaration, are not kept.
- `3fb3c7b41` test: an import clippy asks for.
- `a475049ce` docs: the CHANGELOG entry, above #903's.

Tests: two texts share no rows; a second evaluation of one text calls the reader once; a reader supplied after another recomputes; a failure of the reader is not kept; 2 x capacity texts read twice call the reader at least texts + capacity times, and the formula cache stays empty.

To take it:

    git fetch scratch/engine-patches/notation-read-cached.bundle perf/notation-read-cached
    git checkout -b perf/notation-read-cached FETCH_HEAD

The four `.patch` files are the same commits for `git am`.

## Gate, on `a475049ce`

- `cargo fmt --all -- --check`, `cargo clippy --all --all-targets --all-features -- -D warnings`, `cargo +1.93.0 check --workspace --all-targets`, `cargo check --target wasm32-unknown-unknown -p dialog-query -p dialog-repository --tests`: clean.
- `cargo test --workspace --lib --tests --bins`: 4345 passed in 73 targets, 0 failed, 22 ignored, dialog-common's convention test among them.
- `cargo test -p dialog-query -p dialog-repository -p dialog-common --doc`: passed.
- `cargo test -p dialog-baseline --release --lib --tests`: passed.
- `supplied_tests` in headless Chrome (wbg-pool): 19 passed. The filesystem test is native only. The first run failed on a full disk, not on the code; this is the rerun.

## Perf sweep

`dialog-perf sweep` of main `771eb9a6f` and of `a475049ce`, one machine, then `dialog-perf compare`: 31 scenarios, "no regressions", every counter unchanged.

| scenario | main | branch | change |
|---|---|---|---|
| commit-batch | 266341464 | 266156083 | -0.1% |
| commit-derived | 75832337 | 75845583 | +0.0% |
| commit-hot-key | 150816872 | 150799914 | -0.0% |
| commit-rows | 156277537 | 156288896 | +0.0% |
| commit-succeed | 980964250 | 980998469 | +0.0% |
| concept-optional | 133225949 | 133274038 | +0.0% |
| export-walk | 22561225 | 22561223 | -0.0% |
| first-query | 1325730 | 1325602 | -0.0% |
| number-commit | 738916185 | 738934397 | +0.0% |
| number-point | 20959660 | 20952991 | -0.0% |
| number-range-mixed | 6554450 | 6555520 | +0.0% |
| number-range-narrow | 4211857 | 4212069 | +0.0% |
| number-range-wide | 19867389 | 19867644 | +0.0% |
| number-scan | 21017390 | 20994356 | -0.1% |
| query-join | 49642744 | 49645058 | +0.0% |
| query-member | 85928999 | 85958888 | +0.0% |
| read-point | 11862955 | 11855540 | -0.1% |
| read-scan | 20056471 | 20056739 | +0.0% |
| read-sibling | 17301863 | 17307120 | +0.0% |
| rule-dispatch | 441766679 | 441968405 | +0.0% |
| rule-install | 118817356 | 118793915 | -0.0% |
| rule-overlay | 171319103 | 171329865 | +0.0% |
| rule-point | 28098054 | 28107884 | +0.0% |
| rule-ranked | 35372394 | 35369787 | -0.0% |
| rule-recursive | 431480698 | 431694843 | +0.0% |
| rule-scan | 57945640 | 57970743 | +0.0% |
| rule-session | 38562004 | 38559953 | -0.0% |
| subscribe-fanout | 29038442 | 29039729 | +0.0% |
| subscribe-pulled | 28885114 | 28883733 | -0.0% |
| subscribe-repoll | 6925517 | 6923042 | -0.0% |
| transaction-reads | 250692318 | 250759640 | +0.0% |

The numbers are `instructions.outside_allocator`.

## A keystroke, on the notation

`feat/notation-poc` at `c77ec2b97`, without and with this branch merged, each built in its own target directory. Release build, this session's machine (4 cores, Xeon 2.1 GHz), harness outside the tree. The standing select reads `notation/read` of each cell's text, every cell holding `fixtures/todo.clj`, then one cell's text is edited and the select polled, 5 edits averaged. Three runs each:

| cells | keystroke poll, without | with | reader calls per poll, without | with |
|---|---|---|---|---|
| 1 | 2.58 / 2.68 / 2.65 ms | 2.82 / 2.61 / 2.60 ms | 1 | 1 |
| 10 | 25.66 / 24.26 / 23.85 ms | 5.81 / 6.39 / 5.15 ms | 10 | 1 |
| 50 | 132.26 / 122.71 / 123.57 ms | 21.68 / 22.33 / 20.90 ms | 50 | 1 |

What is left at 50 cells, about 21 ms, is the subscription evaluating the query again in full (550 rows), which the cache does not touch. Every cell holds the same text here, so a first poll reads once; with 50 different texts it reads 50 times, and a keystroke still reads one.

An earlier run of the same comparison built both into one target directory and showed no gain. Its "with" build was not the cached one: the reader was called 50 times a poll and no rows were held. Rebuilt, it was. Probably cargo reused one `dialog-query` for both, since the two checkouts have the same workspace-relative paths; not confirmed. That run is discarded.
