# Programs for the review of #2404

Reviewed at 5adfeb46fa72fb938c693c49b6cb141feace4c8d, against integration at
27c90823bd9aebba0021bbdc13820f94cdad57eb (its merge base).

They stand outside the workspace, so that nothing on the reviewed branch changes.
Paths are absolute: put this directory at `/home/user/tools`, then

    git worktree add --detach /home/user/pr   5adfeb46f
    git worktree add --detach /home/user/base 27c90823b
    sh build.sh        # both harness crates, in release

which leaves the programs in `/home/user/target-pr/release` and
`/home/user/target-base/release`. The head of each `zz_*.rs` says how to run it.

- `zz_random`: random symmetrical rules against a slow numbering that tries every
  order. `SEED=3 RULES=24000 MAXV=6`; `runs.sh` holds the runs made.
- `zz_links`: every place in which one part of a rule holds alike groups of
  variables. `ROUNDS=30`.
- `zz_exact`, `zz_fold`: the exact spelling, which names a stored fold. Finding 2.
  `zz_fold write` on one commit, `zz_fold read` on the other: finding 3.
- `zz_time`: symmetrical shapes. `SHAPE=set N=400 STACK=2048 BODY=1`: finding 1.
  `SHAPE=cfi N=16`: finding 4.
- `zz_corpus` and `corpus.sh`: the rules the notation tests store, on both commits.
  Needs a third worktree, `/home/user/corpus`, with `corpus-hook.patch` applied.
- `trial-cure.patch`: a cure tried for finding 2, with `h-fix`. Only a trial.

`h-repo` commits rules to a real branch: `cargo build` in it (with
`CARGO_TARGET_DIR=/home/user/target-repo`), then
`review-repo < bodies` for what `zz_fold write` or `zz_fold misnamed` prints, or
`review-repo '<document>'` to submit notation text and print the bodies it stores.

The corpus, in full:

    git worktree add --detach /home/user/corpus 5adfeb46f
    git -C /home/user/corpus apply /home/user/tools/corpus-hook.patch
    sh corpus-build.sh; bash corpus.sh; bash compare.sh; python3 symmetrical.py

`own-tests.sh` runs the pull request's own tests and those of the upgrade.
To see `zz_links` find a fault, build it with `together.premise(...)` in
`canonical.rs` left out: fields by key, by layer, by pair, and patterns under an
`unless` equality then split.

For #2417 at feaf58cdb: `shortcut-2417.patch` holds the short answer of
`may_leave_missing` against the schema's wherever it is taken, and compares the two
over fields and terms: `cargo test -p dialog-query --lib -- --nocapture review_every`,
then the whole library's tests.

# For the review of #2422

At 184bee0eba9ae3a68665984d97d60ff5bda5a04a, against its merge base
f8a9a608719996699b3aebf2384d43d194901cc4. In a worktree at either commit:

    git apply 2422-review.patch
    cargo test -j3 -p dialog-repository --lib \
      --config "profile.dev.package.dialog-repository.opt-level=0" \
      review_ -- --nocapture

- `review_matrix`: a deduction and an effect stored without one or two of their
  facts, under their own entity, another or both, with other rules, copies and
  bytes that are no rule beside; uninstalled, retracted, installed again, moved,
  synced and raced. Prints where it differs from the whole rule.
- `review_partial`: a deduction of two relations with every part of its three
  index facts, as it arrived or as a commit here left it.
- `review_earlier_bytes`: the bodies an earlier release stored, without the concept.
- `review_uninstall_trips`: the round trips of an uninstall on a cold replica.
- `2422-by-body.patch`: a trial that finds a copy by its body and not by the
  relations. It misses an earlier release's body stored without the concept. Only a
  trial.

`results/2422-*` hold what they printed. Give each worktree its own target
directory: with one between two, cargo may hand back the other's binary.

# For the review of #2421

At f97c52030ad34ebe42548f5da961c33f6ad78920, against v0.5.1. In `two-releases/`.

`zz_registry-0.6.rs` and `zz_registry-0.5.1.rs` are the author's program
(`wip/tools-2401`) with more steps. Copy each to `rust/dialog-remote-fs/tests/zz_registry.rs`
in a worktree of its release, add `dialog-effects` and `dialog-capability` to the
dev-dependencies there, and build with `cargo test -p dialog-remote-fs --test zz_registry
--no-run`, each release in a target directory of its own. Then, with `P5` and `P6`
set to the two programs:

- `two-releases.py`: a step written by 0.5.1 and by 0.6, and what 0.5.1 reads after
  each: names, entities switched to, branches followed, replicas tracked.
- `look.py`: what of a space 0.5.1 still does after 0.6 wrote a label or a contact.
- `peer.py`: what 0.6 does of its peer, and whether 0.5.1 still opens the space.
- `turns.py N`, `turns5.py N`: N random turns of both releases on one store. After
  each step both read the list. In `turns5.py` 0.5.1 always makes the store.

# For the second review of #2404

At 064a9b2dec35de1949714b2ecc2dfd13e15fff5c, against integration at 95123d7f4. Built
as for the first (`build.sh`; `zz_names.rs` needs a link in each harness's `src/bin`).

- `zz_names`: which stored folds go by the name a commit gives them. `zz_names < bodies.hex`
  over the corpus on both commits. `zz_names rename` gives each the name of the commit it
  is built on; `results/2404b-integration-folds.hex` holds what integration names the 496
  that moved. `awk '{print "fold" NR " " $0}' it | review-repo` commits them.
- `zz_time` has more shapes: `SHAPE=affine N=11`, `plane 7`, `planes 11`, `cficubic`,
  `drawn` (triple systems drawn at random), `theirs` (the one of `refuse_tests`).
  `shapes.sh` runs all on both commits.
- `2404-steps.patch`: prints what a search cost, and takes the bound from `BOUND`.
- `2404-lone-side.patch`: a trial. A side of an equality has a key of its own only where the
  equality holds two variables. All 496 folds keep the name integration gives them.

### The second heads of #2421 and #2422

- `results/2421b-*`: the 400 random runs of both releases and `look.py` at f520225c5.
- `results/2422d-review.txt`: `review_*` of `2422-review.patch` at e23d3ede (`2422c-review.txt` at 425662fc6).
- On a machine of 16 GB the tests of `dialog-repository` and the suite of `dialog-notation` compile only without optimising those crates: pass `--config profile.dev.package.dialog-repository.opt-level=0 --config profile.test.package.dialog-repository.opt-level=0`, and the same two for `dialog-notation`, and the first for `dialog-query`.

### For the review of #2433

- `2433-review.patch`, on 2cfe0eda8: `review_sleeper_*` (one handle that slept through a delete) and `review_random` (random steps of several handles of one name; `RUNS`, `SEED`, `STEPS`, and `AWAKE=1` to refresh a handle before it writes or pulls). `cargo test -p dialog-repository --lib review_ -- --nocapture`.
- `2433-every-commit.patch`: the trial that asks for the name's line on every commit.
- `results/2433-random-awake.txt`, `results/2433-random.txt`, and `results/2433-random-trial.txt` with the trial.

### For the third review of #2404

At 8fa8865224bff65d08926a4512d725f83f0133d5, against integration at 8cbc6ac71.

- `zz_two.rs`: folds and the rules that read them, as the commit it is built on names them. Build it on both.
- `2404-two-names.patch`: `review_two_names_*` stores both pairs on one branch. Run `cargo test -p dialog-repository --lib review_two -- --nocapture` with `TWO_OTHER` and `TWO_HERE` set to `results/two-base.txt` and `results/two-pr.txt`.
- `results/2404d-*`: what it and the earlier programs printed.
- `results/2433-trial-suite.txt`: the branch and stack tests with `2433-every-commit.patch`, stopped before the end.

### For the review of #2465

At 7e7eaf6aa4da51faec3d0851fe5a6318946e7676, against integration at 373981f0d.

- `zz_plans.rs`: the plan of each stored body, `zz_plans < bodies.hex`, on both commits; then `diff`.
- `h-repo/src/bin/library.rs`: submits tonk's converted library (`wip/port-2085`), one document per file, and prints the bodies it stores: `results/2465-library.hex`.
- `h-repo/src/bin/trips.rs`: `trips FILE FIRST COUNT STEP` makes facts for each rule, pushes them to a file remote and counts the round trips of a replica that holds nothing. `RENAME=1` or `2` gives the fields other names. For the other commit, build `h-repo` with its paths turned to that worktree. `RUST_MIN_STACK=33554432`.
- `results/2465-moved.hex`: the bodies whose plan changed, one of each shape. `trips.py PR BASE` compares two outputs; ours are `results/2465-trips*.txt` and `results/2465-ren-*.txt`.
- `zz_wide.rs`: how long concepts of many fields take to compile and plan.
- `2465-both-orders.patch`: makes the repository test of two crossing cycles print what both orders give, with `BOTH=1`.

### For the second look at #2433

- `2433-second-review.patch`, on 354246f36: `2433-review.patch` again, and `review_make_cost` (`MADE=240`): what making a branch costs as the registry's history grows.
- `results/2433-second-random.txt`: 3,000 random runs.

### For the second look at #2386

At 48aafd223, against integration at f07e76176.

- `2386/zz_run.rs`: put it in `rust/dialog-notation/tests/` with a `[[test]]` of its name in `Cargo.toml`, then `SCRIPT=2386/first.txt cargo test -p dialog-notation --features integration-tests --test zz_run -- --nocapture`, with `RUST_MIN_STACK=33554432`. After #1891's review; `plant FROM=>TO|CLAIMS|RULE` lands a rule with a changed body as a peer's data arrives.
- `results/2386-table1.txt`, `2386-table2.txt`: both commits side by side.
- `2386-both-missing.patch`: the cure tried.

### For #1100

- `1100-ways.patch`: `REVIEW_TIES=<dir>` notes each definition the ways of tying a number differ on, `REVIEW_KEEP=nothing|numbers|read` has all definitions go one way, `REVIEW_DUMP=<dir>` notes each stored body.

### For the second look at #1831

At 7fe291892, against integration at 19dc3647f. `1831/range_review.rs` is the probe of `wip/1831-review-probe` with `joins_by_value` mended (it read only the first fact a select prints, and never compiled there); put it and its `range_review/` in place as there. `large.txt` with `SIZES=20000:1`, `recursion.txt` with `SIZES="300:1 300:3"`, and no `QUERIES` with `ALL=1`. `fix-*` is the head, `base-*` integration; `compare.py` shows them side by side. `way-tests-moved.patch` is the cure tried.

Third look, 162b0ec3f against integration 6e701d14c: `second-head/`, with `TOLD=told2.clj`. `live_costs` in `range_review.rs` counts what a live query's first poll and its poll after one write wait for, each on a cold replica (`SIZES=`); `compare-live.py` shows both. `1831c-*` are commits on a cold replica, by `commits.rs` (named `zz_save` elsewhere).

### For the review of #2554

At 51f8a9f73, against a477a3826. `2554/zz_run.rs` runs a file of programs (`SCRIPT=`): put it in `rust/dialog-notation/tests/` with a `[[test]]` of its name. `{RULE}` is the rule the last error named, `repeat N|form` the form N times, `layered LAYER|CLAIMS|RULE` a rule stored in a layer. `zz_save.rs` counts what a save and a command cost an empty replica (`trips-*.txt`). `first-both.txt` shows both commits.

Second look, 6140eb5e8 against integration 6c7c57887: `second-*.txt` are the programs, `second-*-both.txt` what both answer (`second-e` is the empty text that is refused), `many-again.txt` up to 8,000 commands in one commit, `trips-6140eb5e8.txt` and `trips-integration-6c7c57887.txt` the round trips.

### For the second look at #2178

At c1df25a3d, against integration e30125362. `2178/zz_opt.rs` goes to `rust/dialog-notation/tests/`, with a `[[test]]` of its name, in a worktree of each. It reads random concepts with optional fields on a cold replica: `ZZ_FROM`, `ZZ_TO` (databases, 0 to 48 were run), `ZZ_READS=42`, or `ZZ_FIELDS="a b c?,d e?"`. A line is database, things, layers, each field in one layer, ahead, fields, rows, a hash of them, trips, blocks. `base.txt`, `fix.txt` and `cured.txt` are what integration, the head and the head with `cure.patch` gave. `cured.txt` was made with the condition behind a switch, not with the patch itself. The scripts have this machine's paths.

`2178/other-*.txt` are the reads of `wip/join-review-probe` on integration, the head and the head with the condition.

### For the review of #2567

At bfb746037, against its parent 81425b5d0. `2567/zz_run.rs` as for #2554, with `json RULE` (a rule's descriptor, stored as it is written) and `upgrade`. `own-entry.txt` holds rules that read the entry they conclude, in the shape 0.5 stored a key; `own-entry-both.txt` is what both commits answer.

For #2570, which replaces it, at 536dbcf7b against integration 7ef84d105: `both-at-536dbcf7b.txt` is what both answer. `2567/zz_library.rs`: names of stored bodies and which are set aside (`BODIES=FILE GROUP=1 NAMES=1`; `GROUP=0` judges all together), over `stored-by-releases.hex` (from the fixtures), `results/2465-library.hex` and the notation tests' bodies. `CHAIN="200 400 800"` times a rule of that many equalities and reads; `long-rule.txt` is one through a query. `one-walk.patch` is the cure tried for it.

`2554/third/`: the third look at #2554, at 293350594 against integration 966dd9d67. What both commits answer and how many round trips they take, and `long.sh` and `stack.sh`, which build `long_rule_tests` without optimisation and find the smallest stack each needs.

### For the change to `fetch.rs` in #2477

At d44e73aad against integration 966dd9d67. `2477/zz_ahead_tests.rs` goes to `rust/dialog-soak/src/`, with `2477/switch.patch`: a cold replica reads a primary and two durable layers, with what is asked ahead of the primary walked in every line (`old`) and in the first alone (`new`). On integration the switch changes nothing. Random reads: `ZZ_FIRST=100 ZZ_COUNT=30 ZZ_ITEMS=3000 RUST_MIN_STACK=67108864 cargo test -p dialog-soak --lib zz_ahead -- --nocapture`; written ones: `ZZ_WRITTEN=three-reads.json`. `ZZ_TRIAL=1` turns on `no-entity.patch`, the cure tried. `random-*.txt.gz` and `w-s-*.txt` are what they printed; `cmpah.py` compares.

### Cold stacks: `wip/batch-9c`, `wip/batch-10` and #1831

`1831/zz_cold_stack_tests.rs` is the program of `wip/tools-2477` (how to run it is at its top). `cold-{base,fix,b10}.txt.gz`: integration e269e27da, 9c at d9c649ac9, batch-10 at c5988ea5b, seeds 200 to 319. `ten-reads.json` (`ZZ_WRITTEN=`, seeds 210 215 216 220 227 272 280, `ZZ_ITEMS=3000 ZZ_ONLY_AHEAD=1`): `x-9c.txt` against `x-1831.txt`, the join of #1831 at 2c0452cbe. `2477/slow-rule.rs`: how long a rule takes that reads its own relation twice with a stored relation between; it builds on v0.5.1 too.

`1831/full-{base,fix,b11}.txt.gz`: the same reads with all 120 seeds, on integration e269e27da, 9c d9c649ac9 and `wip/batch-11` d906884cc. Unzip and `python3 1831/split.py BEFORE AFTER`, which keeps the two budgets apart.

`saves/`: saves and live queries of a cold replica; see its own README. Found the longer save of #2439.

### For #2629

`2629/`: the ranges a live query watches, before (1c8fb4927) and after (da8f67e63), in a crate of its own. `cargo run --release -- SEEDS STEPS` compares every answer over random additions and removals; `cargo run --release -- 0 200000` times both.

### For the join of #2433 on wip/batch-12

`2433/`: `2433-second-review.patch` run on 134593601: `review_sleeper`, `review_random` (seeds 1 to 3000), and the 158 tests on branches made again, damage, migration, the registry and what is held nowhere.

### For wip/batch-13

In `saves/zz_writes_live_tests.rs`, beside the random saves and live queries:

- `zz_two_devices`: two devices save, push, merge and pull. `twocmp.py` compares two trees.
- `zz_alike`: cells of values spelled the same (#1834), held against a model.
- `zz_loops`: rules that loop through a keyed collection and recursions (#2562, #2630), asked cold, kept live, and held against the query asked anew. `lpcmp.py` compares two trees.

`saves/steps_random.rs`: each wait for the store on the device in random saves and pulls. Its first lines say where it goes.
