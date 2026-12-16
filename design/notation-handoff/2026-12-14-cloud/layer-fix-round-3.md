# Layer fix round 3: the worker's final state (unreviewed)

Branch `wip/m1-layer-fixes-3`, commit 7a3ec45a3, parent 8b4d2945c (`feat/layered-todo-m1`). One signed
commit. The worker says it compiles, is formatted and carries no probes; it has had NO independent review.
Paths are under `rust/dialog-repository/src/`.

## Status per item

**MF1 receiving side: done.** A claim reads only when every read the stack makes of its tree on its own
account reads: the revision record at resolve, the `dialog.layer/type` range (`Durables::read_held`,
`stack/durable.rs:1163`), the rule-trigger ranges, a write's settle and mint, and a merge. A tree that fails
one is held as a fault; its claims are passed over and reported until the next sync or open. No whole tree is
read at resolve.
- Fault machinery in `stack/durable.rs`: `fault` (987), `faulted` (992), `forget` (1000), `sift` (1102),
  `repin`, `blame` (1020), `names` (1044), `judge` (410), `corrupt` (436).
- Trigger probe: `probe_lines` (`repository/branch/transaction/induce.rs:948`), `StackContext::probe` (911);
  called before mint in `TransactionCommit::perform` (`transaction/batch.rs:839`) and in sync when the primary
  moved or a fault was held (`stack/sync.rs:195`).
- Write path: `mint_durables` / `mint_durable` (`batch.rs:1796`, `1900`). A mint that cannot read through its
  base faults the tree and retries, so an assertion lands beside the claim.
- Rule-body reads: a commit whose rule reads a block the stack never reads itself is refused once with
  `PublishError::VersionMismatch`, writes nothing; the tree is blamed and faulted (`batch.rs` ~885-925). An
  `Invocation` reruns by itself; a `StackTransaction` caller must rerun.
- Merge: `merge_sides` (`durable.rs:1995`) returns the base side as the unread one (`Ok(Err(base))`, 2092)
  when the failed block is not in the replica's own pre-pull tree.
- Cost: two range scans per durable layer per new layer head, local, skipped when the footprint is cached.

**MF1 sending side: done.** `Branch::push` carries, before the head, every tree the head newly points a layer
at, each as a delta against the tree the replaced claim named; claims are found in the differential walk push
already makes (`shipments_noting`, `repository/branch/push.rs:671`). Chosen over a remote existence check: no
extra round trip. Remote requests before -> after: plain push with a moved layer 3 -> 4; nothing moved 0 -> 0;
primary-only commit 3 -> 3; sync pushing a moved layer 5 -> 5. A relayed claim whose tree is on no store is
pushed as it is (`NOWHERE`, `push.rs:1592`, `907`). `Push::bare()` (`push.rs:71`) is test/helpers only.
Limit: a head already published without its tree is not healed by later pushes; there is no repair API
(stated in the CHANGELOG compatibility note).

**MF2: done, one part reported rather than built.** A sole unreadable claim no longer refuses writes (the
`!durable.aside` filter is gone from `batch.rs`, the `aside` carry from `stack/layout.rs`); writes and mixed
commits land beside the claim, which stays and stays reported. A live sync re-asserts the replica's pre-pull
revision beside the unread claims (`sync.rs` ~212, `ours`).
NOT BUILT, NEEDS THE MAINTAINER: a cold open after a plain `Branch::pull` that superseded the replica's own
claim cannot recover its own notes, because nothing records the last revision it read. Smallest addition: a
local, unsynced, per-layer record of the last revision read. That is a stored-format addition.
One expectation changed, as allowed: `stack/derived_errors_tests.rs` `unreadable_pointer_scenario`
(`it_opens_a_stack_whose_pointer_names_a_tree_it_cannot_read`): the write now lands, the claim is kept and
reported, unlayered read count 2 -> 3.

**Version mismatch after a partly failed multi-upstream sync: done.** Cause: the early `?` on the pull in
`stack/sync.rs` left the stack pinned at the old primary. Fix: on a pull error, repoint if the head moved,
then return the error (`sync.rs` ~161).

**Own-root corruption read as empty: done.** In `judge`: bytes this replica holds that fail verification are
a loud error whoever wrote the claim; bytes it does not hold are a passed-over claim, its own included. An
absent interior block of its own claim: an assertion lands beside it.

**Retractions: NEW BEHAVIOUR THE WORKER DECIDED, NEEDS REVIEW AND PROBABLY THE MAINTAINER.** A retraction
from a tree that does not read through cannot land beside it (the new tree holds no retraction, so the fact
returns at the next merge; seed 21129, intermittent silent loss). Now `mint_durable` faults the tree and the
commit is refused once with `VersionMismatch`, writing nothing (`RETRACTS`, `batch.rs:1878`, ~2058, ~895).
Consequence: a rerun finds the note no longer read and the retraction is a no-op. A tombstone against unread
content is not expressible today.

**CHANGELOG: done** (`## Unreleased` rewritten; re-read against final behaviour before merging).
**wasm doc: done** (header of `stack/separate_stores_tests.rs`, comment above its `mod` in `stack.rs` ~937).
**Generator: done, not fully re-verified.** `wide_apart` (`stack/separate_stores_tests.rs:2384`) has 22
choices (plain push, push without the tree, offline as is, an upstream lost and dropped). `DIALOG_APART_*`
knobs inert by default. It tolerates two refusals for a partly offline replica and checks the head did not
move: the retraction `VersionMismatch`, and "watermark diff ... is not in the local archive" (the primary's
own tree not all held offline; by reading, predates this work).
**Also:** `rules.rs` trigger-footprint cache holds 8 heads, not 1 (`FOOTPRINTS`, 536); one slot cost +8 node
reads per commit with the probe.

## Tests added (`stack/separate_stores_tests.rs`, each volatile and `_on_the_filesystem`)

`it_syncs_and_commits_past_a_tree_whose_blocks_no_remote_holds`,
`it_pushes_its_primary_alone_with_the_trees_it_points_at`,
`it_writes_into_a_layer_whose_only_claim_names_content_it_cannot_read`,
`it_keeps_its_own_notes_when_a_claim_it_cannot_read_replaced_its_own`,
`it_commits_after_a_sync_that_could_not_pull_every_upstream`,
`it_fails_on_a_block_it_holds_that_does_not_verify_and_passes_over_one_it_does_not_hold`,
`it_fails_on_its_own_claim_that_does_not_verify_and_writes_beside_one_it_cannot_reach`,
`it_merges_a_claim_it_can_read_again_in_its_next_write`,
`it_passes_over_a_claim_whose_tree_a_rule_cannot_read_through`,
`it_refuses_a_retraction_from_a_tree_it_cannot_read_through`.
Helpers: `helpers.rs` `Failing` gained `Fault {Fails, Corrupt, Absent, Away, Tampered}`, `fault`, `asked`.

## Verified by running (worker's word)

- Against a pre-fix build the first 8 scenarios, the rule-body test, the extended generator (20 tests) and the
  allowed derived-errors test fail. The retraction test was not run pre-fix.
- `cargo fmt --all --check`; clippy all targets all features `-D warnings`; the notation `markup` rustc;
  `dialog-search-tree` 438 passed; `dialog-corpus` 369 passed;
  `cargo test -p dialog-repository --features helpers,integration-tests --no-fail-fast` 1743 passed, 0 failed,
  9 ignored.
- Reviewer probes, one build before the last `batch.rs` change: `rvh_wide` seed 62079 (`RVH_PUSH=1
  RVH_STEPS=80`) converges on both providers; `rvh_wide` 62000..62200 0 failing; `rvh_4a_*` writes land;
  `rvh_write_after_return` merges, 1 claim, no reports; `rvh_blind` 70000..70060 0 failing.
- Tree node reads, before -> after: open 12 -> 12; resolve 8 -> 8; commit into a durable layer 30 -> 22; first
  such commit 39 -> 23; sync nothing to pull 5 -> 5; first sync after a layer write 5 -> 7; sync with a moved
  primary 146 -> 146; contested merge 1001 -> 1003. Measured before the retraction change.

## NOT verified

- `cargo test -p dialog-notation -p dialog-query -p dialog-html --all-features --no-fail-fast` (was compiling).
- `cargo check --tests --target wasm32-unknown-unknown -p dialog-repository` on the final code.
- Wide generator ranges on the final binary: 20000..21500 at 80 steps passed on volatile only; 30000..31500
  and 10000..10500 not started. Seed 30809 not re-run after its fix. Perf and soak gates not run.

## Dead ends, do not retry

- Reading whole trees at resolve (cost).
- Text-only `Durables::blame` for the retraction case (misses a base built by a merge of claims, seed 30809).
- A hard error when the merge of the replica's own pre-pull revision fails (flaky; replaced by `names`).
- Letting a retraction land beside the claim (silent loss, seed 21129).
- Classifying a mint failure by the cells alone (failed forever, seed 3014).
- A single-slot footprint cache with the probe (+8 reads per commit).

## Known limits, not fixed

- `Branch::fallback()` hydrates through the first remote route only; if that upstream is unreachable, reads
  fail although another is reachable, and sync can fail with a non-`Partial` pull error.
- The staged-chain second `mint_link` call site (`batch.rs` ~1029) surfaces the induction error, not
  `VersionMismatch`.
- A plain query over a range that does not read through fails with that range's error.

## Reproducing the seeds

Build: `CARGO_INCREMENTAL=0 cargo test -j 4 -p dialog-repository --features helpers,integration-tests --lib --no-run`.
Each line goes in front of
`cargo test -p dialog-repository --features helpers,integration-tests --lib it_converges_across_separate_stores_that_go_offline -- --test-threads 2`.

| Seed | Env | Showed | Now |
|---|---|---|---|
| 3014 | default run | filesystem, intermittent: write "could not read the tree it builds on" | fixed |
| 21129 | `DIALOG_APART_FIRST=21129 DIALOG_APART_SEEDS=1 DIALOG_APART_STEPS=80` | ~1 in 12: dropped retraction of `b21` | fixed, 10 of 10 |
| 20940, 21427 | `DIALOG_APART_FIRST=<seed> DIALOG_APART_SEEDS=1 DIALOG_APART_STEPS=80` | "watermark diff ... not in the local archive" | tolerated by the generator |
| 30809 | `DIALOG_APART_FIRST=30809 DIALOG_APART_SEEDS=1` | volatile: retraction surfaced as an induction error | fixed, NOT re-run |

Ranges still to run: `DIALOG_APART_FIRST=20000 DIALOG_APART_SEEDS=1500 DIALOG_APART_STEPS=80`,
`DIALOG_APART_FIRST=30000 DIALOG_APART_SEEDS=1500`, `DIALOG_APART_FIRST=10000 DIALOG_APART_SEEDS=500`.
Failures are timing-dependent: repeat a seed about 10 times.

Reviewer probes are on branch `wip/m1-review-probes` under `review-probes/`. Append `rvH_apart_probes.rs` and
`rvH_apart_probes_2.rs` to `stack/separate_stores_tests.rs`, and `rvH_cost2.rs`, `rvH_shared_probes.rs`,
`rvH_blind.rs` to `stack/merge_history_tests.rs`. Run with
`RVH_PUSH=1 RVH_FIRST=62079 RVH_SEEDS=1 RVH_STEPS=80 RVH_DIAG=1 ... rvh_wide -- --nocapture`.

## A layer tree that cannot be uploaded whole (asked 2026-12-15, clarification pending)

The case asked: a replica holds a peer's claim pointing a layer at a tree this replica never fetched, and
pushes to a remote. Option (A), built in round 4 as `PushError::Uncarried`, refuses the whole push to that
remote. Option (B) publishes the head without that tree and reports the claim as not carried. The
supervisor recommended (B).

The maintainer, verbatim: "I think pull should probably fail there until we are able to fetch layers to be
reconciled. If we never read form layer we don't even need to pull those blocks to begin wiith"

Open: whether "pull should fail" means the whole pull, or only the reconciliation of that layer. The
supervisor asked, because a whole pull failing on a claim to a tree no store holds would stop the replica
receiving anything from that remote ("data never breaks a working system").

Clarification asked (2026-12-15): (i) the whole pull fails, or (ii) the pull brings everything else and only
that layer's reconciliation fails: the layer is set aside and reported until its blocks can be fetched, and
a write needing them fails, as ruled for retractions. Push carries only trees this replica holds and
publishes its head without a tree it never fetched (option B). The supervisor recommended (ii) with B.

The maintainer, verbatim: "Accept and record"

Supervisor's reading: (ii) with B is accepted. Round 4's `PushError::Uncarried` (option A) is replaced:
- A push publishes the head, carries every layer tree this replica holds, and reports a claim whose tree it
  does not hold as not carried.
- A pull never fails because of such a claim. The layer is set aside and reported.
- A write that needs the unheld blocks fails.

### Superseded by the maintainer, 2026-12-16

The maintainer, verbatim: "Do we actually replicate roots of layers if they aren't read ? I think reality is
that `pull` takes enum that tells how much to replicate / download and I think we should stick to it not
reinvent other things. So if pull fails with requested replication nothing moves, if it succeeds the we do
what push needs to do. I also realize that partial uploads will catalyze  the issue so we should not do it,
we either perform push similar how it works without layer on main or it fails that way errors do not
propagate through the network. We could choose more enum variants for pull and maybe even add some to push
but for now this seems to make most sense to me"

What the code does today (supervisor, read on wip/m1-layer-fixes-3 at 481487a7f):
- Under `Download::MinimalRanges`, a pull fetches nothing of the primary or of any layer tree. Heads are
  adopted by reference (`pull.rs` `prepare_downloaded`).
- Under every other `Download`, a pull also downloads each tree the adopted head points a durable layer at,
  with the same extent, before any cell is written. A download that could not be made fails the pull, and
  nothing moves. The exception is a pointed tree whose blocks no store the pull reaches holds (`unheld`): the
  pull goes on, and the stack passes that claim over.
- The stack reads a layer at the greatest claim it can read (`stack/durable.rs` `read_claims`). A claim
  whose blocks can't be fetched now (offline) is passed over the same way, and the layer reads and takes
  writes at an older claim.

Supervisor's reading of the decision, to confirm. It replaces "(ii) with B" above:
- **Pull** follows the `Download` it was asked for, for the primary and for every pointed layer tree alike.
  If what was asked can't be brought, the pull fails and nothing moves. The `unheld` exception goes.
- **Push** works as on main, closure-complete for the primary and every layer tree it carries, or it fails
  and publishes nothing. No partial upload. This is round 4's `PushError::Uncarried` (option A).
- **Reads and writes** that descend into blocks that can't be fetched fail, as on the primary. The newest
  claim stands, and an older readable claim is not substituted for one that can't be fetched now.
- Open, to file after M1: recovering a layer whose blocks no store holds.
