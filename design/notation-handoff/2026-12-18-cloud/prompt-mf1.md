You are finishing **#1063 (keyed read)** in `dialog-db/dialog-db`, up to the point where it is ready for one more independent review. The supervising agent does that review, re-records the approved perf rows and merges. **Do not** merge, mark the PR ready, add labels, or touch `perf/baseline/` or `soak/baseline/`. Never touch `main`.

## Read first

- **The review to address:** PR #1063, the comment "Independent re-review at d260e60b2: NOT READY" (the newest review comment): `gh api "repos/dialog-db/dialog-db/issues/1063/comments?per_page=100" --jq '.[-3:][].body'`.
- **The reviewer's probes:** on branch `docs/notation-requirements`, `design/notation-handoff/2026-12-18-cloud/probes/`:
  - `keyed_review_d260_notation.rs`: probes A, B, C, E, H, I, J, K, K2 and L. Copy it into `rust/dialog-notation/tests/` to run.
  - `keyed_review_d260_repository.rs`: needs `#[cfg(test)] mod review_probe_tests;` in `rust/dialog-repository/src/repository/branch.rs`.
- **Background:** `handoff-evening.md` in the same folder. Follow every file in `.claude/rules/`.

## Where the code is

Branch `wip/m1-safe-nesting`, head **d260e60b2**. Its base is `feat/layered-todo-m1` at c2e7dc36. Check the head before you start. Commit on top: merge, never rebase or force-push.

## Required

### MF1: catch the negation cycle again

Probe C (`probe_c_relation_reads_entry_of_its_name`):
```
(deduce (?t :todo/tag* "a") (?t :todo/meta* {"tag" _}))
(deduce (?t :todo/meta* {"tag" "c"}) (?t :todo/title _) (unless (?t :todo/tag* "a")))
```
This is a negation cycle with no consistent answer.
- **At b773b0417:** both rules are set aside, the same from every end.
- **At d260e60b2:** nothing is set aside, and the reads contradict each other.

**The cause:**
- `DeductiveRule::reading` (`rust/dialog-query/src/rule/deductive.rs` ~272-273, ~325-329) leaves a body read at a text key as a plain read of the relation when that relation has rules of its own.
- Evaluation (`attribute/query/dynamic.rs` ~444-450) then runs only the relation's rules.
- The new `Node` split in `session/dependencies.rs` (`push_reads` ~880-917) mirrors that dispatch, so the analysis no longer sees the edge.

**Pick a fix and argue it in the commit and in your report.** The reviewer offered:
- (a) In the analysis, treat a body read at a text key whose relation has rules of its own as reading both `Node::Concept(R)` and `Node::Entry{collection, R}`. This is conservative and restores b773's verdict from every end. It is the smaller change and the preferred one for M1.
- (b) Make dispatch coherent, so an entry read sees both rule sets. This would also fix SF3 below, but it changes what reads answer. Take it only if it is small and you can show nothing else changes; otherwise leave it for M1.1.

**Whatever the fix, it must hold:**
- M-A stays fixed: every read agrees on what is set aside, and nothing listed in `dialog.rule/quarantined` runs in any read.
- M1 and M2 stay fixed.
- Every genuine cycle is still caught from every end (probes B, E, H and L).
- Fix the `Node` doc comment (dependencies.rs ~715-722); the review calls it N1.

**Tests:** add probe C as a real test in `rust/dialog-notation/tests/keyed_entries.rs`. Cover both install orders and every end: `tag*`, `meta*{"tag" ?v}` and `meta*{?k ?v}`. Assert that both rules are set aside and that the ends agree. Use `matches!` on any error variant.

### SF1: restore the deep race test's hold points on native

`DEEP_MOST = 12` (`rust/dialog-repository/src/repository/branch/missed_cycle_race_tests.rs` ~570) cuts the 60-link held read from 48 points to 12 on every platform. Restore 48 on native; the reviewer measured 56.9 s there.

If wasm needs fewer, gate the lower number with `#[cfg(target_arch = "wasm32")]`, with a doc comment saying what wasm does instead and naming the native test that covers the rest (`.claude/rules/authority-tests.md`). Check that the wasm run still ends well inside the 180 s limit: `test:web:debug -E 'test(missed_cycle_race)'`, or `cargo nextest run -p dialog-repository --lib --target wasm32-unknown-unknown -E 'test(missed_cycle_race)'`.

### SF5 and N2

- **SF5, CHANGELOG `## Unreleased`, #1063's entry:** say what users see, not analysis nodes. Correct the claim that "a named relation of a domain is the entry under its name" where it is not true: top-level reads, and relations with rules of their own. Name the limit SF3 describes.
- **N2:** `ConceptQuery::identity()` (`concept/query.rs` ~648) now keeps the entry key only for collection attribute concepts. Either keep the old logic, or show (with a comment, and a test if it is cheap) that no other concept carrying `value/key` reaches it.

## Should, if small

**SF2.** `own_rules` (dependencies.rs ~1190) is computed before rules are set aside. Once all of a relation's own rules are set aside, reads fall through to the collection, and the static analysis misses the cycle that closes. The runtime net still catches it (probe A), so the verdict is consistent and visible, but it picks a different rule than the newest. If recomputing the bridging after set-aside is small and safe, do it, with probe A as a test. If not, say so in your report; it goes to M1.1.

## Leave for M1.1 (do not fix here)

- **SF3:** entries a collection rule concludes are seen by some reads and not by others (probes I, J, K and K2).
- **SF4:** a multi-field Rust `ConceptDescriptor` never sees a derived entry (`resolve_bundle`, session.rs ~3854).

The supervising agent files these as issues.

## Perf

Callgrind instruction counts are what the gate measures. A macOS run without callgrind does not show them, so check CI's Perf gate on your head.

**Approved and to be re-recorded later by the supervisor**, compared with d260e60b2's CI numbers:
- read-keyed-range: instructions +1.0% against `perf/baseline`;
- window-joined: instructions +1.3% against the base sweep;
- commit-derived: alloc bytes +1.0% against the base sweep.

If your change pushes any row beyond those numbers, or makes another row fail, say so with the numbers. Do not record anything.

## Before you push

- `cargo fmt --all`.
- `cargo clippy -p dialog-query -p dialog-notation -p dialog-repository --all-targets --all-features -- -D warnings`.
- `cargo check -p dialog-repository --lib`, with no features and with `--features helpers`.
- `cargo test -p dialog-query --lib`.
- `cargo test -p dialog-notation` (the full suite).
- `cargo test -p dialog-repository --features helpers,integration-tests --lib -- missed_cycle rules induce succession keyed supplied quarantin`.
- The wasm race tests (see SF1).
- All four probe files under `probes/` against your head: `keyed_review_m1_m2.rs`, `keyed_rereview_ma.rs` and the two `keyed_review_d260_*`. For each probe whose outcome changed from d260e60b2, say whether it changed on purpose.

If builds are OOM-killed, run one cargo build at a time with `CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0` and `-j2`.

## Pushing and reporting

Push to `wip/m1-safe-nesting` with short conventional commit messages, one commit per fix, and the repository's commit trailers. You may leave one short comment on #1063.

Report:
- the new head SHA;
- how MF1 was fixed and why it is sound;
- what you did about SF1, SF2, SF5 and N2;
- the tests you added;
- the local results, with counts;
- the probe outcomes that changed;
- CI's state on your head, including the Perf gate rows.
