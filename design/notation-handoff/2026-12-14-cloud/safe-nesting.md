# Safe nested-read scheduler: the worker's final state (unreviewed, unfinished)

Branch `wip/m1-safe-nesting`, commit 320a7cf4d, on top of 042b7cb2b (`feat/m1-keyed-read`). Signed.
Replaces the `unsafe` scheduler of `rust/dialog-query/src/concept/query/nesting.rs`. The worker says
`nesting.rs` has no `unsafe`, no `transmute`, no raw pointer dereference, no new crate, and
`#![forbid(unsafe_code)]` is in `dialog-query/src/lib.rs`. NOT reviewed. Only 14 unit tests were run.

## Design: an explicit parameter, not the environment

- `Descent<'a>` (`pub(crate)`) wraps `Option<Arc<Mutex<State<'a>>>>`; `State` holds the read stack, `base`
  and `waiting: Vec<Arc<dyn Advance<'a> + 'a>>`. `Descent::default()` is unrooted and allocates nothing;
  `.root()` allocates the `Arc` once.
- No thread-local in production code. One remains inside `mod tests`, supplying a `Descent<'static>` to
  test-only `Nested::new` / `Input::new`, so the 14 unit test bodies are unchanged. Production constructors:
  `Nested::within(descent, concept, rows: Pin<Box<S>>)`, `Input::within(descent, rows)`.
- Handover: `Nested` owns its rows as `Pin<Box<S>>` and is `Unpin`. On first handover it moves the box into
  an `Arc<Handed<S>>` cell shared with the descent. Whoever polls takes the rows out, polls with no lock held,
  puts them back. A dropped read empties its cell and leaves `waiting`. `Input` uses `pin_project_lite`
  (already a dependency).
- The environment route is a dead end: a registry reachable from `&'a Env` must hold streams that borrow that
  env, the env type becomes invariant in `'a` and dropck rejects it.

## Public signatures changed: none

Every `pub` function keeps its signature and delegates with `Descent::default()`. New `pub(crate)` twins:
`Plan::evaluate_within`, `Plan::evaluate_boxed_within`, `Plan::reads`; `Conjunction::evaluate_within`
(private `fold_within`; `into_fold` is `#[cfg(test)]`); `Disjunction::evaluate_within`;
`Recall::evaluate_within`, `Recall::rows_for_within`; `DynamicAttributeQuery::evaluate_within`,
`OptionalAttributeQuery::evaluate_within`; `fixpoint::{evaluate_within, evaluate_table_within,
extend_within, retract_within}`. Crate-internal functions that gained a `descent` parameter:
`ConceptQuery::evaluate_proved`, `evaluate_erased`, `evaluate_unsorted`, `through`, `through_erased`,
`relation`, `read_relation`, `picked`, `reduce_rows`, `negate`, `negate_in_bulk`,
`DynamicAttributeQuery::read` / `derived`, `fixpoint::Continuation::rows`. `Picked<'a>` became `Picked<'a, R>`.

## Cost: designed, not measured

- A shallow read should allocate nothing extra; `read_relation` count unchanged; a handed-over read
  allocates one `Arc<Handed>` where it allocated one `Box<Handed>`.
- New: one `Arc` per top-level evaluation that roots a descent (a lone top-level concept read once it has a
  row and rules, a top-level derived-attribute read, a top-level `Conjunction` with two or more reading steps).
- Per poll of a nested read: two uncontended mutex lock pairs and one `Identity` `Arc` clone, in place of
  thread-local plus `RefCell`.
- The Perf gate tolerance is 1% instructions and 1% plus 16 allocator calls: this must be measured in CI.

## What was run

- `cargo check -p dialog-query --all-targets --all-features` passed on native, then one more edit was made
  (removed unused `Descent::rooted`; tests' thread-local now `Descent::default().root()`): RE-CHECK FIRST.
- `cargo test -p dialog-query --all-features --lib nesting`: 14 passed before that last edit, including the
  5,000-deep chain and both waker-drops-read tests.

## Left to do, in order

1. `cargo check -p dialog-query --all-targets --all-features`.
2. `cargo check -p dialog-query --target wasm32-unknown-unknown`.
3. Both full suites. Watch `dialog-notation/tests/deep_chain.rs` and `dialog-repository`
   `missed_cycle_race_tests.rs`.
4. `cargo fmt --all`, then clippy all targets all features `-D warnings` (expect `too_many_arguments`,
   `large_futures`, `dead_code`).
5. Re-read the module doc of `nesting.rs` against the final code.
6. Retitle the wip commit; measure allocations.
7. Independent review, with "any `unsafe` is a must-fix" and the behaviour differences below as its scope.

## Behaviour differences to review

- A read's first input row and its `SelectRules` ask are polled outside the read's `Nested` entry; depth for
  those polls is one less. Attribution is claimed unchanged.
- At inline depth 16 or more the shell frame and the first input poll run inline before the handover.
- The cycle check still runs before any input is polled (`descent.acyclic()`; the `Nested` is `.admitted()`).
- Depth is counted per descent, not per thread: a path that does not thread the descent becomes its own
  driver with its own 16 levels.
- Deliberately unthreaded, as top-level entries: `affected.rs` (`sideways_heads`, `elected`),
  `query/fold.rs`, `query/deep.rs`, `query/premises.rs`, `query/application.rs`, the resolver and
  `supplied.rs`, raw scans in `all.rs` / `only.rs`. CHECK whether the `syntax/analyze` resolver can read
  concepts from inside a rule body; if it can, nesting through it is unbounded again.

## Dead ends, do not retry

- A registry in the env, the `Memo` or `Holds` (self-reference; `Memo` and `Held` are `'static`).
- Any thread-local, `Waker` or return-value channel from a deep read to the driver (`'static` only;
  `Context::ext` is unstable).
- Rows inline and pinned in the read, shared with the driver (needs a move out of a pin).
- Deciding inline versus heap lazily at first poll (a read's poll depth is not fixed).
- Creating the descent lazily below some depth (wide shallow bodies cannot hand over).
- Polling on scoped threads (not on wasm).

## Perf cost accepted (2026-12-15)

The bounded cost rounds left two rows over the 1% instruction tolerance at fb90067ba (base 042b7cb2b):
- rule-point +1.0026% (28247133 -> 28530347);
- rule-recursive +1.0031% (431096261 -> 435420550).

Every allocation row was inside tolerance. The cost is about two uncontended `std::sync::Mutex` round trips
per poll of a nested read, where the unsafe scheduler used a thread-local `RefCell`. Three attempts were
measured and reverted: an atomic feeding mark (cannot be exact), folding the pop into the next lock (worse,
+1.19%), and reserving the reads buffer (worse, +1.013%).

Asked to accept it, the maintainer answered, verbatim: "Accept". How the Perf gate is passed (re-recording
the baseline, or the gate-change-approved label) is still the maintainer's to say.

The independent review of cbd2390a5..fb90067ba was READY. Its probes are committed as 2441f0b33. Filed: #1047
(a deep chain's first read grows faster than the square of its depth).

The maintainer was asked whether the supervisor should re-record the two rows' baseline in keyed read's
pull request or whether they would add gate-change-approved. They answered, verbatim: "Accept and record".

Supervisor's reading, to be confirmed before acting: approval to re-record the Perf baseline for rule-point
and rule-recursive only, in keyed read's pull request, with the before and after numbers in its body.
