# feat/subscribe-with-rule: a subscription takes a rule laid over it

On main `e444fd912`, five commits, head `b53db83e2`:

- `e779b4d7e` test: the tests first, in `dialog-repository/src/repository/branch/subscribe_rule_tests.rs`. It does not build alone: it calls `Subscription::with`, which `70ae0fd48` adds.
- `d236d6aa2` test: `cargo fmt` of that file.
- `8ee8c32ca` refactor: `Delta` moves to `dialog_query::query::Delta`, re-exported from `dialog_repository` at the path it had.
- `70ae0fd48` feat: `Subscription::with(statement)` and `FoldSubscription::with(statement)`. What is laid is kept on the subscription (`laid: Changes`) and folded into the query layer of every evaluation (the three `QueryLayer::from(&self.branch)` sites in `subscription.rs` take `.with(self.laid.clone())`). It is not committed and not written to the session overlay. This covers `Branch::subscribe`, `Branch::subscribe_fold`, `Stack::subscription` and `Stack::fold_subscription`. The shared `Stack::subscribe` takes no rule: its readers share one evaluation keyed by the query's identity alone.
- `b53db83e2` docs: the CHANGELOG entry.

Tests, on the volatile provider, and the filesystem provider where a branch is used:

- a subscription with the rule laid derives through it;
- its delta arrives when a fact the rule reads lands, and nothing is retracted;
- the session overlay's sequence does not move;
- a subscription and a query without the rule derive nothing;
- the same for a fold subscription (counts 1 with the rule, 0 without) and for a stack's subscription.

With the three sites reverted to `QueryLayer::from(&self.branch)`, all five tests fail; with the change they pass.

To take it:

    git fetch scratch/engine-patches/subscribe-with-rule/subscribe-with-rule.bundle feat/subscribe-with-rule
    git checkout -b feat/subscribe-with-rule FETCH_HEAD

The five `.patch` files are the same commits for `git am`.

## Gate, on `b53db83e2`

- `cargo fmt --all -- --check`, `cargo clippy --all --all-targets --all-features -- -D warnings`, `cargo +1.93.0 check --workspace --all-targets`, `cargo check --target wasm32-unknown-unknown -p dialog-query -p dialog-repository --tests`: clean.
- `cargo test --workspace --lib --tests --bins`: 4354 passed in 73 targets, 0 failed, 22 ignored, dialog-common's convention test among them.
- `cargo test -p dialog-query -p dialog-repository -p dialog-common --doc`: passed.
- `cargo test -p dialog-baseline --release --lib --tests`: passed.
- `subscribe_rule_tests` in headless Chrome (wbg-pool): 3 passed; the two filesystem tests are native only.

## Perf sweep

`dialog-perf sweep` of main `e444fd912` and of `b53db83e2`, one machine, then `dialog-perf compare`: 33 scenarios, "no regressions", every counter unchanged. The `subscribe-*` scenarios lay no rule, so they measure that a subscription laying nothing pays nothing: -0.0% on each.

| scenario | main | branch | change |
|---|---|---|---|
| commit-batch | 266427955 | 266393831 | -0.0% |
| commit-derived | 75872186 | 75849071 | -0.0% |
| commit-hot-key | 150817955 | 150814919 | -0.0% |
| commit-rows | 156291548 | 156314711 | +0.0% |
| commit-succeed | 981021821 | 981076887 | +0.0% |
| concept-optional | 133062013 | 133214281 | +0.1% |
| export-walk | 22561221 | 22561209 | -0.0% |
| first-query | 1325516 | 1325101 | -0.0% |
| number-commit | 739418238 | 739381776 | -0.0% |
| number-point | 20955505 | 20951687 | -0.0% |
| number-range-mixed | 6552175 | 6551915 | -0.0% |
| number-range-narrow | 4212106 | 4211437 | -0.0% |
| number-range-wide | 19847966 | 19853370 | +0.0% |
| number-scan | 20877593 | 20901133 | +0.1% |
| query-join | 49504175 | 49461053 | -0.1% |
| query-member | 85913674 | 85894321 | -0.0% |
| read-point | 11854918 | 11859772 | +0.0% |
| read-scan | 19962281 | 19972990 | +0.1% |
| read-sibling | 17301155 | 17294364 | -0.0% |
| rule-dispatch | 442319117 | 442348789 | +0.0% |
| rule-install | 118800414 | 118788540 | -0.0% |
| rule-overlay | 171407302 | 171388133 | -0.0% |
| rule-point | 28149479 | 28140070 | -0.0% |
| rule-ranked | 35294638 | 35286067 | -0.0% |
| rule-recursive | 431327351 | 431103247 | -0.1% |
| rule-scan | 57885445 | 57741190 | -0.2% |
| rule-session | 38589668 | 38590179 | +0.0% |
| subscribe-fanout | 29040309 | 29040256 | -0.0% |
| subscribe-pulled | 28884115 | 28883259 | -0.0% |
| subscribe-repoll | 6923584 | 6921798 | -0.0% |
| transaction-reads | 250685910 | 250683109 | -0.0% |
| window-constant | 839810133 | 840819869 | +0.1% |
| window-joined | 3219277925 | 3217369414 | -0.1% |

The numbers are `instructions.outside_allocator`.
