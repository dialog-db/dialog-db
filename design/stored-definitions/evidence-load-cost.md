# Where loading a stored rule spends, 2026-12-05

Measured by a worker on main at `11a13275`, with scratch timers and a
release test on a volatile peer; nothing committed. macOS wall clock,
each scenario run once, so the ratios are what to read. Storage in
memory, so reading the tree has no I/O in it. Shapes: A deductive, 2
premises; B deductive, 8 premises with a formula, an `unless` and a
read of A; C inductive, 4 premises; N copies with distinct attributes.
Asked because the maintainer wants the stored canonical form to be
cheap to turn into what evaluation needs.

## A cold query of B, N = 1000 (hydrates B and A)

| stage | µs | share |
|---|--:|--:|
| reading the rule facts | 81 | 2.7% |
| dag-cbor decode | 37 | 1.2% |
| judging the stored bodies (compile 191, identity 63) | 294 | 10% |
| rules the engine builds from a body: covering, 9 a query | 783 | 26% |
| the same: heads split an attribute, 3 a query | 576 | 19% |
| the same: implicit rules, 20 a query | 195 | 6.5% |
| program analysis | 245 | 8% |
| first planning | 66 | 2% |
| evaluation and the rest | 540 | 18% |
| total | about 2970 | |

The same at N = 1 and 100: 2.95 and 2.91 ms. Load is lazy and does not
grow with the rules installed.

One body alone, median: A 49 µs, B 195 µs, C 91 µs. Of B's 195:
decode 18.6, analysis 23.6, plan check 19.5, canonicalizing 67.2,
analysing again 10.4, identity 45.5. The last three recompute what the
stored bytes already are: 63%. An inductive body pays 16.5 of its 91
µs for a deductive decode that fails first.

## Warm

| path | from the stored form | whole |
|---|--:|--:|
| query of B | 8.4 µs | 266 µs |
| commit firing one inductive rule: planning it again | 4.5 µs | rule 69 µs, commit 585 µs |
| commit with 3000 rules and none triggered | +158 µs over no rules | 349 against 191 µs |

In the last, 55 µs is every `dialog.rule/on` and `reads` row read
again: the footprint is cached by head and every commit moves the
head.

## What throws the work away

| event | recomputed at the next query | µs |
|---|---|--:|
| reopening the branch | nothing | 8 |
| a commit of plain facts | nothing | 14 |
| a commit adding one unrelated rule | every concept's rule set, its analysis, covering and implicit rules; bodies, heads and plans kept | 1000 to 1500 |
| a pull, even of plain facts | the same as a rule change | 1500 |
| a new process | everything | 3300 |

The caches of rule content hold 2048 entries a kind; past that, heads
are split again.

## What is derived at load, and from what

| | a function of |
|---|---|
| inferred types (about 5% of the body's size), the safety verdict, the canonical spelling, the identity, the premise graph, heads split an attribute, covering rules, `on`/`derives`/`reads` reaches | the body alone |
| edges across concepts, stratum, recursion, quarantine, which rule is selected | the rule set |
| premise order for an adornment, seeded plans | the query |

The planner reads no statistics.

## No gated scenario measures this

`first-query` has no rules; `rule-install` decodes every body in the
commit's validity check, so its read is never cold; `rule-point` and
`rule-session` are warm.

Scratch: worktree `agent-a784f3b43a99e87fa`,
`rust/dialog-perf/tests/scratch_rule_load.rs`,
`target/scratch-rule-load.patch`.

## What the engine builds at load, read and run on `11a13275`

For a rule `item{title, price}` reading `stock/title` and
`stock/price`:

| built at load | what it is | a function of | gone if the stored form is already so |
|---|---|---|---|
| head split (`head.rs`, `heads()`) | the rule once for each attribute it derives, re-headed onto that attribute as `{this, value}`, compiled and canonicalized again each | the body | yes |
| covering (`deductive.rs`, `covering()`) | the one source rule re-headed onto the concept asked for, the other fields joined from stored scans; gives the exact answer with no election when that rule is the only source | the body and the concept asked for | no |
| implicit rule | a concept's own rule, a scan for each field; kept for a descriptor instance only, so built again for each fresh one | the concept | no |
| selecting | the concept read through the attributes some rule derives | the rule set | no |

Each head carries its origin, and the body's rows are remembered by
the source rule for a query (`recall.rs`, `Memo`), so a head of two
attributes evaluates its body once. Without the origin each attribute
would run the body.

Run, cold query of B, N = 100, three rounds:

| | µs a query |
|---|--:|
| as it is | 2946, 2979, 2938 |
| heads, covering and implicit rules kept across the clear | 1099, 1070, 1110 |

About 63% less, an upper bound: the kept rules carry memos with them.
One body hydrated with canonicalizing and analysing again skipped and
identity taken from the bytes: 66 µs against 196 and 191.

## How alternatives and conflicts behave today, run

Two rules deriving `card{title, price}` for one entity, "A"/1 and
"B"/2. "Replicas" are two branches of one repository synced by pull.

| case | observed |
|---|---|
| deductive, cardinality many | 4 rows, crossed. Attributes are joined on the entity. |
| the same, two entities | 2 rows |
| inductive pair, many | 4 combinations, crossed |
| deductive, cardinality one, sources of one commit | always "A", whichever rule is read through, in either order of installing, on both replicas: standing ties, the hash of the value decides |
| the same, sources of separate commits | the newer source fact's value |
| the winning rule retracted | "B" appears; a subscription reports +B, -A |
| inductive, cardinality one | both facts stored; the read elects "A"; in either order |
| the winning fact retracted | "B" returns |
| two replicas writing "A" and "B" at once | both kept; the same election; ties on edition go to the hash of the revision, not of the value |
| a stored "A" and a deduced "B" | the newer of the stored fact and the deduced value's source fact |

One election (`query.rs` `resolve`, `update.rs` `newer`) serves rules
and replicas. Already written: `notes/attribute-heads.md` line 86, "A
derived value competes with stored and other derived values for the
same entity under the attribute's policy, exactly as two stored values
do." Settling by a majority of rules is written nowhere searched.

Scratch: worktree `agent-a1fed80358963f254`,
`rust/dialog-perf/tests/scratch_alternatives.rs`,
`target/scratch-decomposition.patch`. The descriptions of pull
requests 788 and 790 could not be read; GitHub answered 502.
