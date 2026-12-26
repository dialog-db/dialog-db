# The first load, measured

What `../stored-syntax-rules.md` ("The first load, against 0.5") rests on, for
whoever makes the lookup of stored rules about syntax cheaper. These programs
are trials and are not built with the workspace. What holds the result is the
test `it_loads_a_page_first_in_the_trips_of_0_5` in `dialog-soak`.

## The programs

- `probe-0.5.patch`: applies to `release/0.5` at `14b1dd06c`.
- `trial-0.6.patch` with `first_load_0_6.rs`, copied to
  `rust/dialog-soak/src/first_load_tests.rs`: apply to `721d354c1`. (Later
  commits hold the test of that name.) The variable `SPIKE` picks the lookup:
  unset is as built, `index` keeps a copy of each rule at every entity it is
  found by, `region` reads the whole of `dialog.rule/operator` and
  `dialog.rule/source` beside the lookup, `region4` the regions of `derives`
  and `reads` too. The trial has no checks of what a peer wrote.

Run either with
`cargo test -p dialog-soak --lib first_load -- --nocapture`. `ENTITIES`,
`RULES` and `MACROS` are lists of sizes to run, separated by commas.

## The data

`Site::seed` of the Replication gate's join scenario, seed `DEFAULT_SEED`: the
cards in 8 commits by 5 members, 1000 or 8000 of them. Then one commit of 135
or 1500 ordinary rules no query asks for, each concluding a concept of two
fields from one of three. Then in 0.6 one commit of 30 or 300 rules about
syntax, each for a form of its own in five namespaces, with a chain of four
(`nest0/w` to `nest3/w`, side by side in the index) and two rules joined by a
relation of their author's (`check.deep`). Each load is on a replica of its own
that pulled the head and holds no block.

## The rows

`cards` is every card by its concept, `open` the open cards, which a rule
concludes, and `check…+` is a document check before one of them. After the
sizes: network, load, round trips, distinct blocks, KiB, modeled ms. `none`
fetches on demand alone, without reading ahead. The shaped networks read ahead.
`0.6-region*` ran with an earlier program, with no chain.

## What was learned

- The check alone: 4 trips as built, 3 with the copy. `region` stayed at 4: a
  plain scan of a region that spans several leaves reads them one after
  another. It says nothing against asking for the regions ahead with `Preload`,
  which was not tried.
- 0.5, as 0.6 does for ordinary rules, asks for the whole spans of
  `dialog.rule/conclusion`, `derives` and `source` with `Preload` at the first
  cold lookup (`durable_rule_entities` in `session.rs`). The query's own stream
  drives that queue beside its walk. A document check runs no such stream, so a
  request made in it needs something to drive it. That is read from the code
  and not measured.
- Pull request #1315 replaces that whole span by narrow requests, since
  replicating every rule was not acceptable to the maintainer. Reading the
  whole region ahead runs against it, and its bytes grow with the rules stored.
- Rules are stored under entities that are hashes, so their bodies do not lie
  together by namespace. The index entries do.
- Where the 9 to 21 trips of `open` go was not looked into. They are there
  without a check, so they are the query's own.
