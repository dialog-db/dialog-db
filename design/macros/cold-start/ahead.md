# Fewer round trips for stored rules, with nothing stored differently

2026-12-25. Asked for by the maintainer: improve the cold start of stored rules
if it takes little complexity, since a change of what is stored could ride the
migration of 0.6, and otherwise leave it. What came out needs no such change.

## What was wasted

A cold lookup of an ordinary rule asks ahead for the whole region of
`dialog.rule/source`. That request names an attribute, so it fetches the index
by attribute. The body was then read by entity and attribute, which reads the
index by entity: other blocks, which nobody had asked for, and one round trip
more. What was fetched ahead of the bodies was not used.

A document check asked for nothing ahead. It read the index of operators, and
then the bodies the index names.

## What changed

- A rule's body is read from the index by attribute
  (`stored_source_selector`). The entity is given as a prefix, which is what
  makes a selector read that index, and a reader drops a fact of an entity whose
  name only begins as the rule's. This starts once a read on the branch asked for
  that region and something took the request (`RuleCache::bodies_of`). Before
  that, and where requests are refused, a body is read by entity as it was.
- Such a read also asks for the block its rule lies in by entity, and does not
  wait for it (`stored_sources`). See "The block by entity".
- The first lookup of rules about syntax asks for all definitions
  (`dialog.rule/source` of `deduce:…`) beside the index, where they lie in four
  blocks or fewer (`Select::read_few`). Where the index nodes show more, it asks
  for none of their leaves.

## Measured

The data and rows of `README.md`, before and after, on this branch's base. 128
loads: 1000 and 8000 cards, 135 and 1500 ordinary rules, 30 and 300 rules about
syntax; on demand alone, and with reading ahead at 100 Mbps, 30 ms of latency
and 50 ms to authorize. (Loads at 20 Mbps ran only with a first version.)

94 loads take fewer trips, 34 the same and none more. The bytes of all of them
are 699,022 KiB before and 701,113 after. Trips with reading ahead:

| | Before | After |
|---|---|---|
| Every card, by its concept | 5 to 6 | 5 to 6 |
| Open cards, which a rule concludes | 8 to 19 | 7 to 18 |
| A check of one macro alone | 4 | 3 |
| Every card, after that check | 6 to 7 | 5 to 6 |
| Open cards, after that check | 8 to 20 | 7 to 19 |
| Every card, after a chain of four macros | 6 to 9 | 5 to 7 |
| Open cards, after a chain of four macros | 8 to 22 | 7 to 20 |

A check alone fetches 6 to 8 blocks where it fetched 5, 33 to 306 KiB more. A
page read after it needs those anyway, so a check and a page together fetch no
more than before. See "On a slow network".

Chains of ordinary rules, which those loads do not have, are in `chains.txt`: a
chain of five rules read on a fresh replica, and the commit of a rule that reads
its end. Mean trips where requests are taken, over 16 names of the chain:

| Rules held | 60 | 300 | 2000 |
|---|---|---|---|
| The read, before | 2.6 | 4.8 | 7.8 |
| The read, after | 2.2 | 3.3 | 4.3 |
| The commit, before | 4.2 | 6.3 | 9.6 |
| The commit, after | 4.2 | 6.1 | 9.9 |

Runs differ by up to two trips from one another, since the keys of the peers do.
The first read after that commit takes the same on average, one trip more or
fewer in some.

A version before this one read every body by attribute, also where nothing had
asked for that region. A commit of a rule beside 300 others then took 6.9 trips
in place of 6.1, a read on demand 6.2 in place of 5.6, and
`it_fetches_only_what_a_written_rule_can_reach` failed.

A first version asked for every rule body and not for definitions alone. With
1500 ordinary rules it gave up on the count, and 24 of 192 loads took one or two
trips more. That is why the request names `deduce:`. Once ordinary rules are
stored as definitions too (#1630), the two regions are one. Then a space of 1500
rules has more than four blocks of them and a check there reads as it does today
without the request: `BODY_BLOCKS` is the number to look at again.

## On a slow network

A trip saved is worth less where bytes are slow. The same 128 loads, timed on the
commit before this change and on the one with it (`slow.txt`), over a link that
transfers share: 1.6 Mbps with 300 ms a trip, and 20 Mbps with 200 ms.

| | Loads | Slower | Same | Faster | Mean change |
|---|---|---|---|---|---|
| Pages, most after a check, 1.6 Mbps | 56 | 0 | 9 | 47 | 0.55 s less |
| The same, 20 Mbps | 56 | 2 | 8 | 46 | 0.24 s less |
| A check with no page after it, 1.6 Mbps | 8 | 6 | 0 | 2 | 0.51 s more |
| The same, 20 Mbps | 8 | 0 | 0 | 8 | 0.14 s less |

The two slower pages take 15 and 54 ms more with the same trips and bytes, less
than one row differs between runs.

A check waits for every block of definitions it asks for beside the index, also
those it turns out not to use. At 1.6 Mbps that costs 0.4 to 1.3 s where the
blocks are 140 KiB or more (3.35 s in place of 2.08 at worst among 1000 cards),
and a trip saves 0.3 s. A page read after the check finds them there, so the two
together are done sooner.

Tried for the check, at 1000 cards. Its time at 1.6 Mbps beside 135 rules and 300
macros, and that of the open cards after a check of a chain of four macros:

| | The check | The chain, then the page |
|---|---|---|
| Before this change | 2.08 s | 14.53 s |
| As it is: four blocks, waited for | 3.35 s | 12.54 s |
| Four blocks, not waited for | 3.35 s | 12.54 s |
| Two blocks | 2.37 s | 13.44 s |
| Nothing asked for ahead | 2.37 s | 13.44 s |

Not waiting gains nothing: the block a check does need shares the link with the
others. A limit in bytes would need the sizes of blocks, which an index node does
not hold. With 30 macros, a limit of two blocks changes nothing.

## The block by entity

The first version of this change read rule bodies by attribute and nothing else.
`it_fetches_for_judging_what_the_recursion_reads` (#1482) then failed: a cold
read of `n/count`, by a rule that also reads `n/more`, made three fetches alone
in a row in place of two. The rule's body and the facts of `n/more` lie in one
block of the index by entity. The read of the body used to bring it. Without
that, the facts waited for it later.

So a query that takes a body by attribute asks for that block too
(`Likelihood::Needed`: the request ends with the evaluation that made it). Where
the region asked for ahead has arrived, the body is at hand, and the read goes
on while the block arrives. The test passes unchanged.
`it_asks_for_the_block_of_a_rule_beside_its_body` holds it on fixed keys: the
same blocks in four trips, five without the request.

The block is a guess, so nothing is asked where the fetch budget is zero. The
check of a commit does not ask, nor does a read made to explain a rule. A query
that ends before the block has arrived drops the request, and a later one asks
again.

It asks only where the read is of one line. A request is walked down every line
of a stack, and a read of a chain in a stack of three layers then took 120
requests in place of 104, which the Replication gate refused.

Asking for all blocks of `rule:` beside the first look, where they are few, was
tried too. It saved one trip more in some reads, and doubled the requests of
reads that no rule answers (12 to 24). The gate refused that as well.

## A commit that waits once more

Found by the review of #1792. A commit of a rule writes into the index by entity
and into the one by attribute. Reads of bodies by entity brought some blocks of
the first by accident. A replica of 135 rules checks a document and reads, takes
a peer's commit, and commits a rule. Of 30 such commits 25 take the same trips,
4 one more, 1 two more and none fewer: 2.67 on average, 2.47 before. The
reads before that commit take 2.9 trips where they took 3.9, and the check of a
nested macro none where it took one. Asking for the block above changes little
here (2.70 without it).

Two designs that read every body by entity, as before, were tried on the first
version:

| | Trips of the reads | Commits, of 46 | Bytes of the 128 loads |
|---|---|---|---|
| Ask ahead by entity in place of by attribute | as here, or one more | 35 take one more | not measured |
| Ask ahead for both | as here | 1 takes one more, 4 one fewer | 10% more |

Asking for both costs up to 2.3 MB a load beside 1500 rules, where such a load on
broadband then takes longer than before any change (1229 ms, and 1207).

## What a new layout could still save

`bounds.txt` gives a replica the root, or every rule and its indexes, before the
count starts. With every rule there for nothing, open cards take 3 trips beside
135 rules at 1000 cards, 4 beside 1500, and 14 at 8000 cards. The way to the
root's children is 2 more in this data. So any layout of the rules, a partition
of their own fetched beside the root included, ends at 5, 6 and 16, where this
change is at 7, 8 and 17. That is one or two trips, for a second tree to
publish, merge and garbage collect.

Larger nodes: a fanout of 512 in place of 256 saved one trip in this data, and so
did 32. Both only because the tree happened to have a level less: at 256 its
root has 152 bytes and routes everything read here to one child.

So nothing here has to be decided before the migration.

## Run it

`git apply design/macros/cold-start/ahead/probe.patch`, then
`cargo test -p dialog-soak --lib cold_probe -- --nocapture` with `ENTITIES`,
`RULES`, `MACROS` and `NETS` as in `README.md`. `FREE=root` and `FREE=rules`
give the bounds, `NETS=3g,mobile` are the networks of `slow.txt`, and `TRACE=1`
prints each block fetched with its place in the chain.

`chains.patch` prints a `COST` line per number of rules from
`it_fetches_only_what_a_written_rule_can_reach` when `SEED` names the chain.
`AHEAD=1` takes requests, and `MUT=entity` reads bodies as before.
