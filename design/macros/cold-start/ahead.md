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
  name only begins as the rule's.
- The first lookup of rules about syntax asks for all definitions
  (`dialog.rule/source` of `deduce:…`) beside the index, where they lie in four
  blocks or fewer (`Select::read_few`). Where the index nodes show more, it asks
  for none of their leaves.

## Measured

The data and rows of `README.md`, before and after, on this branch's base. 104
loads: 1000 and 8000 cards, 135 and 1500 ordinary rules, 30 and 300 rules about
syntax; on demand alone, and with reading ahead at 100 Mbps, 30 ms of latency
and 50 ms to authorize. (The 24 loads at 20 Mbps ran only with a first version.)

79 loads take fewer trips, 25 the same and none more. The bytes of all of them
are 476,255 KiB before and 475,827 after. Trips with reading ahead:

| | Before | After |
|---|---|---|
| Every card, by its concept | 5 to 6 | 5 to 6 |
| Open cards, which a rule concludes | 8 to 19 | 7 to 18 |
| A check of one macro alone | 4 | 3 |
| Every card, after that check | 6 to 7 | 5 to 6 |
| Open cards, after that check | 8 to 20 | 7 to 19 |
| Every card, after a chain of four macros | 6 to 9 | 5 to 7 |
| Open cards, after a chain of four macros | 8 to 22 | 7 to 20 |

A check alone fetches 7 blocks where it fetched 5, 28 to 173 KiB more. After it
the queries need most of those anyway.

A first version asked for every rule body and not for definitions alone. With
1500 ordinary rules it gave up on the count, and 24 of 192 loads took one or two
trips more. That is why the request names `deduce:`. Once ordinary rules are
stored as definitions too (#1630), the two regions are one. Then a space of 1500
rules has more than four blocks of them and a check there reads as it does today
without the request: `BODY_BLOCKS` is the number to look at again.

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
give the bounds, `TRACE=1` prints each block fetched with its place in the chain.
