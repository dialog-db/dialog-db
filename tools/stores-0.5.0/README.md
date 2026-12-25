# Stores written by 0.5.0, and what they answer there (#1666)

Written by a build of v0.5.0 (875cc7f15). Each case has a replica and a
branch of its own in a filesystem space, and `answers.json` records what
every query answered after every commit.

| archive | cases | what they are |
| --- | --- | --- |
| `hand.tar.xz` | 165 | one rule per construct, declared in `cases.py` |
| `bodies.tar.xz` | 235 | every rule body 0.5.0's own library tests compile, over made-up facts |
| `tonk.tar.xz` | 2 | tonk's library of a space and of a profile (tonk 1d7b904), over made-up facts |

0.5.0 itself refuses 8 more: 7 deductive rules with `reduce`, which it
does not admit, and one body whose commit fails on two members of a keyed
collection.

`answers.json`, by case: `rules` (entity and body bytes in hex), `steps`
(the commits), `ask` (the queries), `pushed` (how many steps the stored
branch holds; a reader replays the rest), `answers[step][query]`, and
`unstable` (queries whose answer differs between two captures, because it
holds a revision or a tree node; do not compare them). `two-bodies-*` pin a
defect of 0.5.0, which answers from the wrong one of two bodies under one
entity: they are not a standard to meet.

## Running

`zz_capture.rs` goes into `rust/dialog-remote-fs/tests/` of v0.5.0 and runs
with `CASES=<cases.json> OUT=<new directory>`. `zz_replay.rs` goes into the
same place in the checkout to test and runs with `STORES=<a copy of an
unpacked archive>`, and `ONLY=<part of a name>` for some cases. Both need
`dialog-query` as a dev-dependency there. The replay pulls each branch, runs
`upgrade_rules` and prints every answer that differs. It writes into
`STORES`. The space's key is a constant in both programs and is not in the
archives.

## At 020e69be4, with today's `upgrade_rules`

152 of 165, 205 of 235 and 0 of 2 cases answer as before.

- **The upgrade fires inductive rules again, over facts already stored.**
  `induce-then-edited`: a rule wrote a label, a person then changed it to
  "Edited", and the upgrade writes the rule's value back. In `tonk-profile`
  `xyz.tonk.notebook.block/source` has 14 rows before the upgrade and 11
  after. The commands that fire there were stored by the made-up data, where
  tonk dispatches them, so its real stores hold fewer such facts.
- **A keyed collection read under a written pick is not rewritten.**
  `is_attribute` in `migration.rs` takes `the` as text or a list, and a
  collection's is a map, so `pick: all:` stays and the body is reported as
  undecodable: `keyed-*`, `induce-keyed`, `induce-position`, two harvested
  bodies. tonk's keyed rules write no pick and are read.
- **An untyped variable concluding a typed field.** 0.5.0 answered a value
  of any type there; now only values of the field's type. Most of the
  harvested bodies that differ.
- A chain of relations is reported as unmapped, as documented.
- `layer-at-least-control` and `layer-less-than-control` compare a layer
  with `control:`, which is renamed `channel:`. Not looked into.
- Rows in a `session:` layer in the tonk set are never pushed, so a replay
  misses them until its own commits write them. That is the capture, not
  the upgrade.
- Some inductive bodies that count in the commit that writes their input
  settle on another number. Not looked into.
