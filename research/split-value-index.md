# Split value index

Status: Exploring. The [journal](split-value-index/journal.md) says where
the research stands; the [evaluation](split-value-index/evaluation.md)
lists the axes. See the [research index](README.md) for what the
statuses mean.

## Idea

Dialog keeps every claim three times in one search tree, under
tag-prefixed keys (`rust/dialog-corpus/src/key/varkey.rs`):

| order | tag | key |
|---|---|---|
| EAV | 0 | entity ‖ attribute ‖ type ‖ value |
| AEV | 1 | attribute ‖ entity ‖ type ‖ value |
| VAE | 2 | type ‖ value ‖ attribute ‖ entity |

A selector that bounds the value (an exact value, a string prefix, a
range) and names no entity reads the VAE order (`selector_range`,
`rust/dialog-corpus/src/tree.rs`). The attribute comes after the value
in that key, so a range over one attribute's values (`post/created`
between two timestamps, `person/name` starting with "Al") reads the
entries of every attribute of the same value type whose values fall in
the range, and drops the other attributes' entries one by one
(`match_selector_and_key_ref`). The scan is a plain range stream: there
is no skip from one attribute's run to the next value.

The split keeps three entries per claim, and makes the third order
depend on the value's type:

- an entity-valued claim stays value-first (tag 2, type ‖ value ‖
  attribute ‖ entity), so a backlink ("what points at X, under any
  attribute") keeps its index;
- a scalar-valued claim (text, number, boolean, bytes, symbol, record,
  composite) is keyed attribute-first instead (a new tag 7, attribute ‖
  type ‖ value ‖ entity), so a range, a prefix or an exact value of one
  attribute is one contiguous key range.

This is roughly Datomic's arrangement (AVET for scalars, VAET for
references). What it gives up: looking up a scalar value, or a range of
scalar values, without naming the attribute. That becomes a scan of
every scalar claim.

## Question

Does a per-attribute value range on main cost in proportion to the
number of attributes that share its value type and overlap its range, and
does the split order remove that cost without costing backlinks, writes
or the existing workloads?

## Hypothesis

Yes. On main, a narrow range on one of K overlapping attributes reads
about K times the leaves and does K times the per-entry work it needs;
under the split it reads what the range holds plus the path to it, the
same at every K. Backlinks read the same tag-2 entries as before. A
commit writes the same number of entries, so its cost moves only with
how the new keys compress in a leaf.

## Measured against

`main` as it is (the commit this research is on), and the variant as a
setting of the same build: the manifest field `value_order` (critical
code `0x07`), set for a fresh tree from `DIALOG_TREE_VALUE_ORDER` the way
`DIALOG_TREE_VALUE_ENCODING` sets `value_encoding`. Unset, every tree is
written and read as main writes and reads it; a tree carries the field
it was written under, so an existing tree is never read under the other
layout.

Main as it is answers a string prefix on a named attribute wrongly (it
misses values; the journal's second entry). Both variants are measured
with the fix to that, so the prefix axis compares costs of the same
answer.

The workload parameter is **K**: the number of attributes that share the
value type and whose values overlap the queried range.

## Success

- For a narrow value range and for a string prefix on one attribute, the
  variant's blocks read and instructions at K = 16 are within 1.5× of
  its own at K = 1, while main's at K = 16 are at least 3× its own at
  K = 1.
- Backlink lookups (value = an entity; attribute unbound, and attribute
  bound) within 1% of main on blocks read and instructions.
- Commit cost (blocks written, bytes written, instructions) within 2% of
  main.
- No existing `dialog-perf` scenario regresses beyond that gate's own
  tolerance.

## Failure

- Main at K = 16 costs under 2× its K = 1: the problem is not real at a
  realistic K.
- Or the variant costs more than 5% on commit blocks or bytes written.
- Or it regresses a gated scenario.

## The middle

Between those bars, the maintainer judges, on the ratio of the range
scan's gain to the migration's cost: this is a breaking change to the key
layout (what a replica stores and syncs), so every existing tree would
have to be rewritten to get it.
