# A concept and a query are two ways to name a group of attributes

Phase: **Describing.** Opened 2026-12-04 from the maintainer's second
thoughts while reading [stored definitions](stored-definitions.md). No
problem statement yet and nothing decided. Until this topic chooses a
direction, stored definitions does not build piece 2: what is stored
depends on which forms exist.

Working material: [journal](relations/journal.md),
[the sketches as given](relations/sketches.md).

## Description

What is the case, and what was said, without saying what the problem is.

- The notation has `concept` (attribute lines grouped under a name with
  labels, read and written through that name), `query` (a head and
  conditions, read only, may count and collect), `rule` (derives or
  writes a concept), and views, which are queries.
- A concept's line declares its attribute: type, cardinality, layer.
  Two concepts that mention one attribute each declare it.
- A concept cannot count or aggregate, since it is read and written
  through one name; queries were added for that.
- Irakli, 2026-12-04: "It's just another abstraction to keep in mind. I
  liked concepts before we added queries, but it became clear that we
  can't have a concept for something that counts or aggregates because
  that is unidirectional. So we ended up adding queries, which on
  surface become confusing because it was not obvious how concepts and
  queries were different."
- Irakli, of Tonk's YAML notation: "there also has being many cases
  where it felt like I had to define partial concepts and it's just not
  fun". He has not used the Lisp notation in a product.
- Optional fields were hard to place on a concept. He now reads optional
  as something a read says, not something a declaration says.
- He proposes: attributes declared once and named (`claim`), every
  relation a subject and a value, queries as the only grouping, and
  `deduce` and `assert` whose heads are lists of facts. Two spellings
  were sketched; the second writes a relation as
  `(?entity :name ?value …)`.
- The stored-definitions design spends three of its five open decisions
  on things only concepts have: label order, a concept's identity
  against the engine's concept entity, and skipping a rule whose concept
  was retracted.

## Problem

Not stated yet. Candidates, each a hypothesis in the journal.

## Approach

Not chosen.
