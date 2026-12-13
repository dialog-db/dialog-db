p = 'design/views/differential-subscriptions.md'
s = open(p).read()

def rep(old, new):
    global s
    assert old in s, old[:120]
    s = s.replace(old, new, 1)

rep('''- a read of a concept fixes its value once `?e` is fixed when the
  concept is functional: it has one definition, and that definition's
  premises fix every field of its head from its subject by these same
  rules (`(concept (?item :grocery/item {:name ?name :done ?done})
  (?item :grocery/name ?name :grocery/done ?done))` over two
  cardinality-one claims). A concept with several definitions is their
  union, and fixes nothing unless it elects. **Proposed, for the
  maintainer:** without it every record concept, which the analyzed form
  reads `(:many {…})`, is identity, so toggling a grocery item would
  remove its row and add another, and the grocery view's root would be
  refused (below);
- a read whose relation is cardinality many, a starred claim
  `(:card/tag* text)` or one declared `:cardinality :many`, and a concept
  that is not functional and elects nothing, fixes nothing.''', '''- a read of a relation whose name has no star fixes its value once
  `?e` is fixed, a concept or a claim of a record as much as an
  attribute: by §3 (A1/A2) an unstarred relation elects one whole
  candidate per subject, however many definitions it has. The analyzed
  form reads a concept `(:many {…})` whatever its name, so the analyzer
  passes the shape which relations are unstarred. Toggling a grocery
  item is then a `set` of its row's `done`, since `:grocery/item` has
  no star (decided 2026-12-13, §6 of `design/notation-integration.md`;
  the earlier proposal of "functional concepts" by analysis of their
  definitions is dropped: no case was found that the star rule gets
  wrong);
- a read whose relation is starred, `(:card/tag* text)`, a concept
  `:todo/tag*`, fixes nothing: a starred relation is a collection, and
  its values are part of the identity.''')

rep('''The todo sidebar orders its layers through a collection: through a
positional relation once the agreed spelling can declare one, else the
keyed collection it stored before (`:sidebar/at {"r1000" layer}`),
restored; raise and lower write the entry's key.''', '''Both collections are one abstraction to the shape: an **entry** of a
collection introduces the row's entity, the entry's key (a name, or a
position) orders it, and a change of the key alone is a move. The
analyzed form already reads both as `(:entry X by: KIND key: ?k)`, so
the shape takes the entry's `key:` as its order whatever `KIND` is.

The todo sidebar orders its layers through the keyed collection, which
the notation spells today (`:sidebar/at {"r1000" layer}`); raise and
lower write the entry's key. A positional relation then replaces it in
stage 5, with a fixture that reorders through one and a test that two
replicas reordering concurrently converge to one order (the maintainer
asked that order lean on positional relations, since they converge).

**Proposed spelling of a positional relation in a claim.** A claim of a
keyed collection writes its key type where a record would be,
`(claim (:channel/log {text entity}))`. A positional relation is the
same with the key type `position`: `(claim (:sidebar/order {position
entity}))`, read `(cfg:sidebar :sidebar/order {?p ?layer})`, its key a
fractional position (`dialog_corpus::position`), and a new position
between two derived by the `dialog/position` formula that exists. It
adds one key type to a form that exists, and reads exactly as a keyed
collection reads, which is what the shape needs. Considered and not
proposed: a sequence type, `(:sidebar/order [entity])`, which reads as
a value that is a vector and so as one value a subject replaced whole,
not as entries that move one at a time; a `:positional true` option on
the claim, which says the same in more words and leaves the key's type
unwritten; and a keyword key `{:position entity}`, which reads as a
record with one field.''')
open(p, 'w').write(s)

p = 'design/notation-integration.md'
s = open(p).read()
old = '''| 2026-12-12 | A keyed repeat names its key and order as options after the row: `(... X key: ?k by: ?o)`, both optional (`differential-subscriptions.md` §1). |'''
assert old in s
s = s.replace(old, '''| 2026-12-12, overturned 2026-12-13 | A keyed repeat names its key and order as options after the row: `(... X key: ?k by: ?o)`, both optional (`differential-subscriptions.md` §1). Overturned by the maintainer: a repeat takes no `key:` or `by:`; identity is natural and order comes from a collection (§3.1 there). |''')
old = '''| 2026-12-12 | A repeat with no `key:` keeps its implicit identity (every variable it ranges over), and the analyzer warns when its row ranges over an entity and values read from it. |'''
assert old in s
s = s.replace(old, '''| 2026-12-12, overturned 2026-12-13 | A repeat with no `key:` keeps its implicit identity (every variable it ranges over), and the analyzer warns when its row ranges over an entity and values read from it. Overturned with `key:`: the warning goes. |''')
anchor = '\n### Release gates\n'
rows = '''| 2026-12-13 | What a read through a relation determines follows the star: an unstarred relation, a concept or a claim of a record as much as an attribute, holds one value a subject (it elects one whole candidate, §3 A1/A2), so its fields are determined by the subject and are not part of a row's identity; a starred one is a collection, and its values are. | Determine a concept by analysing its definitions ("one definition whose premises fix every head field"). | The language already says it: the star is what the author wrote for one or many. An analysis of definitions would make a row's identity change when a second definition is added. If a fixture's toggle reads as a remove and an add, the fixture reads a starred relation where it means an unstarred one. |
| 2026-12-13 | Order comes through one abstraction both keyed collections and positional relations satisfy: an entry introduces the row's entity, its key or position orders the row, and a change of it alone is a move. Milestone 1's sidebar orders through the keyed collection, which the notation spells today. Stage 5, on this branch, adds the agreed claim spelling for a positional relation (proposed in `differential-subscriptions.md` §3.1: `{position entity}`), a fixture that reorders through it, and a test that two replicas reordering concurrently converge to one order. | Order the sidebar by an integer rank, or wait for the positional spelling before milestone 1. | The maintainer asked that order lean on positional relations because they converge across replicas; the keyed collection carries milestone 1 meanwhile through the same mechanism. |
'''
assert anchor in s
i = s.index(anchor)
# insert rows at end of table (before the blank line preceding anchor)
s = s[:i].rstrip('\n') + '\n' + rows + s[i:]
open(p, 'w').write(s)
