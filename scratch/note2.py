p = 'design/views/differential-subscriptions.md'
s = open(p).read()

def rep(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)

rep('''- a **repeat** (`(... X key: ?k by: ?o)`, `key:` and `by:` both
  optional) is a collection of rows. Its rows are added, removed or
  updated by identity, and moved when their order value changes. It nests
  to any depth, and a level can hold several repeats side by side;''',
'''- a **repeat** (`(... X)`) is a collection of rows. Its rows are added,
  removed or updated by identity, natural and never written, and moved
  when the key of the entry that orders them changes (§3.1). It nests
  to any depth, and a level can hold several repeats side by side;''')

rep('''Boards hold lists. Lists hold cards. A card holds its checklist items, and
beside them its tags.

```clojure
(rule (?b :board/view {:name ?bn
                       :lists (... {:name ?ln
                                    :cards (... {:title ?ct
                                                 :items (... {:text ?it :done ?id} key: ?i by: ?it)
                                                 :tags  (... {:tag ?gt} key: ?g)}
                                                key: ?c by: ?ct)}
                                   key: ?l by: ?ln)})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?i :item/card ?c)  (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
```

`(... V key: ?l by: ?ln)` is a keyed repeat: `V` is the row, as in every
repeat today; `key:` names its identity and `by:` its order, both
optional. This one has four levels under the board: lists, cards, and
under each card two sibling repeats, items and tags.''',
'''Boards hold lists. Lists hold cards. A card holds its checklist items, in
a keyed collection of its own, and beside them its tags.

```clojure
(rule (?b :board/view {:name ?bn
                       :lists (... {:name ?ln
                                    :cards (... {:title ?ct
                                                 :items (... {:text ?it :done ?id})
                                                 :tags  (... {:tag ?gt})})})})
  (?b :board/name ?bn)
  (?l :list/board ?b) (?l :list/name ?ln)
  (?c :card/list ?l)  (?c :card/title ?ct)
  (?c :card/items {?k ?i}) (?i :item/text ?it) (?i :item/done ?id)
  (?g :tag/card ?c)   (?g :tag/text ?gt))
```

`(... V)` is a repeat: `V` is the row. Its rows are told apart by their
entity, `?l`, `?c`, `?i`, `?g`, which determines what each shows, and
the items stand in the order of their key `?k` in the card's collection;
the others in the order of their entities (§3.1). This one has four
levels under the board: lists, cards, and under each card two sibling
repeats, items and tags. A repeat's row written as a record alone,
`(... {:text ?it :done ?id})`, is read as the repeat's terms, so its
fields stand in the order of their names, `{:done … :text …}`.''')

rep('''1. The subject's variables are the root's. What a part's row shows, its
   `key:` and its `by:` are that part's; where a row shows what a row
   above it shows, the variable is the one above's, and where two rows
   beside each other show it, it is of both.
2. Any other variable is of the part whose shown variables it is fewest
   premises from, never going through a variable of another part. Where
   two parts on one line are as near, it is the inner one's; where parts
   beside each other are, it is of each. A variable no shown variable
   reaches is placed the same way from each part's key and the subject,
   and one nothing reaches is the root's.''',
'''1. The subject's variables are the root's. What a part's row shows is
   that part's; where a row shows what a row above it shows, the
   variable is the one above's, and where two rows beside each other
   show it, it is of both.
2. Any other variable is of the part whose shown variables it is fewest
   premises from, never going through a variable of another part. Where
   two parts on one line are as near, it is the outer one's: the outer
   row reads it once, and the inner rows take it fixed (so the chat page
   keeps its channel `?c` at the root, though the lines read it too).
   Where parts beside each other are as near, it is of each. One nothing
   reaches is the root's.''')

rep('''4. Each repeat reads a premise (`Unread` otherwise), and every variable a
   part shows, keys or orders by is bound on its line (`Unbound`
   otherwise). A repeat with no `key:` tells its rows apart by its own
   variables: what it shows first, then the other variables of its part
   in the order its premises name them, never a variable of a repeat
   inside it.''',
'''4. Each repeat reads a premise (`Unread` otherwise), and every variable a
   part shows is bound on its line (`Unbound` otherwise). A repeat tells
   its rows apart by its own variables that nothing above it determines
   (§3.1), never a variable of a repeat inside it, and orders them by the
   key of the entry that introduces them (`Ordered` where two would).''')

rep('''- Example (i) is kept, with its keys and with every `key:` and `by:`
  taken out: `?l` is two premises from what the root shows and one from
  `?ln`, so it is the lists'; `?c` is the cards'; `(?i :item/card ?c)`
  is read by the items, the innermost of `?i` and `?c`. Without keys the
  lists' rows are told apart by `?ln ?l` and the items' by `?id ?it ?i`,
  and two items and two tags of one card are two rows each, never their
  product (`tests/conformance.rs`,
  `it_keeps_a_structure_four_levels_deep_as_its_rule_means_it` and
  `it_keeps_a_structure_with_no_key_as_its_rule_means_it`).
- A repeat joined on a variable the root reads and does not show is
  kept: in `{:owner ?n :items (... {:text ?it} key: ?i)}` over `(?b
  :board/owner ?o) (?o :user/name ?n) (?i :item/owner ?o)`, `?o` is one
  premise from `?n` and two from `?it`, so it is the root's;''',
'''- Example (i) is kept: `?l` is two premises from what the root shows
  and one from `?ln`, so it is the lists'; `?c` is the cards';
  `(?c :card/items {?k ?i})` is read by the items, the innermost of `?i`
  and `?c`. The lists' rows are told apart by `?l` and the items' by
  `?i`, and two items and two tags of one card are two rows each, never
  their product (`tests/conformance.rs`,
  `it_keeps_a_structure_four_levels_deep_as_its_rule_means_it` and
  `it_keeps_a_structure_of_records_as_its_rule_means_it`).
- A repeat joined on a variable the root reads and does not show is
  kept: in `{:owner ?n :items (... {:text ?it})}` over `(?b
  :board/owner ?o) (?o :user/name ?n) (?i :item/owner ?o)`, `?o` is one
  premise from `?n` and two from `?it`, so it is the root's;''')

rep('''  reading the premises: `[:div [:ul (... [:li ?title] key: ?todo)] [:ol
  (... [:li ?title] key: ?todo)]]` (`tests/lists.rs`).''',
'''  reading the premises: `[:div [:ul (... [:li ?title])] [:ol
  (... [:li ?title])]]` (`tests/lists.rs`).''')
rep('''  `{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}` over `(?i''',
    '''  `{:items (... ?it) :tags (... ?gt)}` over `(?i''')

rep('''                   :items [{:text "2 L" :done false}]
                   :tags  [{:tag "shop"}]}]}]}
```''', '''                   :items [{:done false :text "2 L"}]
                   :tags  [{:tag "shop"}]}]}]}
```''')
rep('''(add [:lists (... l:todo) :cards (... c:1) :items (... i:1)] {:text "2 L" :done false} :after nil)''',
    '''(add [:lists (... l:todo) :cards (... c:1) :items (... i:1)] {:done false :text "2 L"} :after nil)''')
rep('''| `(assert (i:2 :item/card c:1 :item/text "eggs" :item/done false))` | `(add [:lists (... l:todo) :cards (... c:1) :items (... i:2)] {:text "eggs" :done false} :after i:1)` (`"2 L"` sorts before `"eggs"`) | one row at depth 3 |
| `(assert (i:1 :item/text "milk 2 L"))` | `(move [… :items (... i:1)] :after i:2)`, `(set [… :items (... i:1) :text] "milk 2 L")` | one row, same identity |''',
'''| `(assert (c:1 :card/items {"c" i:2}))` and its text and done | `(add [:lists (... l:todo) :cards (... c:1) :items (... i:2)] {:done false :text "eggs"} :after i:1)` (`i:1` is at `"b"`, before `"c"`) | one row at depth 3 |
| `i:1`'s entry moved from `"b"` to `"d"`, and its text set | `(move [… :items (... i:1)] :after i:2)`, `(set [… :items (... i:1) :text] "milk 2 L")` | one row, same identity |''')

rep('''                      [:span {:class "source"} ?label]]
                    key: ?todo by: ?title)]]))''',
'''                      [:span {:class "source"} ?label]])]]))''')
rep('''| rename so T sorts after U (`by: ?title`) | the `set`s, then `(move [4 2 (... T)] :after U)` |''',
    '''| rename T so its title sorts after U's | the `set`s alone: the todos stand in the order of their entities |''')

rep('''**Decided by the maintainer, 2026-12-13, overturning `key:` and `by:`.**
A repeat takes no `key:` and no `by:`. Every claim and concept is over
an entity, so a row has a natural identity and needs no key written; its
order comes from what the language already has, a keyed collection or a
positional relation, not from an option of the repeat (human.md,
2026-12-02: "Order of repeated parts: by key, always. An author who wants
their own order uses a keyed collection"). The `key:`/`by:` text below
and in §1, the worked examples and §4 is overturned and is ported to
this rule as stage 5 builds it; the no-key warning goes with `key:`.''',
'''**Decided by the maintainer, 2026-12-13, overturning `key:` and `by:`.**
A repeat takes no `key:` and no `by:`. Every claim and concept is over
an entity, so a row has a natural identity and needs no key written; its
order comes from what the language already has, a keyed collection or a
positional relation, not from an option of the repeat (human.md,
2026-12-02: "Order of repeated parts: by key, always. An author who wants
their own order uses a keyed collection"). Built: a repeat that writes
`key:` or `by:` is refused as `ShapeError::Malformed`, and the no-key
warning is gone with `key:`.''')

rep('''The smallest example is `{:open (count ?t) :items (... {…} key: ?t)}`. The''',
    '''The smallest example is `{:open (count ?t) :items (... {…})}`. The''')
rep('''  (?h = [:li ?l [:ul (... ?ch key: ?c)]]))''', '''  (?h = [:li ?l [:ul (... ?ch)]]))''')
rep('''| (ii) reorder by `by:` | the row whose order value changed | `set`s + 1 `move` |''',
    '''| an entry's key changed alone | the row whose key changed | 1 `move` |''')
rep('''- **A rule whose head holds the entry key evaluates its body once per
  entry.** Delivered for a keyed repeat `(... X key: ?k)`: the level's rows are
  per key.''',
'''- **A rule whose head holds the entry key evaluates its body once per
  entry.** Delivered for a repeat over a keyed collection, `(... X)` over
  `(?l :list/item {?k ?t})`: the level's rows are per entry.''')
rep('''   A change of order alone is a `Move`. The todo sidebar repeats
   `(... … key: ?layer by: ?rank)` and its stored `:sidebar/at` goes. The
   page's identity per layer comes from the rule. The analyzer warns on
   an implicit key over an entity and its values (§3.1), with a test.''',
'''   A change of order alone is a `Move`. The page's identity per layer
   comes from the rule. (Built with `key:`/`by:`, which stage 5 replaced
   by natural identity and the order of an entry, §3.1.)''')
rep('''   their subscriptions. Found on the way: a variable the root does not
   show, reached from the subject and from a repeat's shown variables
   at the same distance, is the repeat's (the innermost-on-a-tie rule),
   so a root hole read through it is `Unbound`; the chat page shows its
   channel, `:data-channel ?c`, to keep it the root's.''',
'''   their subscriptions. Built next: natural identity and the order of
   an entry (§3.1), `key:` and `by:` refused, the sidebar ordered by its
   keyed collection, and a variable as near the root as a repeat given
   to the root, so the chat page no longer shows its channel to keep it
   there.''')
open(p, 'w').write(s)
