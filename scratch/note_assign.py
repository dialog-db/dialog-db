p = "design/views/differential-subscriptions.md"
s = open(p).read()
start = s.index("**How premises are given out among repeats")
end = s.index("The select `(select (b:1 :board/view ?v))` returns")
s = s[:start] + '''**How premises are given out among repeats (built, `view/shape.rs`
`assign`).** First each variable is given a part, then each premise.

1. The subject's variables are the root's. What a part's row shows, its
   `key:` and its `by:` are that part's; where a row shows what a row
   above it shows, the variable is the one above's, and where two rows
   beside each other show it, it is of both.
2. Any other variable is of the part whose shown variables it is fewest
   premises from, never going through a variable of another part. Where
   two parts on one line are as near, it is the inner one's; where parts
   beside each other are, it is of each. A variable no shown variable
   reaches is placed the same way from each part's key and the subject,
   and one nothing reaches is the root's.
3. A premise is read by the innermost part of its variables, and so
   stands in that part's level query and every level below it. Where its
   variables are of several parts beside each other it is read by each,
   unless two of its variables are each of one of those parts alone: then
   it joins two repeats' rows, and is refused as `ShapeError::Crossed`.
4. Each repeat reads a premise (`Unread` otherwise), and every variable a
   part shows, keys or orders by is bound on its line (`Unbound`
   otherwise). A repeat with no `key:` tells its rows apart by its own
   variables: what it shows first, then the other variables of its part
   in the order its premises name them, never a variable of a repeat
   inside it.

Examples, each a test:

- Example (i) is kept, with its keys and with every `key:` and `by:`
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
  premise from `?n` and two from `?it`, so it is the root's;
  `(?b :board/owner ?o)` stays at the root, and a board whose owner has
  no item has the value `{:owner "Ann" :items []}`
  (`it_keeps_a_repeat_joined_on_a_variable_the_root_reads`).
- Two repeats beside each other over the same rows are kept, each
  reading the premises: `[:div [:ul (... [:li ?title] key: ?todo)] [:ol
  (... [:li ?title] key: ?todo)]]` (`tests/lists.rs`).
- A premise that joins two repeats beside each other is refused:
  `{:items (... ?it key: ?i) :tags (... ?gt key: ?g)}` over `(?i
  :item/tag ?g)`, whose `?i` is the items' alone and `?g` the tags'
  alone, is `Crossed`. Each repeat holds its own rows, so what joins them
  is read inside one of them (`it_refuses_a_premise_that_joins_two_repeats_beside_each_other`).
  The maintainer's sibling requirement, "many lists containing many items
  containing many items", nests repeats and puts repeats beside each
  other over their own rows; it needs no such join.

'''+ s[end:]
open(p, "w").write(s)
print("ok")
