p = 'CHANGELOG.md'
s = open(p).read()

def rep(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)

rep('''depth and side by side, `(rule (?b :board/view {:name ?bn :lists (...
{:name ?ln :cards (... … key: ?c by: ?ct)} key: ?l by: ?ln)}) …)`,
compiles to `Step::Shaped`, the static shape its value is kept by. Each
repeat is a level of the engine's leveled subscriptions, its rows told
apart by `key:` and ordered by `by:`, and `ValueHost` folds the edits a
`Mount` makes of its frames into the value the rule means. Before, such a
rule was refused.''',
'''depth and side by side, `(rule (?b :board/view {:name ?bn :lists (...
{:name ?ln :cards (... {:title ?ct})})}) …)`, compiles to
`Step::Shaped`, the static shape its value is kept by. Each repeat is a
level of the engine's leveled subscriptions, its rows told apart by
their natural identity and ordered by the entry that introduces them,
and `ValueHost` folds the edits a `Mount` makes of its frames into the
value the rule means. Before, such a rule was refused.''')

rep('''- A row is told apart by `key:` and ordered by `by:` apart from it. A
  change of a row's order is an `Edit::Move` of the same row, from and
  to its own path, followed by the `Edit::Set` of what changed in it; a
  row moved to another parent is one `Edit::Move`. A row a moved row
  carries with it whose order changed too is moved where its order now
  puts it. Rows tied in `by:` stand in the order of their keys.
- Breaking: `mount::Chain` has a new public field, `order`, the holes
  each level's rows are ordered by, empty for rows that stand in key
  order. A struct literal of `Chain` outside the notation names it.
- A repeat with no `key:` whose rows range over an entity and a value
  read of it is warned of: a change of the value replaces the row. Write
  `key: ?entity` to keep it.''',
'''- A repeat writes no key and no order, `(... {:title ?ct})`. A row is
  told apart by its natural identity: the variables of its repeat that
  nothing above it and no read of one value determines. A read of one
  value is a read of an attribute of cardinality one, or of a relation
  whose name has no star, a concept or a claim of a record as much as an
  attribute; a starred relation is a collection, and its values tell
  rows apart. So over `(?t :todo/title ?title)` a row is `?t`, and a
  rename is an `Edit::Set` in place.
- A row introduced by the entry of a keyed collection, `(?l :list/item
  {?k ?t})`, stands in the order of the entry's key `?k`, and a change of
  the key alone is an `Edit::Move` of the same row and nothing else.
  Other rows stand in the order of their identity, their entity first. A
  row a moved row carries with it whose order changed too is moved where
  its order now puts it; a row moved to another parent is one
  `Edit::Move`. Rows two entries would order are refused as
  `ShapeError::Ordered`.
- A repeat that writes `key:` or `by:` after its row is refused as
  `ShapeError::Malformed`. Order a repeat by keeping its rows in a keyed
  collection, as the layered todo sidebar keeps its layers in
  `:sidebar/at {text entity}`.
- A value one of each subject that shows a value its subject does not
  determine, a starred relation's outside any repeat, is refused at check
  as `ShapeError::Undetermined`: it would hold several values for one
  subject. Show it in a repeat.
- Breaking: `mount::Chain` has a new public field, `order`, the holes
  each level's rows are ordered by, empty for rows that stand in the
  order of their identity. A struct literal of `Chain` outside the
  notation names it. `Part` has `order` and `identity`.
- `phase::compile` knows of no relation, so a shape's read of a concept
  holds many values there; `phase::compile_declared` compiles over the
  claims a `Relations` declares.''')

rep('''- Each variable of a shape's premises is of the part whose shown
  variables it is nearest, and a premise is read by the innermost part
  of its variables (`design/views/differential-subscriptions.md`, "How
  premises are given out"). A repeat needs no `key:` to nest: with none,
  its rows are told apart by its own variables, never a repeat's inside
  it. A repeat may join on a variable a row above it reads and does not
  show. Two repeats beside each other over the same rows each read the
  premises.
- A shape whose premises cannot be given out among its repeats is
  refused: a repeat no premise reads (`Unread`), a premise that joins
  the rows of two repeats beside each other (`Crossed`), a `key:` or
  `by:` that names no variable (`Malformed`), and a variable a row shows,
  keys or orders by that no premise of it or above it binds (`Unbound`).''',
'''- Each variable of a shape's premises is of the part whose shown
  variables it is nearest, the outer where a part and a repeat inside it
  are as near, and a premise is read by the innermost part of its
  variables (`design/views/differential-subscriptions.md`, "How premises
  are given out"). A repeat's rows are told apart by its own variables,
  never a repeat's inside it. A repeat may join on a variable a row above
  it reads and does not show. Two repeats beside each other over the
  same rows each read the premises.
- A shape whose premises cannot be given out among its repeats is
  refused: a repeat no premise reads (`Unread`), a premise that joins
  the rows of two repeats beside each other (`Crossed`), and a variable
  a row shows that no premise of it or above it binds (`Unbound`).''')

rep('''  ?line by: ?k)`, is refused: write the repeat in a view, `(... ?line
  key: ?m by: ?k)`.''', '''  ?line by: ?k)`, is refused: write the repeat in a view, `(... ?line)`
  over the keyed collection the lines stand in.''')
open(p, 'w').write(s)
