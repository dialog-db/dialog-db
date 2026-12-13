import re
p = "CHANGELOG.md"
s = open(p).read()

# 1. Rewrite the view-plans entry's opening paragraph.
old_open = s[s.index("An analyzer built `with_view_plans()` lowers"):s.index("A handler in its markup is keyed as HTML spells events")]
new_open = """A `view` whose markup repeats, `(view (?s :todo/list {:html ?h}) …
(?h = MARKUP))`, is sugar for a rule whose head holds the markup:
`(rule (?s :todo/list {:html MARKUP}) …)`, kept as a shape (see the
entry above). A `select` of it compiles to `Step::Subscribed`, and
`Subscription::leveled`, `view::Places::shaped` and `HtmlMount` keep
it: a change to the data gives the ops of what changed, a `Set`, a
`Create` and `Place` of a new row, a `Move` of a row whose order
changed, a `Remove`, and never the page drawn again. A view whose
markup places another such view's is a call: the callee's markup and
premises are put in where it stands. A view with no repeat is a value
as before.

"""
s = s.replace(old_open, new_open)

old_bul = """- Opt in with `Analyzer::with_view_plans()`, and watch the plan with
  `Live::watch(plan.clone(), plan.given.clone())`. Without it nothing
  changes.
"""
new_bul = """- Breaking: `Analyzer::with_view_plans()` is gone, and with it the
  lowering of a view to a plan: a select of a view no longer compiles
  to `Step::View`. A
  view whose markup repeats is a shape for every analyzer: no rule of
  it is stored, staging it says `Did::Shaped`, and its select is
  `Step::Subscribed`. Keep it with `Subscription::leveled` and draw it
  with `Places::shaped(&shaped, &policies)`.
- Breaking: the `:dialog.view/rows` fold a repeating view expanded to,
  and the `syntax/repeat` formula, are gone; the prelude's `view` rule
  calls `syntax/view`, which puts the markup in the rule's head.
- A handler names a command a document declares: a send of any other
  is refused where the view is defined, after every claim is read.
"""
assert old_bul in s
s = s.replace(old_bul, new_bul)

old_tail = """- On the value path, a view's markup read as a value, a handler that
  reads its event or gives options binds nothing, and nothing says so.
  Read such a view through its plan.
- Limits: one repeat per view, a head of `{:html ?h}` alone, and no
  call that only filters.
- What a replica stores and syncs is unchanged.
"""
new_tail = """- `HtmlMount` stands a repeat's rows in the order the mount places them
  (`Place`'s `after`), and a `Move` stands the row and the lists in it
  again where it goes.
- Limits: a view that reads two repeats side by side over shared
  premises is refused as crossed, and a call that only filters is
  refused as unsupported.
- Breaking for what a replica stores: a repeating view's rules are no
  longer stored (see Compatibility and migration).
"""
assert old_tail in s
s = s.replace(old_tail, new_tail)

old_why = """focus and caret in what a person is typing into; and a handler could
not read what was typed. The maintainer decided the inline form on
2026-12-02.
"""
new_why = old_why + """A view is sugar for a rule so that one path, the shape, keeps every
value that repeats, and a view gains nothing a rule lacks.

#### Compatibility and migration

- A document an older release installed holds, for a view whose markup
  repeats, its rules and the `:dialog.view/rows` facts of its fold.
  This release neither reads nor rewrites them: the view is kept from
  its source as a shape. Install the document again with this release;
  the old rules stay in the branch unread. An older release cannot read
  a view this release keeps, because nothing of it is stored. An
  embedder has nothing to run.
"""
assert old_why in s
s = s.replace(old_why, new_why)

# 2. Stage 4 bullets in the shape entry.
old_shape = """  `key:` or `by:` that names no variable, a root hole no premise binds.
"""
new_shape = old_shape + """- A shape whose subject is a variable read only inside a repeat is
  refused as `ShapeError::Unrooted`: its value would be one of each
  row's subject.
- A shape whose head's subject is a constant, `(rule (app:1 :app/page
  {:html …}) …)`, is kept and selected for that subject alone.
- A callee's variables put in a caller are renamed to names no author
  writes (`?title[call1]`), so a caller's `?title-call1` stays its own.
- `view::Places::shaped` gives the places of a shaped `{:html …}`
  value, so `HtmlMount` keeps it.
"""
assert old_shape in s
s = s.replace(old_shape, new_shape, 1)

old_why2 = """values. This is the first stage of the general design that replaces the
view-specific plans.
"""
new_why2 = """values. The view-specific plans are gone: a view is a shape too.
"""
assert old_why2 in s
s = s.replace(old_why2, new_why2)

