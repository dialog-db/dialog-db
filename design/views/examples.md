# Worked examples: views

Each example uses the proposed approach (see [direction](direction.md)):
- The engine reports each subject's folded record when it changes.
- The mount layer holds the ordered keys per repetition and emits edits
  addressed by key path.

The edits are `set(path, hole, value)`, `insert(path, after, record)`,
`remove(path)` and `move(path → path, after)`. A key path is written
`/notebook:home/card:c1`. In a key path, `after` names the sibling the
row follows, or `^` for first. Rows are ordered by key unless the
template orders them otherwise. Which ordering applies is open
question 2.

## (a) A to-do with two authors

```
template:  [:li ?title [:span ?name]]      ; ?name: many (todo/author)
facts:     t1 title "Buy milk"; t1 author "Ann"; t1 author "Bo"
```

`?name` is many, and its only hole's host is `span`, so `span` repeats
per name. `li` repeats per subject.

```
first:   insert(/t1, ^, {title "Buy milk"})
         insert(/t1/name:Ann, ^, {})
         insert(/t1/name:Bo, name:Ann, {})
renders: <li>Buy milk<span>Ann</span><span>Bo</span></li>
change:  retract t1 author "Bo"   →  remove(/t1/name:Bo)
```

Today's output, one `span` showing one author chosen by row order, goes.

## (b) `data-for={name}` on the parent

```
template:  [:li {:data-for ?name} ?title [:span ?name]]
```

The holes of `?name` are hosted by `li` (the attribute) and by `span`.
Their lowest common ancestor is `li`, so `li` repeats per (subject,
name): two `li`s, each with one `span`.

```
first:   insert(/t1/name:Ann, ^, {title "Buy milk", name "Ann"})
         insert(/t1/name:Bo, name:Ann, {title "Buy milk", name "Bo"})
change:  retitle t1 "Buy oat milk"
      →  set(/t1/name:Ann, title, "Buy oat milk")
         set(/t1/name:Bo, title, "Buy oat milk")
```

## (c) One entity shown under two parents

```
template:  [:section ?name [:ul [:li ?title]]]   ; per notebook, cards: many
facts:     c1 in notebook home; c1 in notebook work
```

```
first:   insert(/home, ^, {name "Home"})  insert(/home/card:c1, ^, {title …})
         insert(/work, home, {name "Work"})  insert(/work/card:c1, ^, {title …})
```

Two rows have the same key `card:c1` under different paths. They are
two nodes, and nothing conflicts, because a row is addressed by its
path, not by its entity.

## (d) A block moved between notebooks

```
facts before:  c1 in home (with tags a, b)
```

**In one commit** (retract c1 in home, assert c1 in work):
```
move(/home/card:c1 → /work/card:c1, ^)
```
The applier keeps the `li` and its tag children. Nothing under the row
is resent, because the record under key `c1` is unchanged.

**In two commits** (retract, poll, assert, poll):
```
poll 1:  remove(/home/card:c1)
poll 2:  insert(/work/card:c1, ^, {title …, tags [a b]})
```
The node is rebuilt. The mount layer forgets a row once it is removed.
Whether an applier may keep a removed node until the next poll, as
dominion's stash does, is open question 3.

When `c1` was under both notebooks and leaves `home` for `third`, the
one key `card:c1` leaves one path and arrives at another. Whether that
is a move, given that `/work/card:c1` stays, is open question 4.

## (e) A retitle of a shared entity

Data as in (c). Retitle c1:
```
set(/home/card:c1, title, "New")
set(/work/card:c1, title, "New")
```
The engine reports the two notebook records changed. The mount layer
diffs each record and finds the one hole that changed in each.
