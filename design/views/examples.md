# Worked examples: views

Each example follows the decided approach:
- **Engine.** The engine reports a change per level: the parent key
  path, the row key, the changed holes, and whether the row was
  asserted or retracted.
- **Mount layer.** The mount layer emits edits addressed by key path:
  `set(path, hole, value)`, `insert(path, after, holes)`,
  `remove(path)`, and `move(path → path, after)`.
- **Paths.** A key path is written `/t1/name:Ann`. `after` names the
  sibling a row follows, or `^` for first.
- **Order.** Rows are ordered by key. An unkeyed repeat orders by its
  value's identity key.

Each example is checked against tonk's rule as the tonk session read it
(see [claims](claims.md)).

## (a) A to-do with two authors

```
template:  [:li ?title [:span ?name]]      ; ?name: many (todo/author)
facts:     t1 title "Buy milk"; t1 author "Ann"; t1 author "Bo"
```

`?name` has cardinality many. Its only hole is hosted by `span`, so the
lowest common ancestor is `span`, and `span` repeats per name. `li`
repeats per subject; in tonk it would carry `{this}`.

```
first:   insert(/t1, ^, {title "Buy milk"})
         insert(/t1/name:Ann, ^, {name "Ann"})
         insert(/t1/name:Bo, name:Ann, {name "Bo"})
renders: <li>Buy milk<span>Ann</span><span>Bo</span></li>
change:  retract t1 author "Bo"  →  engine: retracted /t1, row name:Bo
                                 →  remove(/t1/name:Bo)
```

`Ann` sorts before `Bo` by its identity key. With one author, the field
still renders through the one `span`. Tonk's rule that a many field with
one value folds to a scalar changes nothing visible here.

A variant: in `[:li [:b ?name] [:i ?name]]` the two holes sit in
disjoint subtrees. Each of `b` and `i` repeats on its own, and `li` is
not cloned, which is the rule the tonk session read.

## (b) `data-for={name}` on the parent

```
template:  [:li {:data-for ?name} ?title [:span ?name]]
```

The holes of `?name` are hosted by `li` (the attribute) and by `span`.
Their lowest common ancestor is `li`, so `li` repeats per (subject,
name), and each `li` holds one `span`. This matches tonk's notebook
example, where the attribute `data-block={block}` on the span makes the
span repeat.

```
first:   insert(/t1/name:Ann, ^, {title "Buy milk", name "Ann"})
         insert(/t1/name:Bo, name:Ann, {title "Buy milk", name "Bo"})
change:  retitle t1 "Buy oat milk"
      →  set(/t1/name:Ann, title, "Buy oat milk")
         set(/t1/name:Bo, title, "Buy oat milk")
```

## (c) One entity shown under two parents

```
template:  [:section ?name [:ul [:li ?title]]]   ; per notebook; cards: many
facts:     c1 in notebook home; c1 in notebook work
```

```
first:   insert(/home, ^, {name "Home"})    insert(/home/card:c1, ^, {title …})
         insert(/work, home, {name "Work"}) insert(/work/card:c1, ^, {title …})
```

These are two rows with the same key under different paths: two nodes,
with no conflict.

## (d) A block moved between notebooks

**In one commit** (retract c1 in home, assert c1 in work):
```
engine:  retracted /home row card:c1; asserted /work row card:c1
mount:   move(/home/card:c1 → /work/card:c1, ^)
```
The DOM applier keeps the `li` and everything under it, an `input`'s
value and selection included. Nothing under the row is resent.

**In two commits** (retract, poll, assert, poll):
```
poll 1:  remove(/home/card:c1)
poll 2:  insert(/work/card:c1, ^, {title …}) and its children
```
The node is rebuilt, as decided.

**A key that leaves one place while staying at another:** c1 under home
and work leaves home for third in one commit.
```
remove(/home/card:c1)   insert(/third/card:c1, ^, …)
```
This is a plain remove and insert, as decided. `/work/card:c1` stays
where it is.

## (e) A retitle of a shared entity

Data as in (c). Retitle c1:
```
engine:  changed /home row card:c1 {title}; changed /work row card:c1 {title}
mount:   set(/home/card:c1, title, "New")   set(/work/card:c1, title, "New")
```
