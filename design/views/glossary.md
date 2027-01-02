# Glossary: views

- **view**: a template plus the query whose answers fill it.
- **subject**: the entity one top-level answer is about; one repetition
  of the view's root.
- **hole**: a place in the template a variable fills, in text or in an
  attribute value.
- **host** (of a hole): the element whose text or attribute holds the
  hole.
- **repeat**: an element of the template instantiated once per value of
  a field whose cardinality is many. Which element repeats is the lowest
  common ancestor of that field's holes' hosts (tonk's rule).
- **row**: one repetition of a repeated element, named by its **key**:
  the value of the field that repeats it.
- **key path**: the sequence of row keys from the root to a row; what an
  edit addresses in the proposed approach. It contains keys only, not
  template slots or positions.
- **move**: a row that leaves one place and arrives at another with the
  same key in one batch, so the renderer keeps its node.
- **applier**: the target-specific code that turns edits into a DOM,
  text or terminal.
- **path ID**: #909's rework. A node's ID is its path from the root,
  each segment a slot or field plus an entity or value. Dropped by the
  proposal.
