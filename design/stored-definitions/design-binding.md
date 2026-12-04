# What a name points at

**Problem it serves.** A name has to give a reader two things: which
definition it means, and which of the author's labels is which position
in it. Labels are not in the definition (maintainer, 2026-12-02: labels
are naming). `(todo ?t title: ?x done: ?d)` and
`(task ?e name: ?n finished: ?f)` are one definition whose head is
`(@ ?v2 #0: ?v0 #1: ?v1)`; `todo` needs `title → #0, done → #1` and
`task` needs `name → #0, finished → #1`.

Two replicas may bind one name concurrently. After a merge every fact of
cardinality one is elected on its own. So anything a name needs that is
spread over two mutable facts can come out as one replica's definition
with the other's labels.

| Decision: what `binding:<hash>` holds that can change, for: a name gives a definition and its label order, and is never half one write and half another |
|---|---|---|---|---|
| criterion \ approach | **A. Two facts**: `dialog.binding/definition` and `dialog.binding/labels`, each cardinality one | **B. One record**: `dialog.binding/is`, a record `{definition, labels, source}`, cardinality one | **C. One pointer to the source**: `dialog.binding/source`, cardinality one; the source, which is immutable, holds the labels and the definition | **D. Labels recomputed**: `dialog.binding/definition` only; the reader canonicalizes the written form again to learn the order |
| a concurrent rebind | 🔴 the two facts are elected separately, so a reader can get one write's definition and the other's labels | 🟢 one claim is elected, whole | 🟢 one claim is elected, whole | 🔴 the binding does not say which source to recompute from when two sources share a definition (`todo` and `task`) |
| finding a name's description | needs a third fact, with the same hazard | in the record's source | on the source it points at | not reachable from the binding |
| "which definitions does no name point at" | a join on one attribute | a pattern over a record value | two joins on plain attributes | a join on one attribute |
| what analysis reads for one name | binding, definition | binding, definition | binding, source, definition | binding, definition, source, then runs the labelling |
| a later release changes how positions are assigned | stored order stays right | stored order stays right | stored order stays right | 🔴 the recomputed order no longer matches the stored canonical form |
| what the source map is | optional: tooling only | optional: tooling only | 🟡 required: a name cannot be resolved without it | required |

**Opinion (the supervising session, 2026-12-03).** C. It leaves one
mutable fact in the whole design and puts everything else in entities
made of their content. Its cost is that the source map stops being
optional. B is the alternative if the source map should stay optional.

**Open.** `?` Whether a source's facts should be one record under one
attribute, checked against its entity as a rule's body is (a body that
does not hash to its entity is ignored), with the plain attributes as
derived indexes. Without that check a writer can add a second
`dialog.source/definition` to an existing source. They could rebind the
name directly anyway, so this is about whether "immutable" is enforced
or conventional.
