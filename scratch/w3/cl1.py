p='CHANGELOG.md'
s=open(p).read()
entry='''### A claim declares a positional relation, `{position entity}`, and a rule places its members with `dialog/position`

[#1025](https://github.com/dialog-db/dialog-db/pull/1025), `design/views/differential-subscriptions.md` §3.1.

A keyed collection's key may now be typed `position`: `(claim (:list/item* {position entity}) :app.list/item)` declares a positional relation, the engine's ordered collection whose members stand at fractional positions (`dialog_corpus::position`). It is read `(?l :list/item* {?at ?t})` with any of its parts bound, and written at a position the engine's `dialog/position` formula makes, `({:member ?t :after ?lo :before ?hi} dialog/position ?at)`, `""` an open end. The same member inserted between the same neighbours gets the same position on every replica. The star decides how many members a position holds, as for any relation: starred, every member written at it (an ordered bag, ties in the order of the member); unstarred, one, elected.

What this changes for you:

- `position` is a key type of a claim, beside `text` and `keyword`; written bare as a map's key, `{position entity}`, it is a key type and never a record member `:position`.
- `dialog/position` is one of the formulas a rule of the notation may name, its inputs `:member`, `:after` and `:before`.
- A member of a positional relation keyed by what is no position, a keyword or text `dialog/position` would not make, is refused where it is written with the new `Error::Unpositioned`, and nothing is written.
- A shape over a positional relation orders its rows by position, and a change of position alone is a `move`, as over a keyed collection.

Why: the maintainer asked that order lean on positional relations, since their positions converge across replicas; the notation had no spelling for one.

'''
s=s.replace("## Unreleased\n\n","## Unreleased\n\n"+entry,1)
open(p,'w').write(s)
