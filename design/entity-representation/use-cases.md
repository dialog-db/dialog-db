# Use cases: entity representation

Drafted from the complaints for the maintainer to correct. `How` is
filled in the Design phase.

| # | intention | how |
|---|---|---|
| 0 | **Problem**: an embedder cannot count on one name for one thing, and neither it nor the engine can tell what an entity names except by a prefix nobody enforces; every entity costs its length in every key | |
| 1 | An embedder writes an entity and reads back the same one | |
| 2 | An embedder names an external thing (a `did:web`, a URL, a UUID) and gets one entity whichever way it was spelled `?` | |
| 3 | The engine and an embedder know whether an entity is a key that can sign, without trusting a string | |
| 4 | The engine names content (a node, a revision, an asset, a definition) by its hash, and a reader knows it is a hash | |
| 5 | An embedder uses a keyword as an entity (`:done`), printable and sorted by its name | |
| 6 | A replica on the new encoding exchanges data with one on the old, or refuses it plainly | |
