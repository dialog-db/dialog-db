# A definition lives only in the analyzer that read it

Phase: **Designing.** The direction (definitions are facts on the branch,
addressed by content, with names as facts that point at them) was decided
by the maintainer between 2026-11-10 and 2026-12-02. What is open is the
stored shape, listed under [Decisions wanted](#decisions-wanted). Nothing
here is built except where it says so.

Working material: [what a document writes, fact by fact](stored-definitions/worked-example.md),
[retracting what is stored](stored-definitions/design-retraction.md),
[storing macros](stored-definitions/design-macros.md),
[what a name points at](stored-definitions/design-binding.md),
[journal](stored-definitions/journal.md), [claims](stored-definitions/claims.md),
[glossary](stored-definitions/glossary.md). It continues
[`design/macros/definitions-on-the-branch.md`](https://github.com/dialog-db/dialog-db/blob/research-data/design/macros/definitions-on-the-branch.md)
on `research-data` (sections 9 to 14), which stays the record of how the
decisions were reached; where the two differ, this one is current.

## Description

- A `(concept …)`, a `(query …)`, a view and a macro written in the
  notation are kept in the memory of the analyzer that read the document.
  None of them writes a fact. A `(rule …)` does: it is stored as
  `dialog.rule/*` facts, with its concepts already resolved to attributes.
- A second analyzer on the same branch, or a replica that pulled it,
  knows no name the first one defined.
- Tonk stores its YAML concepts, names and views as facts
  (`db.concept.with/*`, `db.name/referent`, `xyz.tonk.view`), one fact
  per field, and reads each name back from the space when it is used.
- A stored rule points at the engine's concept entity
  (`dialog.rule/conclusion`), which is made of the concept's attributes
  and holds no name. Nothing points from a rule to what its author wrote.
- `(retract rule:<hash>)` removes a stored rule. No form removes a
  concept, a query or a name, because none is stored.

## Problem

What a space's documents define cannot be used anywhere but in the
process that read them. A replica that pulls the space cannot ask its
queries by name, draw its views or check a new document against its
concepts, and neither can the same replica after it reopens. Nobody can
see which definitions a space holds, which of them a rule was written
against, or take one back. So Tonk cannot replace its YAML definitions,
which are stored and synced, with the notation, whose definitions are
not.

## Approach

Three kinds of fact, kept apart because they change for different
reasons:

- **A definition is what something means.** `definition:<hash>`, where
  the hash is of the canonical form. It holds no name, no labels and no
  variable names, and it is closed: every name its author used is
  replaced by what that name meant when it was written, and every macro
  is expanded. It is asserted or retracted whole and never edited.
- **A source is what an author wrote.** `source:<hash>` holds the form as
  written, the entity each name in it resolved to, the labels of its
  head, and the comment above it. It points at what the form compiled
  to: a definition, or a rule.
- **A binding is a name.** `binding:<hash of the signature>` points at one
  source. This pointer is the only fact that is ever overwritten.
  Rebinding moves it and retires nothing.

Concepts, queries, views (a view is a query) and macros are all stored
this way. A rule keeps its `dialog.rule/*` facts and gains a source.
Everything is under `dialog.`, the one prefix dialog reserves.

A document's definitions, sources, bindings and rules are written in the
one commit that applies it. A refused document writes none of them.
Submitting the same document twice changes nothing.

[The worked example](stored-definitions/worked-example.md) shows each
form of a small library and the exact facts it leaves.

### What reads them

- **Analysis.** A name a document uses and does not define is read from
  the stack: the session layer, then the primary. The binding gives the
  source, and the source gives the labels and the definition.
- **Selecting and subscribing.** A stored query is asked by name, through
  its binding, or by its entity.
- **Listing.** "The concepts of this space" is a query over the bindings
  whose definition is of kind `:concept`. This is what replaces Tonk's
  `concept:` listing.
- **Skipping a rule.** A rule that asserts a concept runs only while that
  concept's definition is stored
  ([design-retraction.md](stored-definitions/design-retraction.md)).

### What is decided

| decision | by | when |
|---|---|---|
| a definition's identity is its canonical form; names, labels and spelling are not part of it | maintainer | 2026-12-02 |
| one concept may have several names | maintainer | 2026-12-02 |
| a name is keyed by its name, parameter names and head constants; the same key written again supersedes; another key stands beside it | maintainer | 2026-12-02 |
| rebinding a name retires nothing: the earlier definition and the rules that assert it stay live | maintainer | 2026-12-02 |
| retracting a concept's definition stops the rules that assert it; they resume if it is asserted again; a rule that only reads it is unaffected | maintainer | 2026-12-02 |
| a query does nothing unless selected or subscribed to, so one that lost its name needs no retiring | maintainer | 2026-12-02 |
| a stored rule is never recompiled; nothing stored follows a name | maintainer | 2026-12-02 |
| two replicas binding one key concurrently: one deterministic winner, nobody refused or warned | maintainer | 2026-12-02, confirmed 2026-12-03 |
| everything is under `dialog.` | maintainer | 2026-12-03 |
| macros are stored | maintainer | 2026-12-03 |
| there has to be a way to take a stored form back | maintainer | 2026-12-03 |

### Decisions wanted

Each has a matrix, and my lean is in it as an opinion.

1. **What a binding points at**
   ([design-binding.md](stored-definitions/design-binding.md)). The
   accepted plan had `binding → definition`. Since then labels became
   naming, so a name needs its label order as well as its definition,
   and the two must never be elected apart. I lean to `binding → source`.
2. **How a stored form is retracted**
   ([design-retraction.md](stored-definitions/design-retraction.md)). I
   lean to one spelling for all four kinds, by entity, as
   `(retract rule:…)` already is.
3. **How a rule comes to be skipped**
   (same file). I lean to a check that is evaluated with the rule and is
   not a trigger. It needs an engine change.
4. **How a macro is stored and found**
   ([design-macros.md](stored-definitions/design-macros.md)). I lean to
   the same three facts as a concept, with every use expanded before
   anything is stored.
5. **Whether a concept's `definition:` should be the engine's `concept:`
   entity.** The engine already names a concept by its attributes, with
   no field names (`concept:EH1Q7P…` in the worked example), and every
   rule already points at it. The notation's `definition:` is a second
   name for nearly the same thing. I have not established whether the
   two always agree; it is in the [claims](stored-definitions/claims.md)
   as an open hypothesis and is the first thing to settle.

### Not taken on here

- **Who may bind a name.** Anyone who can write the primary can rebind
  any name. Names by layer and by authority are their own topic
  (`design/macros/gaps.md`, row 58).
- **Update.** Lowering a rule again when a concept it was written
  against is redefined, in the style of Unison's `update`. The source
  maps make its inputs one query; the step itself is not designed.
- **Migrating a Tonk space.** Turning `db.concept.with/*`,
  `db.name/referent` and `xyz.tonk.view` facts into these is the
  notation release's migration. It reads the shape decided here and is
  designed after it.

## Compatibility

- Nothing released stores any of this, so there is nothing to migrate
  within dialog. The write gate (`dialog-corpus`, `tree.rs`) refuses an
  application write under `dialog.` outside six carve-outs;
  `dialog.definition/`, `dialog.source/` and `dialog.binding/` have to be
  added to it.
- `syntax.meta/description`, which the notation branch writes on a rule's
  entity today, becomes `dialog.source/description`. No release wrote it.
- Whether a release without the carve-outs accepts these facts on a pull
  is not known (claims).
