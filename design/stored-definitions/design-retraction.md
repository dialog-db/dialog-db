# Retracting what is stored

Two decisions: how an author says "take this back", and how a rule comes
to stop when the concept it asserts is taken back.

## What is already decided

The maintainer, 2026-12-02 (quoted in full in
`definitions-on-the-branch.md`, sections 12 and 14):

- Rebinding a name is not a retraction. "If name got assigned to another
  concept that does not mean previously held rule is gone it means it's
  still addressable by it's entity and can remain active."
- Retracting the concept is. "If you retract concept (attribute holding
  it's definition) then rules stop."
- Skipped, not removed: "Skipping has benefit of rules coming back
  online if concept is reasserted again later."
- Only rules that assert it. "Concept in premise does not really produce
  anything, wheres concept in the conclusion does."
- A query that lost its name needs nothing: it does nothing unless asked.
- Orphans are accepted: facts an inductive rule already wrote stay, and
  stale rules "can be retracted as needed".

## What each retraction does

| retracted | the facts that go | consequence |
|---|---|---|
| a rule | its `dialog.rule/*` facts | it stops. Built: `(retract rule:<hash>)`, `tests/retract_rule.rs` |
| a binding | `dialog.binding/*` of that key | that name, with those labels, resolves to nothing. The definition, its rules, its other names and every stored caller are untouched, since nothing stored follows a name |
| a definition | `dialog.definition/kind` and `/is` | a concept: every rule that asserts it is skipped. A query or view: a select or subscription by name or entity finds nothing. A macro: a new document that uses it is refused. Any name still bound to it resolves to nothing |
| a source | `dialog.source/*` of it | a name bound to it resolves to nothing; the edge from a rule or definition to what was written is gone |

Three consequences worth stating, because they fall out and were asked:

- **A name whose definition is gone is unbound, not broken.** Analysis
  has to treat a binding whose source or definition is not stored as no
  binding, whatever the spelling of retraction is: a replica can pull a
  retraction of the definition made elsewhere while its own binding
  still points there.
- **Retraction against a concurrent write.** A retraction retires only
  the claims its replica had seen (`transaction/migration/convergence.rs`).
  If one replica retracts a definition while another, not having seen
  that, asserts the same definition, it stands after they sync. The same
  holds for a binding: a retraction and a concurrent rebind leave the
  rebind. So an upgrade on one replica and a removal on another resolve
  to "still there".
- **Upgrading a library.** Installing a new version rebinds names and
  retires nothing. If the old concepts' rules should stop, the installer
  retracts the old definitions in the same commit; one retraction per
  concept silences every rule that asserts it, on every replica.

## Decision 1: how an author says it

| Decision: the form that takes a stored thing back, for: an author can remove a rule, a name or a definition they can identify |
|---|---|---|---|
| criterion \ approach | **A. By entity**: `(retract rule:…)`, `(retract binding:…)`, `(retract definition:…)`, `(retract source:…)` | **B. By writing the form again**: `(retract (concept (todo ?t title: ?x done: ?d) …))` | **C. By name**: `(retract (todo title: done:))` |
| says which of the three things goes | 🟢 the scheme of the entity says it | 🔴 the form is a name, a source and a definition at once; which goes has to be a rule the author learns | 🔴 a name reaches a binding, and through it a definition; same question |
| a thing with no name: a rule, a definition that lost its name | 🟢 reached | a rule is reached only if written exactly as it lowers today; one written before its concept was redefined lowers to another rule and is not found | 🔴 not reached |
| a thing stored in an earlier format | 🟢 the facts are read from the branch and retracted as stored (how `(retract rule:…)` works) | 🔴 encoding it again gives today's encoding, which need not match | as A, once the binding is found |
| what the author has to know | 🟡 the entity: from a listing query, or from the report a document returns | the original text | the name and labels |
| exists today | for rules | no | no |

**Opinion (the supervising session, 2026-12-03).** A, for every kind,
and the reports and listings give the entities. C can be added later as
a spelling for "unbind this name" alone, where it is unambiguous. B was
considered for rules by the previous session and set aside for the
reason in its second row.

## Decision 2: how a rule comes to be skipped

**Problem it serves.** A rule that asserts a concept must not conclude
while that concept's definition is not stored, on any replica, whoever
wrote the rule; and must conclude again when it is.

| Decision: where "is my concept still defined" is checked, for the problem above |
|---|---|---|---|---|---|
| criterion \ approach | **0. Nothing**: retracting a definition stops no rule; each rule is retracted by hand | **1. A premise**: the rule reads `dialog.definition/kind` of its concept, as any premise | **2. A premise that is checked and does not trigger**: the same read, marked in the rule body as a condition only | **3. The engine knows**: the rule carries, outside its body, which definition it asserts, and rule resolution leaves it out while that is not stored | **4. The notation retracts the rules** with the definition, and asserts them again with it |
| a rule another replica wrote concurrently | 🔴 keeps concluding | 🟢 skipped: checked when evaluated | 🟢 skipped: checked when evaluated | 🟢 skipped: checked when resolved | 🔴 not among those retracted, so it keeps concluding; found by the previous session's worker, which is why this option was withdrawn |
| the definition asserted again | nothing to resume | 🟡 every inductive rule that asserts it fires over every match that holds now, including those that arose while it was skipped: the read is a trigger and its row binds nothing else | 🟢 resumes at the next commit that would trigger it anyway; no catch-up | 🟢 as 2 | 🔴 also brings back rules their author had retracted on purpose |
| any definition being written | no effect | 🔴 `dialog.definition/kind` is one attribute for all definitions, so writing any definition makes every guarded rule a candidate in that commit | 🟢 no effect | 🟢 no effect | no effect |
| the rule's identity | unchanged | includes the definition: two concepts over the same attributes lower to two rules where they lowered to one | as 1 | 🟢 unchanged: the edge is a fact beside the body | unchanged |
| what changes in the engine | nothing | nothing | 🟡 the rule body format gains a marked premise: a format and identity change for the rules that have one, with a changelog compatibility entry | 🟡 rule resolution reads one more attribute, and its cache has to move when a definition does; the engine gains the idea that a rule can depend on an entity being there | nothing |
| rules written through the Rust API or Tonk's YAML | unaffected | unaffected: they have no such premise | unaffected | unaffected: they carry no such fact | 🔴 never stopped |
| cost per evaluation | none | one point lookup, planned first | one point lookup, planned first | none per evaluation; one read per resolution | none |

`?` Option 3 as written here is new on 2026-12-03 and nobody has read
the engine's rule resolution against it. The earlier option 3 put the
check inside the engine's notion of a definition; this one keeps the
engine to "this rule names an entity that must have a fact".

**Opinion (the supervising session, 2026-12-03).** 0 and 4 fail the
problem. 1 has two costs that grow with the number of rules. Between 2
and 3: 2 was the previous lean and is sound as analysed; 3 would leave
rule identity alone and is unverified. Neither is needed to store
definitions, so it is built after storing, and the choice can wait for a
reading of rule resolution.

**Rests on.** "A retraction retires only the claims its replica had
seen" (fact, cited above). "A derived row's standing is the greatest
among the facts its match cites" (not re-verified here; claims).

## Tests the decisions imply

At the boundary, as the principal the claim names, with the specific
error, on the volatile and filesystem providers:

1. A retracted binding: a document that calls the name is refused with
   the unknown-name error, and writes nothing. A stored query that used
   the name still answers.
2. A retracted definition: a rule that asserts it derives nothing at the
   next read and fires no more at the next commit; a rule that only reads
   it is unchanged; no other fact changed.
3. The definition asserted again: both rules of test 2 conclude again.
4. A name moved to another definition: the earlier definition's rules
   still conclude.
5. A replica that pulls the retraction skips the rule. A replica that
   asserted the same definition concurrently, unseen, leaves it standing
   after the sync.
6. A retraction of a binding concurrent with a rebind of it leaves the
   rebind.
7. A binding whose definition was retracted on another replica resolves
   to nothing after the pull, and the document that calls it is refused.
