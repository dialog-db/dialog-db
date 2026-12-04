# Stored definitions: journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | Definitions are in memory only; rules are stored with names already resolved. The maintainer decided what a concept is, what rebinding and retracting do, the prefix, and that macros are stored. The canonical form and the signature are built (`7aea9d73`). | **Designing.** The stored shape is written out fact by fact and four decisions are with the maintainer. Nothing writes a definition yet. |
| **Agenda** | Whether the engine's `concept:` entity and the notation's `definition:` are one thing (claims). Whether two facts of one entity can be elected apart. Whether rule resolution can leave a rule out by a fact beside its body. | The maintainer reads the worked example and decides 1 to 5 of the top story. Then piece 2, writing definitions, is briefed. Rule skipping follows storing. |

## 2026-12-03, Designing: the stored shape written out, and retraction

**Asked.** The maintainer, on being asked to sign off the stored shape:
"you need to give me much more details explanations and we should
probably document design somewhere also not just have it in the thread
here and implementation. Specifically I'd like to see what is the source
that would produce some entities and those relation." On the prefix:
"we should put things under dialog. prefix because that is only one we
have reserved." On macros: "Macros should also be stored." On a silent
winner: "Yes that is expected behavior." On a name that can never be
removed: "No we need to figure out retracting forms".

**Learned.**

- Labels became naming when the canonical form was built (piece 1),
  after the plan was accepted. The accepted `binding → definition` gives
  a reader no label order. This is a gap in the plan, found by writing
  the facts out.
- The engine already has an entity for a concept by its attributes,
  `concept:<hash>`, and every stored rule points at it. The plan
  introduced `definition:<hash>` for concepts without comparing the two.
- Macro uses and callee names are the same question: either a stored
  definition is closed, or retracting one thing breaks another. The
  maintainer's "concept in premise … should not be affected" needs it
  closed.
- The previous session's option 4 for skipping (retract the rules with
  the definition) was withdrawn for three breakages found by its worker;
  it is in the matrix as refuted so it is not proposed again.
- Running the code for the example corrected two of this session's own
  sketches: a read of part of a concept ends with `...`, and a write
  says every field.

**Decided.** By the maintainer: the `dialog.` prefix; macros are stored;
the silent winner stands; stored forms are retractable. Not decided:
decisions 1 to 5 of the top story. Each carries this session's opinion,
and decisions 1 and 3 rest on open hypotheses named in the claims.

**Backtracked.** From Building (the plan of 2026-12-02 was accepted and
pieces 0 and 1 built) to Designing, for the stored shape only: the
prefix changed, macros came into scope, retraction of names and
definitions had no design, and the binding could not carry labels.
Pieces 0 and 1 stand as built.
