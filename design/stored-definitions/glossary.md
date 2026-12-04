# Stored definitions: glossary

- **definition.** What a concept, a query, a view or a macro means: its
  canonical form, with no name, labels or variable names. Entity
  `definition:<hash>`.
- **canonical form.** A definition's form with its own name made `@`, its
  head's labels made positions (`#0`, `#1`), its lines or conditions
  sorted, its body's equalities lifted into its head, and its variables
  named by the engine's rule labelling
  (`rust/dialog-notation/src/definition.rs`).
- **closed.** Of a definition: it mentions attributes and itself only.
  Every other name was replaced by what it meant when the definition was
  written, and every macro was expanded.
- **source.** What an author wrote, with what each name in it resolved
  to. Entity `source:<hash>`. The earlier notes call it the source map.
- **reference.** One `{name, entity}` pair in a source: a name the author
  used and the entity it resolved to.
- **signature.** What a name is bound under: the name, the kind, the
  parameter names and the head's constants (`Signature`,
  `rust/dialog-notation/src/syntax.rs`).
- **binding.** A name as a fact. Entity `binding:<hash of the
  signature>`. To **rebind** is to write the same signature again.
- **labels.** The parameter names an author writes in a head. They belong
  to a name, not to a definition.
- **retract.** To remove the facts a thing is stored as. Not the same as
  rebinding, which moves one pointer and removes nothing.
- **skipped.** Of a rule: stored, and not evaluated, because the concept
  it asserts has no stored definition.
- **concept entity.** The engine's `concept:<hash>`, made of a concept's
  attributes and field options (`ConceptDescriptor::reference`). Not the
  notation's `definition:`; whether the two should be one is open.
