# What changes in the Definitions chapter

2026-12-24. For the maintainer to review.

The design of how a definition is read, expanded, resolved, compiled, stored
and shown back is the chapter `guide/src/definitions.md` on
`docs/guide-definitions-v4` (`f3312254`, 2026-12-07). This page does not
restate it. It lists what his decisions since then change in it, each with his
words from `design/macros/design-clauses.md`, then what this session added
without him, then what the chapter left open that this work meets. Nothing
here comes from a form of 0.5.

## 1. What he decided, by the chapter's sections

| Chapter | It says | Now | His words |
|---|---|---|---|
| Expanding | A rule about syntax is `(deduce {:when #{(expand (rule (deduce ?head) …)) (:fact ?head)} :assert #{(syntax (induce …))} :name :assert})` | An ordinary rule: it reads ``(?f :syntax/form `(rule (deduce ?head) …))`` and concludes ``(?f :syntax/expansion* `(induce …))`` | "syntax rules should be regular rules not something made to look like them" (12-23) |
| Expanding | Nothing on how it runs | The engine runs it as any rule; matching a pattern ahead of the engine is an optimisation only | "inversion should be implementation detail like JIT … we need to fill engine gaps" (12-23) |
| Reading, Expanding | `:name :grocery/flip` after the head, and `:name`, `:description` as keys of the rule | `@name :grocery/flip`: a relation on the form, a fact on each definition the form gives | "Use at sign"; "On each definition" (12-24) |
| Compiling | The name and description are dropped from the hash | Unchanged, and said of every `@key value` | "Outside identity" (12-24) |
| (longer chapter, open item 7) | "same name and canonical head displaces" | Gone. Two rules are one when their entity is one; a name only finds a rule | "we should have used canonical rule entity to identify them and if two rules have same entity then they are the same" (12-24) |
| Compiling | Variables are `?$0`, `?$1` | `?0`, `?1` | "Plain number" (12-24) |
| Compiling | Variables renamed "by where it stands in the rule's structure", premises sorted | Unchanged; stated as a requirement, with a variable used once written `_` | "deterministic and produce same one regardless of order in which premises are written but keep things simple"; "we should actually force use of _ instead"; on ties, "lets identify them first" (12-24) |
| Compiling | One source map beside the rule | One for each writing of the rule | "Keep both maps" (12-24) |
| Compiling | The identity is `rule:‹hash›` | `deduce:1:‹reference›`, `induce:1:‹reference›`: kind, version, reference. The version is inside what is hashed too. Its alphabet is `0-9a-y`, `z` meaning another character follows | "Whole point of canonicalization is to use content identifiers. I think we should include version also in both canonical form and hash identifier"; "more like `deduce:a:{hash}`"; "we should also include digits not just letters" (12-24) |
| The primitive forms | `list ::= [ value … ]` | `[ ]` is a tuple and `( )` a list, two kinds of value | "follow clojure here and separate list from vec, although I'd call later a tuple" (12-24) |
| The primitive forms | `type ::= … natural \| integer \| float …` | The types of the Facts chapter ("Numbers"); a number written in a rule is seen through its attribute's type, so `1` and `1.0` are one rule | "as long as types are respected"; "Through the type" (12-24) |
| Expanding (the pattern `... {?key ?value} ... ?premise`) | Shown by example only | A list pattern takes what is spelled. A set pattern parts the set: the more specific part takes a member, equal specificity is refused, the pattern is closed unless it writes `...` | "Take as spelled"; "Stay closed"; "Exactly one member"; "or we reject spelling where two patterns have equal specificity" (12-24) |
| Reading | Nothing on a comma | A comma is blank in a map and a list; `@doc/tag* :a, :b` gives a starred relation two values | "Take the comma" (12-24) |
| Compiling (storing) | The body "syncs like everything else" | Also required: a replica that holds part of a space fetches only the rules about syntax it uses | "partial on demand query driven replication … syntax rules that are not used should not be replicated" (12-23) |

The primitive fact, `(layer claim/one {:the … :of … :is (text ?0)})`, is
unchanged: "a form I settled before" (12-24).

## 2. Added by this session, not by him: confirm or strike

1. **`:by` on a fact**, `(layer claim/one {… :deduced … :by rule?})`: a read says which rule deduced what it reads. Built on `feat/syntax-rule-told-by-entity` so that two rules about syntax giving one form two expansions can be told apart by entity. Not reviewed.
2. **What a version counts**: a definition's version is the highest of the versions its constructs came in, so a release that adds a construct moves no definition that does not use it. The first is `1`.
3. **A number its type cannot hold**, `4.3` where the attribute is `integer`: refused where the rule is defined, as a write of it is.

## 3. Left open by the chapter, and met by this work

From the longer chapter's "Spellings and choices not yet decided" (`docs/guide-definitions-v2`). I have not checked which of these he has settled elsewhere since; each is a question only if he has not.

- **17, the canonical order of the keys and of the parts of each set.** Met by the numbering: issue 1614.
- **18, the source map's fields.** Touched by "Keep both maps" and by the name becoming a fact.
- **20, a type stored by its wire name.** Now the notation's own type words.
- **15, a fact as a value** (a view's handler). A rule about syntax concludes a quoted form, which is the same need: a form standing where a value stands (issue 1550).
- **`:unless`**: the chapter writes it as a key of the rule, `:unless set?`; `phase/primitive.rs` reads `(unless premise)` as a member of `:when`. One of the two is out of date.

## 4. What is built, and on what

- Rules about syntax run by the engine alone: `feat/syntax-rules-engine-alone`.
- Told apart by entity, with `:by`: `feat/syntax-rule-told-by-entity`. The author's account; not reviewed.
- The set pattern: `feat/set-pattern-partition`, in work.
- The identifier and its range scans in a store, and the numbering: tests on `spike/core-form-names-a-rule`. Its table of constructs and its counts were made over rules of the old interface and are withdrawn until redone over rules the notation compiles.
- Not built: `?0`, the new identifier, list and tuple, numbers through the type, a source map for each writing.
