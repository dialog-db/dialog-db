; The prelude of the agreed spelling: each written form, as a rule about
; syntax (specification 001, `design/specification/001-rules-about-syntax.md`).
; A rule about syntax is a `deduce` that reads a form and concludes what
; it expands to. The prelude's own are written as the core form each is,
; since `deduce` with its head first is a rule of the prelude itself:
;
;   (deduce {:when   #{(?form :syntax/form `pattern) test… (unless test…)…}
;            :assert #{(?form :syntax/expansion* `expansion)}
;            :name   :word})
;
; A backtick holds syntax: the pattern holds of a form of its shape, and
; the form becomes the expansion, filled with what the pattern took. A
; variable that only the expansion names is the expansion's own, new at
; each use; one it names once refuses the rule, as a variable of the
; pattern misspelt. A test says what a part is: `(keyword ?k)`, `(text
; ?t)`, `(application ?a)`, `(list ?v)`, `(set ?s)`, `(map ?m)`,
; `(variable ?x)`, `(fact ?f)` (a fact, `(subject :relation value)`, or
; the set the reader reads a fact of several relations as) and `(relation
; ?r)` (a relation written in full, a dotted domain and a name); under
; `(unless …)`, what it is not. Under `(unless …)` too, a shape the form
; does not have, ``(?form :syntax/form `pattern)``: the rule leaves a form
; of that shape to the rule that is for it. A rule may conclude `(refusal ?part
; "why")` in place of an expansion: the form is refused, at the part.
;
; In a pattern's run of parts, `... {?key ?value}` takes the attributes
; written after a head, each a keyword and its value, and stops at the
; first part that is no keyword; `... ?premise` takes what follows. In an
; expansion's map, `... {?key ?value}` gives them back as keys of the map.
; A set is built in the order its members are written.
;
; Where no shape says what a part is, a premise may be a formula over
; syntax, `(input syntax/name output)`: `input` is filled from what the
; rule took so far, and what the formula gives is matched by `output` as
; a pattern is. One that gives nothing leaves the rule unapplied; one
; that refuses refuses the form (`expand/formula.rs`).
;
; Each rule applies to a whole form, and, where a rule concluded
; several forms, several expansions in its `:assert`, to each of them.
; Once no rule applies to a form, the rules apply to the forms inside
; it, each where it stands: a premise, a premise under `(unless …)`, a
; part of markup. The form around is expanded first, so a rule reads the
; parts of its form as written, and a form around is not tried again
; once a form inside it is expanded.
; A form is taken by the rules of its head word, tried in the order
; written here: a rule's pattern applies a word. A document's rules are
; for words of its own, under a namespace.
;
; What the core reads itself has no rule here (`phase/core.rs`): `deduce`
; and `induce` of a map, `(unless premise…)` among a rule's premises, the
; writes made once, `(assert (todo:1 :todo/title "milk"))` and `(retract
; …)`, and a command on its own, `(:todo/create! {:title "Buy milk"})`.
; Nor has a fact written with no subject: the compiler gives it the
; entity its relation and value derive (`phase/subject.rs`).

; An effect: what is written when a fact of its trigger comes to hold,
; `(effect (?todo :todo/toggle! {}) :name :app.todo/flip premise…
; (assert (?todo :todo/status ?next)))`. Its head is a premise and its
; relation the trigger, `:on`, which the check resolves to the attribute
; its claim keeps; `:name` follows the head, then any other attribute;
; what it writes is each `(assert FACT)` and `(retract FACT)` among its
; premises (`syntax/effect`), one fact each, its layer inside the fact,
; `(assert (?todo :todo/status ?next :in :session))`. What must not hold
; is written among its premises too, `(unless (?todo :todo/done true))`.
; Its name and trigger are part of what the rule is, and it is revoked by
; them, `(retract (effect :todo/toggle! :name :app.todo/flip))`, every
; effect on the trigger by `:name _`.
(deduce {:when   #{(?form :syntax/form `(effect ?head :name ?name ... {?key ?value} ... ?body))
                   (fact ?head) (keyword ?name)
                   ({:head ?head :body [... ?body]} syntax/effect
                    {:on ?on :when [... ?premise] :assert [... ?asserted]
                     :retract [... ?retracted]})}
         :assert #{(?form :syntax/expansion* `(induce {:when    #{?head ... ?premise}
                                    :assert  #{... ?asserted}
                                    :retract #{... ?retracted}
                                    :on      ?on
                                    :name    ?name
                                    ... {?key ?value}}))}
         :name   :effect})
(deduce {:when   #{(?form :syntax/form `(effect ?head :name ?name ... _)) (fact ?head) (keyword ?name)
                   (unless (?form :syntax/expansion* _))}
         :assert #{(refusal ?head "is the head of an effect that writes nothing: its body holds what it writes, `(assert (?todo :todo/status ?next))` or `(retract …)`")}
         :name   :effect})
(deduce {:when   #{(?form :syntax/form `(effect ?head :name ?name ... _)) (fact ?head)
                   (unless (keyword ?name))}
         :assert #{(refusal ?name "names an effect, and is no keyword: an effect is called by a relation's name, `:name :app.todo/flip`")}
         :name   :effect})
(deduce {:when   #{(?form :syntax/form `(effect ?head ... _)) (fact ?head)
                   (unless (?form :syntax/form `(effect _ :name _ ... _)))}
         :assert #{(refusal ?head "is the head of an effect with no name: `:name` follows its head, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip …)`")}
         :name   :effect})
(deduce {:when   #{(?form :syntax/form `(effect ?head ... ?parts)) (unless (fact ?head))}
         :assert #{(refusal (effect ?head ... ?parts) "has no head: an effect's first part is the fact of its trigger, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip …)`")}
         :name   :effect})
(deduce {:when   #{(?form :syntax/form `(effect))}
         :assert #{(refusal (effect) "has no head: an effect's first part is the fact of its trigger, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip …)`")}
         :name   :effect})

; Deducing a fact while the premises hold: the short form of `deduce`.
(deduce {:when   #{(?form :syntax/form `(deduce ?head ... {?key ?value} ... ?premise))
                   (fact ?head)}
         :assert #{(?form :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{?head}
                                    ... {?key ?value}}))}
         :name   :deduce})

; Deducing several facts over one body.
(deduce {:when   #{(?form :syntax/form `(deduce* [... ?head] ... {?key ?value} ... ?premise))}
         :assert #{(?form :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{... ?head}
                                    ... {?key ?value}}))}
         :name   :deduce*})
(deduce {:when   #{(?form :syntax/form `(deduce* ?head ... _)) (fact ?head)}
         :assert #{(refusal ?head "is a head of `deduce*` not in a list: `(deduce* [(?a :rel v) (?b :rel v)] premise…)` takes its heads in a list")}
         :name   :deduce*})

; A concept whose head's field is a variable an `=` among its premises
; binds to a list written out, `(concept (?p :app/page {:html ?h}) …
; (?h = [:h1 ?t]))`, holds the list in its head, `{:html [:h1 ?t]}`, and
; the list is put wherever else the variable is written; the premise
; goes (`syntax/bound`). Whatever the field is named, written by hand or
; by a display macro, `(view/html …)`, it is one concept, and one whose
; value holds markup is kept as a shape. The field bound twice is
; refused, and so is a premise reading it where the list cannot stand.
(deduce {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   ({:head (?subject ?relation ?value) :body [... ?premise]}
                    syntax/bound
                    {:head ?head :body [... ?rest]})}
         :assert #{(?form :syntax/expansion* `(concept ?head ... {?key ?attribute} ... ?rest))}
         :name   :bound})

; A concept derives its relation, named by it. Written in full, a dotted
; domain and a name, the relation is the attribute, and the concept
; declares the claim of it beside the rule, its value the head's, which
; declaring it types by the body's facts. Every match is a fact, and
; an unstarred relation holds one value a subject: its claim is of
; cardinality one, so a read elects one whole candidate across every
; match of every definition by the ordinary election
; (`design/notation-integration.md`, A1). A starred relation is many.
;
; A head record with a field written `(max ?rank)` elects one whole
; record a subject (`design/notation-integration.md`, A3). Each match of
; a body is a candidate: its rank is kept, many a subject, under an
; attribute the relation's name derives, so every definition of the
; relation adds to one set; its record is kept under the slot of its
; subject and rank. The concept reads the greatest rank, `claim/max`,
; and the record at its slot through `claim/one`: equal ranks fall to
; the ordinary election of one value. With no candidate there is no
; record. Where the record has no such field, `syntax/max-field` gives
; nothing and the rules below apply.
(deduce {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (keyword ?relation)
                   ({:relation ?relation :record ?value} syntax/max-field
                    [?rank ?record ?ranks ?records])
                   (unless ({:head (?subject ?relation ?value) :body [... ?premise]} syntax/bound _))}
         :assert #{(?form :syntax/expansion* `(deduce* [(_ claim/many {:the ?ranks :of ?subject :is ?rank})
                                     (_ claim/many {:the ?records :of ?slot :is ?record})]
                             ... ?premise
                             ({:subject ?subject :rank ?rank} entity/from ?slot)))
                   (?form :syntax/expansion* `(concept (?subject ?relation ?record)
                             ... {?key ?attribute}
                             (_ claim/max {:the ?ranks :of ?subject :is ?rank})
                             ({:subject ?subject :rank ?rank} entity/from ?slot)
                             (_ claim/one {:the ?records :of ?slot :is ?winner})
                             (?winner = ?record)))}
         :name :max-field})

; As above, a field written `(min ?rank)`: the concept reads the least
; rank, `claim/min`.
(deduce {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (keyword ?relation)
                   ({:relation ?relation :record ?value} syntax/min-field
                    [?rank ?record ?ranks ?records])
                   (unless ({:head (?subject ?relation ?value) :body [... ?premise]} syntax/bound _))
                   (unless ({:relation ?relation :record ?value} syntax/max-field _))}
         :assert #{(?form :syntax/expansion* `(deduce* [(_ claim/many {:the ?ranks :of ?subject :is ?rank})
                                     (_ claim/many {:the ?records :of ?slot :is ?record})]
                             ... ?premise
                             ({:subject ?subject :rank ?rank} entity/from ?slot)))
                   (?form :syntax/expansion* `(concept (?subject ?relation ?record)
                             ... {?key ?attribute}
                             (_ claim/min {:the ?ranks :of ?subject :is ?rank})
                             ({:subject ?subject :rank ?rank} entity/from ?slot)
                             (_ claim/one {:the ?records :of ?slot :is ?winner})
                             (?winner = ?record)))}
         :name :min-field})

(deduce {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (relation ?relation)
                   (unless ({:head (?subject ?relation ?value) :body [... ?premise]} syntax/bound _))
                   (unless ({:relation ?relation :record ?value} syntax/max-field _))
                   (unless ({:relation ?relation :record ?value} syntax/min-field _))}
         :assert #{(?form :syntax/expansion* `(claim (?relation ?value)
                             {:the ?relation :cardinality :one}))
                   (?form :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{(?subject ?relation ?value)}
                                    :name   ?relation
                                    ... {?key ?attribute}}))}
         :name   :concept})

; A short name, `:grocery/item`, derives into the claim of that name
; declared for it, or, where none is, into the claim it infers for
; itself, its record typed by its premises (`document.rs`).
(deduce {:when   #{(?form :syntax/form `(concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (keyword ?relation) (unless (relation ?relation))
                   (unless ({:head (?subject ?relation ?value) :body [... ?premise]} syntax/bound _))
                   (unless ({:relation ?relation :record ?value} syntax/max-field _))
                   (unless ({:relation ?relation :record ?value} syntax/min-field _))}
         :assert #{(?form :syntax/expansion* `(deduce {:when   #{... ?premise}
                                    :assert #{(?subject ?relation ?value)}
                                    :name   ?relation
                                    ... {?key ?attribute}}))}
         :name   :concept})

; Any other fact as its head is refused: a concept derives one relation
; of one subject. The rules of `concept` above take forms apart from one
; another, each saying under `unless` the formula of the rules before
; it, so that no two take one form in whatever order they are asked;
; this one is asked where none of them expands the form.
(deduce {:when   #{(?form :syntax/form `(concept ?head ... _)) (fact ?head)
                   (unless (?form :syntax/expansion* _))}
         :assert #{(refusal ?head "is no head of a concept: it is one relation of one subject, `(?t :todo/card {:title ?x})`")}
         :name   :concept})

; A view is written with a display macro, `(view/html head premise…)`,
; built into the analyzer: it checks the markup and the handlers of its
; display and expands to a `concept` (`phase/view.rs`).

; A concept's relation is a claim declared for it, or written in full
; in its head: a `deduce` says no `:the`. (A key a form
; leaves out matches a variable, so the test says it is there.)
(deduce {:when   #{(?form :syntax/form `(deduce {:the ?the ... _})) (keyword ?the)}
         :assert #{(refusal ?the "follows `:the`, and a concept or a view says `:the` nowhere: its relation is a claim declared for it, or written in full in its head, `(?item :demo.grocery/item {…})`")}
         :name   :the})
