; The prelude of the agreed spelling: each written form, as a rule about
; syntax (`guide/src/definitions.md`, "Expanding"). A rule about syntax
; is a core form itself, a `deduce` whose premise is `(expand pattern)`
; and whose conclusion is `(syntax template)`:
;
;   (deduce {:when   #{(expand pattern) test…}
;            :unless #{test…}
;            :assert #{(syntax template)}
;            :name   :word})
;
; `(expand pattern)` holds of a form of the pattern's shape, and the form
; becomes the template, filled with what the pattern took. A variable
; only the template names is its own, fresh at each step. A test says
; what a part is: `(:keyword ?k)`, `(:application ?a)`, `(:vector ?v)`,
; `(:set ?s)`, `(:map ?m)`, `(:variable ?x)`, `(:fact ?f)` (a fact,
; `(subject :relation value)`, or the set the reader reads a fact of
; several relations as) and `(:relation ?r)` (a relation written in full,
; a dotted domain and a name). A rule may conclude `(refusal ?part
; "why")` in place of a template: the form is refused, at the part.
;
; In a pattern's run of parts, `... {?key ?value}` takes the attributes
; written after a head, each a keyword and its value, and stops at the
; first part that is no keyword; `... ?premise` takes what follows. In a
; template's map, `... {?key ?value}` gives them back as keys of the map.
; A set is built in the order its members are written.
;
; Where no shape says what a part is, a premise may be a formula over
; syntax, `(input syntax/name output)`: `input` is filled from what the
; rule took so far, and what the formula gives is matched by `output` as
; a pattern is. One that gives nothing leaves the rule unapplied; one
; that refuses refuses the form (`expand/formula.rs`).
;
; Each rule applies to a whole form, and, where a rule concluded
; several forms, several `(syntax …)` in its `:assert`, to each of them.
; The first rule written here that applies is the step; a document's
; rules come after these.

; A command: a claim of a relation whose facts are kept in the channel,
; its layer written in its head, `(claim (:todo/create {:title text}
; :in :channel) :app.todo/create)`. It holds one value a subject as any
; claim with no star does: each send is the fact of the invocation its
; relation and payload derive, so two sends of other payloads are two
; invocations. What follows the head is the claim's attributes, then
; the map that says its attribute. Its payload is a record: the reader
; reads a record of field names applied, `(:name {:title text})`, as the
; call of its fields, which `{... ?fields}` takes and gives back as the
; record.
(deduce {:when   #{(expand (command (?relation {... ?fields}) ... {?key ?attribute} {:the ?the}))
                   (:keyword ?relation)}
         :assert #{(syntax (claim (?relation {... ?fields} :in :channel)
                             ... {?key ?attribute}
                             {:the ?the}))}
         :name   :command})
; Its attribute may follow the head bare, `(command (:todo/create
; {:title text}) :app.todo/create)`, and its layer end the head, `(command
; (:todo/create {:title text} :in :memory) :app.todo/create)`, in place
; of the channel.
(deduce {:when   #{(expand (command (?relation {... ?fields}) ... {?key ?attribute} ?the))
                   (:keyword ?relation) (:keyword ?the)}
         :assert #{(syntax (claim (?relation {... ?fields} :in :channel)
                             ... {?key ?attribute}
                             {:the ?the}))}
         :name   :command})
(deduce {:when   #{(expand (command (?relation ?payload :in ?layer) ... {?key ?attribute} ?the))
                   (:keyword ?relation) (:map ?payload) (:keyword ?layer) (:keyword ?the)}
         :assert #{(syntax (claim (?relation ?payload :in ?layer)
                             ... {?key ?attribute}
                             {:the ?the}))}
         :name   :command})
(deduce {:when   #{(expand (command ?head ... _))}
         :assert #{(refusal ?head "is no command: a command is declared `(command (:todo/create {:title text}) :app.todo/create)`, its name, its payload's type and its attribute")}
         :name   :command})

; A send on its own, `(:todo/create {:title "Buy milk"})`, is asserted.
; A bare fact with a subject, `(todo:1 :todo/title "milk")`, is no form:
; write `(assert (todo:1 :todo/title "milk"))`.
(deduce {:when   #{(expand ?send) (:send ?send)}
         :assert #{(syntax (assert ?send))}
         :name   :send})

; An effect: what is written when a fact of its trigger comes to hold,
; `(effect (?todo :todo/toggle! {}) :name :app.todo/flip premise…
; (assert (?todo :todo/status ?next)))`. Its head is a premise and its
; relation the trigger, `:on`, which the check resolves to the attribute
; its claim keeps; `:name` follows the head, then any other attribute;
; what it writes is each `(assert FACT)` and `(retract FACT)` among its
; premises (`syntax/effect`), one fact each, its layer inside the fact,
; `(assert (?todo :todo/status ?next :in :session))`. What must not hold
; is written among its premises too, `(unless (?todo :todo/done true))`,
; and goes under the `induce`'s `:unless` (the `unless` rule below). Its
; name and trigger are part of what the rule is, and it is revoked by
; them, `(retract (effect :todo/toggle! :name :app.todo/flip))`, every
; effect on the trigger by `:name _`. A premised `assert` or `retract`
; written with `:on` and `:name` is an effect as well.
(deduce {:when   #{(expand (effect ?head :name ?name ... {?key ?value} ... ?body))
                   (:fact ?head) (:keyword ?name)
                   ({:head ?head :body [... ?body]} syntax/effect
                    {:on ?on :when [... ?premise] :assert [... ?asserted]
                     :retract [... ?retracted]})}
         :assert #{(syntax (induce {:when    #{?head ... ?premise}
                                    :assert  #{... ?asserted}
                                    :retract #{... ?retracted}
                                    :on      ?on
                                    :name    ?name
                                    ... {?key ?value}}))}
         :name   :effect})
(deduce {:when   #{(expand (effect ?head :name ?name ... _)) (:fact ?head) (:keyword ?name)}
         :assert #{(refusal ?head "is the head of an effect that writes nothing: its body holds what it writes, `(assert (?todo :todo/status ?next))` or `(retract …)`")}
         :name   :effect})
(deduce {:when   #{(expand (effect ?head :name ?name ... _)) (:fact ?head)}
         :assert #{(refusal ?name "names an effect, and is no keyword: an effect is called by a relation's name, `:name :app.todo/flip`")}
         :name   :effect})
(deduce {:when   #{(expand (effect ?head ... _)) (:fact ?head)}
         :assert #{(refusal ?head "is the head of an effect with no name: `:name` follows its head, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip …)`")}
         :name   :effect})
(deduce {:when   #{(expand (effect ... ?parts))}
         :assert #{(refusal (effect ... ?parts) "has no head: an effect's first part is the fact of its trigger, `(effect (?todo :todo/toggle! {}) :name :app.todo/flip …)`")}
         :name   :effect})

; Asserting a fact when the premises come to hold. What follows the
; head is its attributes, then its premises.
(deduce {:when   #{(expand (assert ?head ... {?key ?value} ... ?premise))
                   (:fact ?head)}
         :assert #{(syntax (induce {:when   #{... ?premise}
                                    :assert #{?head}
                                    ... {?key ?value}}))}
         :name   :assert})

; Retracting a fact when the premises come to hold.
(deduce {:when   #{(expand (retract ?head ... {?key ?value} ... ?premise))
                   (:fact ?head)}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :retract #{?head}
                                    ... {?key ?value}}))}
         :name   :retract})

; Asserting several facts over one body: the heads in a list.
(deduce {:when   #{(expand (assert* [... ?head] ... {?key ?value} ... ?premise))}
         :assert #{(syntax (induce {:when   #{... ?premise}
                                    :assert #{... ?head}
                                    ... {?key ?value}}))}
         :name   :assert*})
(deduce {:when   #{(expand (assert* ?head ... _)) (:fact ?head)}
         :assert #{(refusal ?head "is a head of `assert*` not in a list: `(assert* [(?a :rel v) (?b :rel v)] premise…)` takes its heads in a list")}
         :name   :assert*})

; Retracting several facts over one body.
(deduce {:when   #{(expand (retract* [... ?head] ... {?key ?value} ... ?premise))}
         :assert #{(syntax (induce {:when    #{... ?premise}
                                    :retract #{... ?head}
                                    ... {?key ?value}}))}
         :name   :retract*})
(deduce {:when   #{(expand (retract* ?head ... _)) (:fact ?head)}
         :assert #{(refusal ?head "is a head of `retract*` not in a list: `(retract* [(?a :rel v) (?b :rel v)] premise…)` takes its heads in a list")}
         :name   :retract*})

; Deducing a fact while the premises hold: the short form of `deduce`.
(deduce {:when   #{(expand (deduce ?head ... {?key ?value} ... ?premise))
                   (:fact ?head)}
         :assert #{(syntax (deduce {:when   #{... ?premise}
                                    :assert #{?head}
                                    ... {?key ?value}}))}
         :name   :deduce})

; Deducing several facts over one body.
(deduce {:when   #{(expand (deduce* [... ?head] ... {?key ?value} ... ?premise))}
         :assert #{(syntax (deduce {:when   #{... ?premise}
                                    :assert #{... ?head}
                                    ... {?key ?value}}))}
         :name   :deduce*})
(deduce {:when   #{(expand (deduce* ?head ... _)) (:fact ?head)}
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
(deduce {:when   #{(expand (concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   ({:head (?subject ?relation ?value) :body [... ?premise]}
                    syntax/bound
                    {:head ?head :body [... ?rest]})}
         :assert #{(syntax (concept ?head ... {?key ?attribute} ... ?rest))}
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
(deduce {:when   #{(expand (concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (:keyword ?relation)
                   ({:relation ?relation :record ?value} syntax/max-field
                    [?rank ?record ?ranks ?records])}
         :assert #{(syntax (deduce* [(_ claim/many {:the ?ranks :of ?subject :is ?rank})
                                     (_ claim/many {:the ?records :of ?slot :is ?record})]
                             ... ?premise
                             ({:subject ?subject :rank ?rank} entity/from ?slot)))
                   (syntax (concept (?subject ?relation ?record)
                             ... {?key ?attribute}
                             (_ claim/max {:the ?ranks :of ?subject :is ?rank})
                             ({:subject ?subject :rank ?rank} entity/from ?slot)
                             (_ claim/one {:the ?records :of ?slot :is ?winner})
                             (?winner = ?record)))}
         :name :max-field})

; As above, a field written `(min ?rank)`: the concept reads the least
; rank, `claim/min`.
(deduce {:when   #{(expand (concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (:keyword ?relation)
                   ({:relation ?relation :record ?value} syntax/min-field
                    [?rank ?record ?ranks ?records])}
         :assert #{(syntax (deduce* [(_ claim/many {:the ?ranks :of ?subject :is ?rank})
                                     (_ claim/many {:the ?records :of ?slot :is ?record})]
                             ... ?premise
                             ({:subject ?subject :rank ?rank} entity/from ?slot)))
                   (syntax (concept (?subject ?relation ?record)
                             ... {?key ?attribute}
                             (_ claim/min {:the ?ranks :of ?subject :is ?rank})
                             ({:subject ?subject :rank ?rank} entity/from ?slot)
                             (_ claim/one {:the ?records :of ?slot :is ?winner})
                             (?winner = ?record)))}
         :name :min-field})

(deduce {:when   #{(expand (concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (:relation ?relation)}
         :assert #{(syntax (claim (?relation ?value)
                             {:the ?relation :cardinality :one}))
                   (syntax (deduce {:when   #{... ?premise}
                                    :assert #{(?subject ?relation ?value)}
                                    :name   ?relation
                                    ... {?key ?attribute}}))}
         :name   :concept})

; A short name, `:grocery/item`, derives into the claim of that name
; declared for it, or, where none is, into the claim it infers for
; itself, its record typed by its premises (`document.rs`).
(deduce {:when   #{(expand (concept (?subject ?relation ?value)
                             ... {?key ?attribute} ... ?premise))
                   (:keyword ?relation)}
         :unless #{(:relation ?relation)}
         :assert #{(syntax (deduce {:when   #{... ?premise}
                                    :assert #{(?subject ?relation ?value)}
                                    :name   ?relation
                                    ... {?key ?attribute}}))}
         :name   :concept})

; Any other fact as its head is refused: a concept derives one relation
; of one subject.
(deduce {:when   #{(expand (concept ?head ... _)) (:fact ?head)}
         :assert #{(refusal ?head "is no head of a concept: it is one relation of one subject, `(?t :todo/card {:title ?x})`")}
         :name   :concept})

; A view is written with a display macro, `(view/html head premise…)`,
; built into the analyzer: it checks the markup and the handlers of its
; display and expands to a `concept` (`phase/view.rs`).

; A concept's relation is a claim declared for it, or written in full
; in its head: a `deduce` says no `:the`. (A key a form
; leaves out matches a variable, so the test says it is there.)
(deduce {:when   #{(expand (deduce {:the ?the ... _})) (:keyword ?the)}
         :assert #{(refusal ?the "follows `:the`, and a concept or a view says `:the` nowhere: its relation is a claim declared for it, or written in full in its head, `(?item :demo.grocery/item {…})`")}
         :name   :the})

; A send a rule concludes, `(:grocery/toggle {:item ?item})`, its name
; and its payload: the fact of the invocation, an entity derived from
; the relation and the payload, and that derivation among the premises.
; A send held in markup, a handler, is written so where the form is
; expanded (`expand.rs`, "Not a rule about syntax"). A rule that wants
; the invocation writes the derivation and the fact itself. The payload
; is a record, read as the call of its fields, `{... ?fields}`, a
; variable bound to one, or any other value: a fact of any claim
; written with no entity is the fact of the entity its relation and
; value derive.
(deduce {:when   #{(expand (?core {:assert #{(?relation {... ?fields}) ... ?head}
                                   :when   #{... ?premise}
                                   ... ?keys}))
                   (:keyword ?relation)}
         :assert #{(syntax (?core {:when   #{... ?premise
                                             ({:relation ?relation :payload {... ?fields}}
                                              entity/from ?invocation)}
                                   :assert #{... ?head (?invocation ?relation {... ?fields})}
                                   ... ?keys}))}
         :name   :send})
(deduce {:when   #{(expand (?core {:assert #{(?relation ?payload) ... ?head}
                                   :when   #{... ?premise}
                                   ... ?keys}))
                   (:keyword ?relation) (:variable ?payload)}
         :assert #{(syntax (?core {:when   #{... ?premise
                                             ({:relation ?relation :payload ?payload}
                                              entity/from ?invocation)}
                                   :assert #{... ?head (?invocation ?relation ?payload)}
                                   ... ?keys}))}
         :name   :send})
(deduce {:when   #{(expand (?core {:assert #{(?relation ?value) ... ?head}
                                   :when   #{... ?premise}
                                   ... ?keys}))
                   (:keyword ?relation)}
         :assert #{(syntax (?core {:when   #{... ?premise
                                             ({:relation ?relation :payload ?value}
                                              entity/from ?invocation)}
                                   :assert #{... ?head (?invocation ?relation ?value)}
                                   ... ?keys}))}
         :name   :send})

; `(unless premise…)` among the premises: what must not hold, the core
; form's `:unless`.
(deduce {:when   #{(expand (?core {:when   #{(unless ... ?not) ... ?premise}
                                   :unless #{... ?unless}
                                   ... ?keys}))}
         :assert #{(syntax (?core {:when   #{... ?premise}
                                   :unless #{... ?unless ... ?not}
                                   ... ?keys}))}
         :name   :unless})
