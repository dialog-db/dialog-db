# Relations: journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | Concepts and queries overlap; the maintainer finds the pair one abstraction too many and sketched a language of declared attributes, queries, `deduce` and `assert`, in two spellings. The current code handles a reverse lookup and a nested concept (run 2026-12-04). | **Describing.** The situation and the sketches are written down. No problem statement, no second approach examined. |
| **Agenda** | What two definitions under one name mean to a call that leaves the value unbound, when they differ by the value's shape and not by a constant. What a command's subject is. Whether a rule is ever disabled by anything but its own retraction. What the change costs: one fixture ported as a spike. | Ask the first agenda question. Then state the problem, write one library both ways with what each stores, and port one fixture. |

## Open, to think through before a direction is chosen

- **A layer chosen at run time for a fact that has an entity.** The
  maintainer, 2026-12-04: for a command the layer can be the subject;
  "for non command it's less obvious and needs some thought". A subject
  and a value leave no place for a third thing. Candidates, none
  examined: a wrapper on the value at the read and write,
  `(?note :note/text (in ?layer ?text))`; the layer as a scope around
  several relations, `(in ?layer (?note :note/text ?text))`; the layer
  as part of the subject, `([?layer ?note] :note/text ?text)`. The
  library port lists where the libraries need it.
- **Picks.** Whether a pick is ever a property of the claim, or always
  of the read.
- **Several definitions under one name.** Queries add up as rules do;
  views must not, and only the renderer in use is computed.

## Hypotheses about the problem (none tested)

- A concept braids three things: declaring attributes, a read pattern,
  and a write shape. Each is needed; the braid is what costs.
- Labels exist only because a group has several fields. A relation of a
  subject and a value needs none, and the label-order machinery goes.
- Authors cannot tell when to write a concept and when a query.
- Partial concepts are the symptom of declaring a group where a read
  wanted a subset.

## 2026-12-04, Describing: second thoughts about concepts

**Asked.** What made him doubt concepts. Answer in the top story's
description, quoted. Seven objections to the first sketch were put to
him; his answers are in [sketches.md](sketches.md).

**Learned.**

- "A query has one body" (2026-12-02) was about conjunction. Two
  definitions under one name that differ in a head constant are a
  disjunction, and a call that fits both is meant to take both. The
  notation at `7aea9d73` refuses that call (`Error::Several`). That is
  this session's reading built yesterday, and it is wrong against this.
- The current notation accepts a concept whose own entity is the value
  of a line (a reverse lookup), given a cardinality on that line, and
  writes and reads it. It accepts a concept that applies another, and
  its canonical form keeps the inner one by name.
- Rule skipping by a retracted concept may not be wanted at all: "maybe
  we don't need to disable by attribute not sure".

**Decided.** Nothing. Stored definitions holds piece 2 until this topic
has a direction.

## 2026-12-04, Describing: the maintainer's answers to the port's findings

**Asked.** The port's "does not fit" list, item by item. The answers as
given (maintainer, 2026-12-04):

- **A relation named by data.** "This can name a query instead, in fact
  I'm even considering renaming query to concept but that is a nuance."
- **Reading another branch or space.** "In practice we don't really do
  cross branch / repo views so I think we should be able to transition
  without this."
- **A command as one record value.** "Commands as set of facts always had
  problems because two commands may end up with a same shape and then
  they are exactly the same. I think this move makes them more nominal
  which I think is a good thing." Whether the palette should hang state
  and metadata on a command at all is open: "What if it did not do that?
  Could it be better?"
- **Two commands sharing attributes.** Asked how deliberate it is.
- **Overriding a view.** "Maybe they can be separate thing from queries
  or maybe we could have multiple views and it's just renderer known
  which one to pick."
- **Short names collide.** "We had problem already and now it's more
  obvious. Same name meaning different things is not great."
- **Tree-inspector's 16 fields three times.** Not a reason to keep
  concepts: "you could deduce struct in one place and then reuse it."
- **Descriptions.** "I was expecting that comments on the forms would
  fill that purpose." Look at what Datomic does.
- **Two definitions per model with a view.** "Not really, you don't have
  to view necessarily."
- **Collections.** His form, which is also the port's (notebook.clj,
  proposed item 7):
  `(claim (entity :notebook/block {position: entity}) {:the :app.notebook :cardinality :many})`.

**Learned.**

- The supervising session's summaries of the port left out the keyed
  collection (proposed item 7, 9 reads and writes in notebook) and the
  directory with a constant subject (item 9, 12 views). Both were in
  FINDINGS.md and neither was put to the maintainer.
- The two shared-attribute cases read from the source's own comments, not
  from the Rust handlers: `space/enable-sync` says it shares
  `space/create`'s attributes "deliberately" so `CreateSpaceHandler`
  serves both (the create no-ops, the attach runs);
  `tonk:new-agent-invite` carries `agent-handoff`'s `time` plus `fresh`,
  so one post matches both shapes and the worker tells an explicit
  request from an automatic one by `fresh`. With nominal commands the
  first is one command posted from two places and the second is one
  command with an optional member.
- Tree-inspector's repetition exists because its element reads derived
  attributes by name (`concepts.js`). A query whose value is the
  resolver's record bound to one variable names no field.
- "Command entity" was two things in the findings: the entity of the
  command's definition (palette words, field roles) and the entity of one
  invocation (receipts, `intent/answer`).

**Decided.**

- Cross-branch and cross-space reads are out of scope for the transition
  (maintainer). 23 uses in the libraries have to be rewritten or dropped.
- Commands are nominal: one relation per command, not a set of field
  attributes (maintainer, as a direction; the palette and receipts are
  open under it).
- A value may name a query, and that is how a relation named by data is
  read (maintainer). The form that calls it is not designed.
- The tree-inspector repetition and "two definitions per model" are not
  problems for the notation to solve.

Not decided: the palette's fills and receipts; whether a view is its own
form; what `:cardinality` means on a keyed collection; where a
description is stored; what happens when two claims give one short name
two attributes.

## 2026-12-04, Describing: commands, continued

**Asked.** Whether `:cardinality` on a keyed collection is per key.
Maintainer: "that framing makes sense it's like does assertion in the
same position succeeds existing row or just adds a new one."

**Learned.** The maintainer doubts minting: "It made sense in the version
where commands were concepts so entities were derived from it's data.
When things are defined as claims that does not seem to make sense."
He asks for the whole of one palette command, and for suggestions more
than questions.

**Decided.** `:cardinality` on a keyed collection is per key
(maintainer). Not decided: the command sketch added to sketches.md, which
is the supervising session's opinion.

## 2026-12-04, Describing: invocation settled as a direction; routes sketched

**Asked.** The maintainer on the open points of his invocation sketch.

- `:perform!` is `:in :control`: "I forgot to add this."
- Attributes on a definition "will be assigned to the entity after it's
  created and they are not part of it."
- Parentheses for several values of one attribute: "that is what I meant
  although I can't say that I like it. What if I wanted it be an actual
  list."
- A relation in a variable: "attributes already are required to know only
  one component out of three so two variables seems fine."
- `rename` and `retitle` in his sketch are one command, a slip.
- He asks for routes to be sketched, and: "before we jump implementing
  this, we should also evaluate with haiku models to test that they are
  able to make sense of it."

**Learned.**

- The engine already reads a fact with the attribute in a variable
  (`the: Term<Relation>`, `attribute/query/all.rs`) and already has keyed
  collections (`The::Collection`, `attribute/descriptor.rs`). Not read:
  what an inductive rule over a variable attribute costs per commit
  (`concept/query/affected.rs` says such a read can be affected by any
  cell).
- The supervising session was wrong that the router needs a relation in a
  variable. A route's page is a computed relation, which no scan finds;
  the router can subscribe to a stored definition by its entity instead.

**Decided.** Definition attributes are not part of identity (maintainer).
`:perform!` is transient (maintainer). Not decided: the routes sketch;
how several values of a definition attribute are written (the guide
draft uses one `[…]` and lets the attribute's claim say whether that is
many values or one list).

A first round of Haiku tests runs against `haiku/guide.md`.

## 2026-12-04, Describing: Haiku, round one

Four tasks, one run each, Haiku given only `haiku/guide.md`. No baseline
in the current notation yet, so these are first signals.

| task | result |
|---|---|
| explain a library | cardinality and definition attributes right; took a fact in an `assert` rule's list for its premise; could not say what a repeated invocation does or which facts are kept |
| extend a library | command, rule with receipt, offer and page all of the right shape; wrote `(option ?due)` in a query's head |
| write a bookmarks library | every form of the right shape; one bookmark per URL through `entity/from`; split the optional title into a second rule; wrote `(option text)` in a command's record type |
| find 7 planted mistakes | 7 of 7, none false |

All four said the guide does not state which part of `assert` is the
condition. Three wrote or asked about `option` somewhere the guide does
not show it: a query's head, a command's record type, markup. Three
noted `:command/status` has no claim and that `:palette/role` lists no
slots. One could not find how to offer a command on every page, or what
subject a query about a value (a tag) should have.

`haiku/todo.clj` is a whole todo list for the maintainer to test with
other agents.

## 2026-12-04, Describing: `assert` and `assert*`; Haiku, round two

**Asked.** The maintainer corrected the guide's rule form: `assert` takes
one head (one subject, one or more relations), then attributes, then
premises; `assert*` takes a list of heads. His example reads `:invoke!`
directly and writes `({…} entity/from ?todo)`, record first. He asked
for these fixes and guide improvements before trying a `:when` keyword.

**Learned.** Round two: the same four tasks, one run each, Haiku given
only the revised guide. Still no baseline in the current notation.

| task | round one | round two |
|---|---|---|
| explain a library | misread a rule's head as its premise | every answer right, including which part of a rule is the condition |
| extend a library | right shape; `option` in a query's head | right shape; `option` only in the premise; added `:route/path` to an offer |
| write a bookmarks library | right shape; `(option text)` in a payload | right shape; `assert` and `assert*` each used where they fit |
| find planted mistakes | 7 of 7 | 8 of 8, including a receipt written as a premise and two heads given to `assert`; two more found that were not planted |

No run in round two confused a head with a premise; in round one all four
flagged it.

Questions the runs raised that are about the notation, not the guide:

- A read of a many-valued relation gives a row per value. Nothing
  collects them into one record (a card "with its labels").
- A path capture is text. Nothing says a capture is an entity.
- Markup has no way to say what an absent value renders as.
- A comment above a form and `:description` both describe it.
- Whether `:name` is unique, and whether a rule's name shares a space
  with relation names.
- Whether a command's payload may have a member that is left out. Asked
  in both rounds.
- A rule's head with a variable that has no value: is that fact skipped,
  or the whole rule?
- How an offer is tied to a page: one run added `:route/path` to it.

**Decided.** `assert` and `assert*` as above (maintainer). `:when` is not
tried: round two gives no reason to. The supervising session put a
rule's attributes after its heads in `assert*`, where the maintainer's
sample had them before; not confirmed.

## 2026-12-04, Describing: optional, collecting, descriptions, reserved names

**Asked.** The notation questions the Haiku rounds raised. The
maintainer's answers:

- **Collecting many values:** "We have (distinct ?todo) for this in the
  query." The notation branch has it as a term of a read,
  `(todo/tag ?t tag: (distinct ?tags))` (`expand/query.rs`), in a query
  only.
- **A head with a variable that has no value:** "If premise does not bind
  variable rule does not deduce / induce it's conclusion. If premise
  binds optional head should be optional also and it should not compile
  on mismatch. If head is not optional and you put (option ?foo) and foo
  in body is optional with none than that specific head relation is not
  asserted. If some then asserted."
- **Markup for an absent value:** "Outmost element referring to optional
  with none is omitted, it's like repeat with cardinality 0."
- **Comment or `:description`:** "Either, comment is sugar for it."
- **A command's payload may have an optional member:** "Sure why not."
- **`:invoke!` and `:perform!`:** "`:invoke!` means command was invoked,
  `:perform!` means it's scheduled, kind of like spawning a task. Perform
  is when you have task and it has status, whereas invoke is attempt to
  start task."
- **The palette:** deferred. "This is mixing up tonk's command palette
  stuff with just commands."
- **Reserved names:** "un-namespaced attributes are reserved by runtime
  meaning user space can't define them."
- **Rules named in the head:** his sketch,
  `(assert (?todo :todo/add! {:todo/title ?title :todo/status :todo}) …)`,
  offered with "I don't know if it makes sense at all."

**Learned.**

- The guide's line "`option` is written only in a premise" was wrong by
  the maintainer's rule: an optional variable is written `(option ?x)` in
  the head too, and a head that uses it bare does not compile. Three
  pilot readers wrote `option` in a head unprompted.
- K1 and K2 on `research-data` already compared `when` with premises
  after the head: no difference for one head, all of it in several
  heads. The pilot's two rounds were not run to that standard and are
  written up as a pilot (`rounds/pilot.md`).
- K3 (`rounds/k03.md`): told what a rule's name is, 5 of 5 on every task
  for both the `:name` attribute and the name in the head. The
  supervising session's predictions that the head form would lose
  readers were wrong.

**Decided** (maintainer): the six answers above from "collecting" to
"reserved names". So `:name`, `:description`, `:the`, `:cardinality`,
`:in`, `:invoke!` and `:perform!` are the runtime's, and a library's
relations and definition attributes carry a namespace. Not decided:
whether a rule is named in its head; K4 tests it untold.

## 2026-12-04, Describing: a rule is named by an attribute

**Asked.** Which reading the maintainer intended for a rule named in its
head: the name labels the rule, or the name is a relation a fact is
stored under.

**Learned.** K4 (`rounds/k04.md`): shown three rules and told nothing,
0 of 5 readers of the head form read it as the first reading, and 5 of 5
readers of `:name` read their rules as meant. The maintainer intended
the first reading, and of the head form: "that is the problem with a
form, we should really drop it." He had found it unintuitive himself.

Also from him: `entity/from` turns a value into an entity, which gives a
query about a plain value (a tag) an entity for its subject. It does not
turn the text of a URL capture into the entity that text names; that is
still open.

**Decided.** A rule is named with `:name`, an attribute on its
definition. The head form is dropped (maintainer, on K3 and K4). A
query's subject stays an entity; `entity/from` makes one from a value.

`haiku/guide.md` is rewritten to today's decisions: `:name`, `option` in
heads, `distinct`, the runtime's un-namespaced names, an optional member
of a payload, markup that leaves out an element with no value, and the
palette removed.

## 2026-12-04, Describing: a capture is read as a literal; a baseline against today's notation

**Asked.** How the text of a URL capture becomes the entity it names.

**Learned.** The maintainer: add `entity/parse`, and also "it's possible
to just write todo:1 without having to make a string so not sure why
not do that". So the capture is not text to be converted: it is read as
a literal, the way the same characters are read in a document, and
`todo:1` is an entity.

A to-do library in today's concept notation was written and run through
the analyzer on `feat/notation-poc` (`7aea9d73`): accepted, and it
behaves as meant. Three things the worker met on the way, each possibly
a defect of that branch and none yet reported upstream:

- a write of one attribute without `as:` and `cardinality: :one` is
  accepted and does not replace the old value, with no diagnostic;
- `(:id todo title: "Milk")` addresses nothing and says nothing; the
  form that works names the attribute's namespace, `(:id app.todo …)`;
- inside a rule's write, an enum's cases and a value's type are not
  checked: `:finished` or `"done"` is stored as a status.

**Decided.** `entity/parse` exists, text to the entity it names
(maintainer). A capture in a path is read as a literal (maintainer). The
supervising session's addition, an opinion and not confirmed: where a
capture reads as more than one kind of value, the page's use of it
decides.

K5 (`rounds/k05.md`) compares the two notations on the same library and
tasks; criteria and predictions are written before the run.

## 2026-12-04, Describing: K5, the baseline, is a tie

**Learned.** K5 (`rounds/k05.md`): the same to-do library and tasks in
today's concept notation and in the relation notation, five Haiku
readers each. 5 of 5 for both on what is kept after a command, on
writing a rename rule, and on declaring a command with its rule; the
concept answers were accepted by the analyzer and behave as meant. The
supervising session had predicted 3 of 5 for the concept notation on
the two writing tasks.

The fifth task, an optional value in a derived relation, was not a fair
comparison: the relation file showed `option` and the concept file
showed no form for it. Today's notation has one, a `concept` over a
concept; a `rule` with an optional field in its head is refused.

All five relation readers read the due date with `(option ?d)` and
wrote a bare `?d` in the head, which the rule decided earlier today
refuses.

**Decided.** Not decided. The round gives no evidence that the relation
notation is easier for a small model on these tasks; the reasons for it
are the others (nominal commands, one fact shape, attributes on a
definition). Open for the maintainer: whether a head must repeat
`(option ?x)`, given that no reader wrote it untold.

## 2026-12-04, Describing: `distinct` in the head; what a command is

**Asked.** After K5: whether a head must repeat `(option ?x)`.

**Learned.** The maintainer, on K5's report:

- "I would put distinct in the head also." A variable gathered with
  `distinct` is written `(distinct ?tags)` in the head, as an optional
  one is written `(option ?due)`. The head then says of each member
  whether it is one value, perhaps none, or a set.
- A command is not "a claim whose subject is `:invoke!`, in
  `:control`", as the guide had it: "it could be on any entity really
  it's just there is a builtin for performing claims asserted on
  :invoke! entity". And the layer "is not required to be :control but
  in practice that is where you'd want them to go."

So there is no kind of thing called a command. There are claims, and
rules that read them. `:invoke!` is an entity the runtime provides, and
the standard library's rule schedules a task for what is asserted on it.

**Decided** (maintainer): `distinct` in the head. A command is any
claim rules read; `:invoke!` is a provided subject with a rule behind
it; `:in :control` is the usual choice and not a requirement.

**Open.** His question, what happens when a reader does not write
`(option ?due)` for a member that is optional. The supervising
session's proposal, an opinion: `option` belongs to the read, not to
the member. A member not named is not read. Named bare, `:due ?due`,
it is required and a row without it does not match. Named
`:due (option ?due)`, every row matches. This is how a plain relation
already reads, so a query's record and a command's payload read the
same way. It is not a compile error in a premise; it is one only in a
head, where a bare variable that a premise bound with `option` could
have nothing to say.

## 2026-12-04, Describing: a bare optional in a head fails, and the refusal says what to write

**Asked.** Whether a head must repeat `(option ?x)`, given that in K5
no reader wrote it untold, or whether a bare variable there should take
its optionality from the premise.

**Decided** (maintainer): "we should fail and compiler should explain
what to do." A head that names bare a variable its premises bound with
`option` or `distinct` does not compile, and the diagnostic gives the
form to write. A draft of it, the supervising session's:

    ?due may have no value: (?todo :todo/due (option ?due)) reads it
    with `option`. Write `(option ?due)` in the head as well, and the
    head leaves it out where there is none; or read it without
    `option`, and only to-dos that have one match.

Whether a diagnostic of this kind is enough for a reader who was not
told is a hypothesis, not a fact: K5 shows only that the reader writes
the bare form first. It would be confirmed by a round that gives
readers the refusal and asks for the correction.

## 2026-12-04, Describing: `option` belongs to the read; the builtin rule revokes the invocation

**Decided** (maintainer, "that matches my expectations also"): `option`
belongs to the read, not to the member. A member not named is not read;
named bare it is required, and a row without it does not match; named
`(option ?x)` every row matches. A stored relation, a query's record
and a command's payload all read this way. A bare read of an optional
member is a filter in a premise and a refusal only in a head.

**Learned.** Asked whether a task stays scheduled when an `:invoke!`
claim is not `:in :control` and so stays stored, the maintainer: "No
builtin rule revokes where it asserts perform!" Read by the supervising
session as: the standard library's rule retracts the `:invoke!` fact
where it asserts the `:perform!` one, so an invocation is consumed
whichever layer it was claimed in, and nothing keeps re-scheduling it.

**Open.**
- How a rule writes a retraction. Nothing sketched so far has a head
  that revokes.
- Whether a rule that reads `:invoke!` directly (the example's
  `:todo/mark-done`) still sees the invocation the builtin rule
  revokes. The supervising session's expectation, an opinion: yes, both
  rules react to the same assertion, and the revocation is what the
  commit leaves behind.

**Decided** (maintainer, same day: "Yes it's datalog"): a rule that
reads `:invoke!` directly still sees an invocation the builtin rule
revokes. Rules do not run in an order; all react to the same assertion,
and the revocation is what the commit leaves behind.

**Learned**, on how a rule writes a retraction: the notation branch
(`feat/notation-poc`, `7aea9d73`) has three spellings today.
`(retract A premises…)` and `(rule (retract A) premises…)` take a fact
back while the premises hold, and `(rule (all (assert A) (retract B))
premises…)` does both in one rule (`rust/dialog-notation/src/expand.rs`,
`tests/fixtures/notebook.clj`). It refuses the one the builtin rule
needs: a rule that retracts a command is `Error::Unsupported`,
"retracts a command: what that means is not decided"
(`src/primitive.rs`).

So the relation notation needs `retract` as the mirror of `assert`, a
way to do both in one rule, and a meaning for retracting a transient
fact. Proposed by the supervising session, not decided: `(retract head
premises…)` beside `assert`, and a `(retract …)` head allowed in the
list of `assert*`. Retracting a fact that is `:in :control` does
nothing, since it is not kept; retracting one that is stored removes
it.

## 2026-12-04, Describing: several definitions of one query; a query in a rule's premises

**Asked** (maintainer). Whether several queries of one name conjoin or
are alternatives, his leaning being that they conjoin, and if so what
happens to two concurrent views. And whether a rule's premises may read
a query.

**Learned.** The guide says today "several queries with the same
relation name in their heads all contribute rows", which is the
alternative reading; nobody decided it. The notation branch at
`7aea9d73` keeps a query under its signature and lets a later
definition of the same signature supersede the earlier (commit title;
the behaviour was not run here).

**Proposed** by the supervising session, an opinion, not decided:

1. Definitions of one name conjoin: they are joined on the subject and
   on any member both give, and each adds its own members to the record.
2. A read joins only the definitions that give a member it names, so a
   definition added elsewhere never takes rows away from a reader who
   did not ask for its members.
3. Two definitions that give the same members are not joined, which
   would answer only where they agree. The later supersedes the earlier,
   as on the branch, and the compiler says so.
4. Alternatives are written inside one definition, with an `or` premise.
5. Two views at once are two names, or one keyed member
   (`{keyword entity}`), and the host follows the definition a route
   matched, not the name.
6. A rule's premises may read a query. A rule whose head feeds a
   gathering (`distinct`, a count) that it reads is refused.

**Open.** All six, with the maintainer.

## 2026-12-04, Describing: definitions of one query are alternatives

**Asked.** Whether the supervising session's reading of "conjoin" (each
definition adds members, definitions join) was the maintainer's.

**Learned.** It was not. He had in mind the same head with different
bodies, and "I actually meant more like they are disjuncts. I also
think that may be a better option. If you want to have intersection
you can define third one that intersects." Of definitions that add
members to one record: "not something I had in mind", and not opposed
"as long as it does not turn into large dev effort".

**Decided** (maintainer): several definitions of one query are
alternatives. Each contributes its rows, as clauses of one predicate
do in Datalog, and as the guide already says. A join of two queries is
a third query that reads both.

**Withdrawn**, from the proposal of the entry before: points 1 (join),
3 (supersede) and 4 (an `or` premise as the only way to say either).
Point 2 needs nothing: a read matches the rows that have the members
it names, whichever definition gave them. Extending a record from
another definition is not taken on; the third query covers it.

**Follows, not yet confirmed.**
- Two definitions of one page's view are two rows, so two views exist
  at once. The host follows the definition a route matched.
- An override cannot be made by adding a definition, since adding only
  adds rows. It is made by retracting the definition replaced.
  Definitions are stored, and the notation branch has `(retract
  rule:…)` for a stored rule's entity (`src/expand.rs`).
- The notation branch's head commit goes the other way for queries: a
  later definition of a signature supersedes the earlier (commit title
  of `7aea9d73`, branch `notation/no-query-union`; not run here).

**Open.** Whether a rule's premises may read a query (point 6).

## 2026-12-04, Describing: the word for a derived relation does not change how it is read

**Asked** (maintainer). "Should query be called a concept?"

**Learned.** K6 (`rounds/k06.md`): the same file with `query`,
`concept` or `derive` as the word, nothing said about what the form
does, five Haiku readers each. 5 of 5 on every task for every word. The
supervising session had argued against `concept` and predicted its
readers would take the derived fact for stored; none did. Counted after
the run and so only a lead: 5 of 5 `query` readers said they were
unsure how `query` relates to `select`, against at most 1 of 5
`concept` readers.

**Decided.** Not decided; the maintainer's to choose. The supervising
session's remaining objection to `concept` is an opinion and untested:
a reader who knows today's notation, where a concept declares stored
attributes, may carry that meaning over.

## 2026-12-04, Describing: the maintainer leans to `concept`, and to a view as its own form

**Learned.** After K6 the maintainer: "I'm leaning toward calling it a
concept and for making view into a separate thing mostly because
concepts would offer alternatives and views would be defined on
concepts basically and you'd have only one of certain kind".

So two kinds of definition with two rules for several of them.
Concepts of one name are alternatives: each adds rows. Views are one
per concept and kind: a second of the same kind replaces the first.
That answers the override left open earlier today without a
retraction.

Today's notation has no such form. A view there is a premise, `(view
?x markup)`, inside a query whose answer is the markup, and views
compose by one query reading another's answer with `distinct`
(`rust/dialog-notation/tests/fixtures/notebook-views.clj` on
`feat/notation-poc`).

**Decided.** Not decided; a leaning. A sketch of it by the supervising
session is in `sketches.md`, with what it leaves open.

## 2026-12-04, Describing: a view's kind is a member of its head

**Learned.** The maintainer did not like the kind being an attribute
where a view is defined and an argument where it is placed, and
sketched instead a view whose head is a record with the markup under
`:html` and the variant under `:show` (`sketches.md`, verbatim). A view
is then read as any relation is, and the definition and the read spell
the variant the same way. His sketch gives a view premises, so the
supervising session's "a view has no premises of its own" is dropped,
and with it the question of how a repeat is written: the premises give
the rows and `... ?x` places them.

**Open**, with the supervising session's suggestion for each, none
confirmed:

- What makes two views the same view, so that the second replaces the
  first: the head with its variables left out, that is the name, which
  members it has, and the constants among them. `:show :card` and
  `:show :row` are two views; two definitions with `:show :card` are
  one, and the later stands.
- A read that does not name `:show` is not constrained by it and gets
  every variant, as with any member.
- The order `... ?todo` places things in. The premises give a set. For
  an ordered list the spread takes an entry of a keyed collection,
  `... {?position ?todo}`, and places by key, as today's notation does.
- In the sketch `:todo/list` is both the stored relation from an item
  to its list and the name of the view of a list. Taken for a slip.

## 2026-12-04, Describing: a view and a relation under one name

**Learned.** The name used twice in the maintainer's view sketch was
not a slip: "overload was deliberate and idea is that if you don't
destructure it will not match, but I suspect there might be issues
with that". So `(?item :todo/list ?list)` reads the stored relation,
and `(?list :todo/list {:html ?v})` reads the view.

The issues the supervising session finds, if this is a rule about what
matches:

- A bare variable does bind a whole record elsewhere. The builtin rule
  for commands reads `(:invoke! ?name ?payload)` and the payload is a
  record. "A bare variable does not match a record" would break it;
  "does not match a view's record" is a special case of matching.
- By the decision that definitions of one name are alternatives, a
  bare read of `:todo/list` would get the items' lists and the lists'
  view records together, of two types. Keeping them apart by what fits
  is resolution by type, with the diagnostics that brings.
- Anything that follows the name, a subscription or what wakes a rule,
  follows both.
- One word then means an item's list on an item and a list's view on a
  list. The maintainer of colliding short names on 2026-12-04: "Same
  name meaning different things is not great".

**Proposed** by the supervising session, an opinion: make it a rule
about names, not about matching. Views are named apart from relations.
A read is of a view exactly when its record names `:html`; any other
read never sees a view. Then nothing is resolved by type, a bare
variable keeps its meaning, and the two never mix. What it does not
answer is the last point, which a round of readers can test.

**Decided.** Not decided.

## 2026-12-04, Describing: alternatives for naming a view

**Asked** (maintainer). For alternatives to the overload.

**Proposed** by the supervising session, three, in `sketches.md`:
A, the name rule of the entry before; B, `:html` as a keyed collection
from a view's name to markup; C, a view as a concept whose value is
markup, under a name of its own.

The supervising session's pick is B, an opinion. "One of a kind" is
then a rule already decided, `:cardinality :one` per key of a keyed
collection, and not a new rule about views. A view's name is a key and
not a relation, so it can be the word a relation also has without the
two meeting. The definition and the read are spelled alike. Another
medium is another relation. What it costs: the variant is part of the
key (`:todo/card`, `:todo/row`) and not a member beside the markup, and
`:html` is one more name the runtime reserves.

**Open.** Which; and under B, what stands when two definitions give
one subject the same key (suggested: the later definition's, for that
subject only, so that definitions for different subjects stay
alternatives).

## 2026-12-04, Describing: what a view is of, and what its parameters are

**Asked** (maintainer). He likes B and C as simpler, and has two things
he cannot reconcile with them, which is why he had reached for the
overload. In a space he wants to list the concepts and their views; in
Tonk views are defined for concepts, so that list exists. With a view
that is a rule over premises, it is not plain what a view is a view
of, or which views exist for an entity. And a view in B or C takes no
parameters, nor is it plain what could be one. He is not sure either
is a real problem.

**Reasoned**, by the supervising session; opinions, none tested:

- Which views exist for an entity is not a problem. It is a read,
  `(?e :html {?name _})` in B, and it answers the views whose premises
  hold of that entity, which a list by declared type cannot.
- The list of concepts and their views is a real need and does not
  need the notation to change. A definition is stored, and what a view
  requires of its subject can be read off its premises and stored as
  facts about the definition: the relations its subject is read
  through. It is always possible to say, but the answer is not always
  one concept: in his sketch the list's view requires only that its
  subject be the value of some item's `:todo/list`. A one-to-one list
  needs a rule that a view reads exactly one concept of its subject,
  which is the "two definitions per model" the port found and he did
  not want forced.
- Parameters are a real gap in B and C, and his record head closes it.
  A view's parameters are the members of its head other than the
  markup. A reader may constrain any of them. A member no premise binds
  must be given by the reader, which the compiler can tell.

**Proposed.** His sketch without the overload: a view has a name of
its own, a record for its value with the markup under `:html` and its
parameters beside it, and sharing a name with a relation is refused.
The compiler stores, for each view, what it reads its subject through,
its members, and which of them a reader must give.

**Decided.** Not decided.

## 2026-12-04, Describing: a view is named `…-view`; choosing between media

**Learned.** The maintainer:

- "In rules we require that no parameter is required to find matches, I
  think we do the same for queries / concepts but if we are not we
  could do that". So a view has no member its reader must give; every
  variable of a head is bound by its premises. The supervising
  session's "a member no premise binds must be given by the reader" is
  withdrawn. A reader may still constrain any member.
- "I think B or C is the way to go", with the relation named "something
  like `:todo/card-view`". The overload is dropped.
- Which views are a concept's can be told apart by whether a view is
  outermost or placed inside another.
- "We also need some way to pick between :html and :tui views so we
  could have both defined but then use one that is relevant for us".

**Decided** (maintainer): no overload; a view's relation has a name of
its own, by convention ending `-view`; every head variable is bound by
premises, in a view as in a rule.

**Proposed** by the supervising session for choosing a medium, an
opinion: the medium is a member of the view's value.

    (view (?item :todo/card-view {:html [:li …]}) premises…)
    (view (?item :todo/card-view {:tui  [:row …]}) premises…)
    (?item :todo/card-view {:html ?todo})

A read matches the rows that have the members it names (decided
earlier today), so a host that reads `:html` never sees a `:tui` view
and nothing new is needed to choose. One of a kind is then one per
name, medium and subject. B says the same the other way round, with
the medium as the relation and the name as the key; the member form
leaves room for other members beside the markup, such as one a parent
sorts by. How the terminal work on `dialog-tui` chooses a view today
was not read.

## 2026-12-04, Describing: the earlier plan for media, found again

**Asked** (maintainer). Whether two definitions of one view with
different members, `{:html …}` and `{:tui …}`, is the overload again,
and whether the plan made in the earlier thread is captured anywhere.

**Learned.** It is the overload again: two shapes under one name, told
apart by which member a read names. And the plan was not in this
topic's files; the supervising session proposed without searching the
earlier thread's transcript first. What the maintainer said there
(`human.md` in the thread storage, 2026-12-01 and 2026-12-02):

- "I expected that html views and tui views would use different facets
  kind of how in tonk we have `ui` for html and I imagined `tui` for
  console based views. That is to say two would probably have
  different set of components and events".
- "I'd have parameter so it appears as constant in the head e.g.
  (query (todo/row ?t is: ?row display: :tui) and root view could then
  thread display value through".
- "If we define view so it also takes display parameter that would
  make forgetting difficult and cause compile errors when forgotten".
- "I assume that queries with different constants like we did for
  `display: :tui` do represent different queries as opposed to same
  one." And: "same name could point to the multiple different concepts
  with different signatures and we should be able to disambiguate by
  signature. New concept with the same exact signature supersedes the
  old one".
- A premise `(= ?display :tui)` is lifted into the head, through
  several steps of assignment, so that the spelling does not change
  what a definition is.
- "Point is you discover what views exist for which concept allowing
  us to list them".

**Proposed**, the earlier plan in today's notation: every definition of
a view has the same members, the markup and `:display`, and they
differ by the constant.

    (view (?item :todo/card-view {:display :html :is [:li …]}) premises…)
    (view (?item :todo/card-view {:display :tui  :is [:row …]}) premises…)
    (?item :todo/card-view {:display ?display :is ?todo})

One shape, so nothing is told apart by shape. A view is one of a kind
by its name and the constants of its head; the same again supersedes.
A read of a view that does not name `:display` is refused. The host
reads with the display it has a renderer for.

**Withdrawn.** The medium as a member key (`{:html …}` and `{:tui …}`).

## 2026-12-04, Describing: a view's value is a collection keyed by display

**Learned.** The maintainer: `{:html ?markup}` and `{:display :html
:is ?markup}` "both overload but slightly differently", and the
difference the supervising session drew between them does not matter.
What matters is what is unique. If a later definition of a view
replaces an earlier, there is an HTML view or a terminal one and not
both. If both remain, either spelling works, and it must still be said
what happens to two views of one name and display. "In tonk later was
addressed via named collection relation where name was unique and that
is roughly what {:html ?markup} attempted to mimic".

So his `{:html ?markup}` was never a record with a member named
`:html`. It is an entry of a keyed collection: the display is the key
and the markup the value.

**Proposed** by the supervising session, following that: a view's
value is a keyed collection `{keyword markup}`, one value per key.
This is the rule decided earlier today for `{position entity}` with
`:cardinality :one`, not a new one. A subject then has, under one view
name, one markup per display. Definitions for different displays both
stand. A second definition for the same name and display replaces the
first, for the subjects both answer. A container passes the display
through as a variable key, `{?display ?markup}`.

**Withdrawn.** The supervising session's claim that the `:display`
constant was not an overload while the member key was.

**Open.** What "later" means for two definitions, since definitions
are not ordered by time as assertions are.

## 2026-12-04, Describing: a view nobody asks for is not computed; a view for any display

**Asked** (maintainer). When a to-do changes, how the terminal's views
are kept from being recomputed where there is no terminal renderer;
and whether a view could be written for any display, passing the
display down to what it places.

**Learned**, from the notation branch's own documentation at `7aea9d73`
(`rust/dialog-notation/src/expand/query.rs`, `src/syntax.rs`); read,
not run:

- "Nothing of a query is compiled where it is defined." Asking one,
  `(select CALL)`, is analyzed into a tree that holds that query "and
  every query it reaches". A call "is answered by the one definition
  its labels and constants fit". So a renderer's subscription holds
  the definitions its own display constant reaches and no others; a
  definition for another display is not in it and is not evaluated
  when a fact changes.
- A query is kept under its signature: its name, its parameter names
  and its head's constants. "`display: :ui` and `display: :tui` are two
  queries", side by side. "A later definition of the same signature
  supersedes the earlier ('last write wins'). Within one document the
  earlier form is told so, with a warning". This is what "later" means,
  left open in the entry before.
- "Where a definition is kept, a call in it that fits several is not
  refused, since the query may be asked with the constant that
  chooses." So a view that passes its display through as a variable is
  allowed today, and is settled by whoever asks.
- "A rule and a concept never read a query, and never collect: a
  rule's conclusion is read by rules, so a fold there could feed
  itself." This bears on the question still open, whether a rule's
  premises may read a concept.

**Follows.** A view in the relation notation is what the branch calls
a query: one body per signature, the last written standing. Keyed by
display it has the same signature rule, with the key as the constant.
Both of the maintainer's questions are then answered by what exists,
provided the relation notation keeps views computed on demand.

A view for any display can only arrange what it places, since tags
mean what each renderer says they mean.

## 2026-12-04, Describing: a view as a macro over a concept

**Learned.** The maintainer: "it is conceivable to define view as a
macro and if so that should be a way to go about it".

Today's notation is already close to that shape: a view is not a form
of its own but a query with one builtin premise, `(view ?x template)`,
and the plan and patches that keep a page current are made from that
premise and the queries it collects (`rust/dialog-notation/src/view.rs`
on `feat/notation-poc`, read not run).

**Proposed** by the supervising session, an opinion: `(view head
premises…)` expands to a concept.

    (view (?item :todo/card-view {:html [:li [:span ?title]]})
      (?item :todo/title ?title))

    ; expands to

    (concept (?item :todo/card-view {:html ?markup})
      :cardinality :one
      (?item :todo/title ?title)
      (?markup = [:li [:span ?title]]))

`... ?x` in the markup expands to `(distinct ?x)` on the premise that
binds `?x`. Two things stay primitive, and neither is about views:

- the premise that binds markup to a variable, which the plan is made
  from;
- `:cardinality :one` on a concept: one value for a subject and key,
  the definition written last standing. Without it, definitions are
  alternatives. This would also reconcile the maintainer's "a query
  has one body, a later definition supersedes" of 2026-12-02 with
  today's "they are disjuncts": the second is the default and the
  first is asked for.

A view is then found in a space by its value's type, a collection from
display to markup, and needs no flag.

**Not known.** How macros are defined on the branch today (`syntax`
and `expand` are among its forms; no fixture at `7aea9d73` defines
one), and so whether this expansion is within what a macro can say.

**Decided.** Not decided beyond the maintainer's direction: if a view
can be a macro, it should be.

## 2026-12-04, Describing: perhaps everything but a rule is a macro

**Learned.** The maintainer, of the entry before: "cardinality one
there is something you made up, maybe it also worth considering that
concept itself is just macro for a rule". He had said in the earlier
thread "Query is also a just a rule but just a terminal one"
(2026-12-01).

**Withdrawn.** `:cardinality :one` on a concept. Nobody decided it and
no existing rule gives it; cardinality is said of a stored relation by
its `claim`.

**Proposed** by the supervising session, an opinion: one primitive,
the rule, as today's notation has it, a head that is derived when bare
and written when wrapped.

| written | is |
|---|---|
| `(concept H P…)` | `(rule H P…)` |
| `(assert H P…)` | `(rule (assert H) P…)` |
| `(assert* [H1 H2] P…)` | `(rule (all (assert H1) (assert H2)) P…)` |
| `(retract H P…)` | `(rule (retract H) P…)` |
| `(view H P…)` | `(rule H′ P… (?markup = …))` |

`all` takes a retraction beside an assertion, which settles how the
builtin rule for commands revokes the invocation it performs without
putting a `retract` inside something named `assert*`.

What a macro cannot give by expanding to a rule is that a second view
of one name and display replaces the first. The only mechanism already
decided that could is a rule's `:name`: "names are unique" (maintainer,
earlier today), with what a second rule of the same name does left
unsaid. If it replaces the first, as a later definition of one
signature does on the notation branch, then `view` expands to a rule
named for its relation and display, and replacing is what naming
does, for any rule.

**Open.** What a second rule of the same `:name` does: replaces, or is
refused.

## 2026-12-04, Describing: a core form, `do`, and the rest as macros

**Learned.** The maintainer did not want `(rule (all …))` and did not
want hand-waving: define the core form, then each macro that expands
to it. He sketched `(do {:assert #{…} :retract #{…} :deduce #{…} :when
#{…}})`, with `assert`, `assert*`, `retract`, `retract*`, `deduce`,
`deduce*`, `concept` and `view` as macros and `claim` a base form; and
then, as an alternative, one effect set and a `:when` set.

How the notation branch defines its forms was read: one primitive
`rule`, and each other form a rule about syntax in `src/prelude.clj`.

**Written.** `core.md`, a draft: both shapes of `do`, what it means,
what makes one well formed, each form's expansion, and five things the
expansions do not give. What it assumes of the macro system is marked
unverified; a worker is checking each assumption by running it.

**Decided** (maintainer): there is one core form and the others are
macros over it; `claim` is a base form. Not decided: which shape.

## 2026-12-04, Describing: the core form runs today, with vectors

**Learned**, by a worker running it on `feat/notation-poc` (`core.md`,
"What running it showed"): `do` and the forms over it can be defined
now as rules about syntax over the existing `rule`, with no change to
Rust, if the collections are vectors and each combination of keys has
its own definition. Sets parse and cannot be matched or built by a
rule about syntax; a two-member set pattern binds both variables to
the first member and says nothing, which is a defect to report. No
formula tests whether a part is a keyword, so only attributes named in
a pattern can be moved from after a head. `*` is not allowed in a
name. A rule has one head: asserting and retracting in one rule is
refused today.

**Withdrawn.** The supervising session's statement earlier today that
the branch can assert and retract in one rule with `(all …)`. It had
read the test of the refusal as a test of the feature.

## 2026-12-04, Building: closing the macro system's gaps

**Decided** (maintainer): "We need sets." And: work on closing the
gaps `core.md` lists.

**Started.** A worker on branch `feat/notation-core-form`, from
`feat/notation-poc` at `7aea9d73`, in `dialog-notation` only: sets as
patterns and templates, unordered for matching, signature and hash; a
key left out of a map pattern, and the remaining keys carried through;
a test of what a part is; `*` at the end of a name; more than one
`...` in a run of a template. Then `do` and the forms over it defined
by rules about syntax in a test, in both shapes, and a test of whether
an assertion and a retraction of one match land in one commit. It is
to stop and report if anything touches what a replica stores or
another crate. No pull request until the supervising session has
reviewed it.

## 2026-12-04, Building: the macro system's gaps are closed on a branch

**Done.** `feat/notation-core-form` (head `bb299c75`, pushed, no pull
request): the five things `core.md` listed, and `do` with sets and the
forms over it defined by rules about syntax alone, run on a branch in
both shapes. Reviewed and its tests run by the supervising session.
Ten rules about syntax for the effect-set shape, nine for a key a
kind. An assertion and a retraction of one match land in one commit.

**Learned.** What remains is below the macros (`core.md`, "What is
still not there"): a `do` becomes a rule for each effect, so it is not
one stored definition, and its other keys have nowhere to be kept.
