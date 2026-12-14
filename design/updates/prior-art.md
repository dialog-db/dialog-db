# Prior art

Brief, and only what bears on the choices. Where a detail was not
certain, it is left out.

## Datomic transaction functions

A transaction function is named in transaction data with its arguments,
`[:my/fn arg …]`. The transactor calls it with the database value
before the transaction. It returns more transaction data: assertions,
retractions, or further calls, which are expanded in turn. The whole
transaction lands atomically. `:db/cas` and `:db/retractEntity` are
built-in functions of this kind. The log holds the datoms that resulted,
not the call.

What it implies here:

- An action as a name and arguments, expanded against the state before
  it into a set of assertions and retractions, is this exact idea. B and
  C are it, spelled as rules.
- What is kept and replicated is the expansion, not the call. Our
  channel already works that way: the command is never committed, and
  its effects are.
- A nested call in Datomic sees the same before-state as its caller.
  Our chained send today sees the state after the previous round
  ([approaches](approaches.md), B1). One of the two has to be chosen
  for chaining (Q4).
- Datomic has a single transactor, so expansion has one order. We have
  replicas, so we sync effects and accept that a relative action
  (toggle) applied on two replicas at once is merged by election, not
  replayed.

## Updatable views and `INSTEAD OF` triggers

SQL lets a view take writes only in narrow cases, such as a view over
one table with no aggregate. Otherwise, an `INSTEAD OF` trigger (in
PostgreSQL, SQL Server and Oracle, among others) says what an insert,
update or delete on the view does to the base tables. The general
problem, which base change a view change means, is the view update
problem (Bancilhon and Spyratos, 1981; Dayal and Bernstein, 1982).
Lenses (Foster, Greenwald, Moore, Pierce and Schmitt, 2007) state laws a
good translation keeps, among them that reading back what was just
written gives what was written.

What it implies here: an `update` whose head is an ordinary relation is
an `INSTEAD OF` trigger. It is the author, not the system, who says what
a write means, which avoids the ambiguity. The read-back law is the
risk: in the layered todo, writing `:todo/status {:done true}` into the
selected layer reads back false if a higher shown layer says false.
That is the later step, in [writing through](writing-through.md).

## Dedalus and Bloom

Dedalus (Alvaro and others, "Dedalus: Datalog in Time and Space")
stamps every fact with a timestep. Deductive rules hold within a
timestep. Inductive rules write into the next, and asynchronous rules
into some later one. A fact persists only if a rule carries it forward,
so deletion is not carrying it. Bloom and its Ruby implementation, Bud,
give the same model statements: `<=` for now, `<+` to insert at the next
timestep, `<-` to delete at the next timestep, and `<~` to send
asynchronously. A `scratch` collection is emptied every timestep, and a
`table` persists.

What it implies here:

- `channel:` is a scratch, and `induce`'s `:assert` and `:retract` are
  `<+` and `<-`. D is Bloom with the deferral done by the system.
- In Bloom, an update triggered by a message and a standing reaction to
  a table are the same statement; only what the body reads differs. So
  the evidence that the two can share a mechanism is strong, and keeping
  one form for both is a choice of spelling, not of engine (Q1).
- Bloom's deferred statements are level-triggered: they fire on every
  timestep their body holds. Today's `induce` fires when a match comes
  to hold. D would change that for standing reactions. (Revised
  2026-12-13: "fires when a match comes to hold" was loose. `induce`
  evaluates a rule in a round only if an attribute it watches was
  touched, against everything that holds in that round, and a write
  that changes nothing contributes nothing (`induce.rs`, module
  comment). So it fires while its match holds, in the rounds something
  it watches is touched. The maintainer: "our model is also while
  holds, but we simply use channels so it holds for single run and in
  other cases we retract so it again does not hold more than once".)
- Location specifiers, added 2026-12-13 and cited from general
  knowledge, not checked here: in Bloom and Dedalus a fact can name the
  node it lives at, and a rule whose head is at another node is a send
  there. That is the shape of the maintainer's answer to who reacts: a
  `!` relation is local, and a stored one names its audience by a field
  or a layer ([read and write](read-and-write.md#who-reacts)).

## Eve: `bind` and `commit`

An Eve block searches, then either binds or commits. Facts it binds
hold while the search matches, and go when it stops. Facts it commits
stay until something removes them. User events are records that Eve
kept for a single transaction.

What it implies here: `bind` is `deduce` and `commit` is `induce`. Eve
wrote every interaction as a block that searches for an event and
commits, which is what an `update` is. Eve had no way to group the
blocks of one event, or remove them by its name. That grouping is what
this topic adds.

## Event sourcing and reducers

In event sourcing, the log of events is what is kept, and state is a
fold over it. A Redux reducer is `(state, action) => state`. Elm's
`update : Msg -> Model -> (Model, Cmd Msg)` names exactly the function
this topic would name `update`, and its `Cmd` is a chained effect.

What it implies here:

- `update` is a word with a precedent for this meaning (Q6).
- If actions were kept and replayed, a revoked or changed definition
  would change what replay gives, and every replica would need the same
  definitions. Keeping actions in the channel and syncing their effects
  avoids both. The cost is that the history holds what changed, not
  why. A log, if wanted, is an effect an `update` writes.

## Statelog

Statelog (Lausen, Ludäscher and May) is Datalog over state-stamped
facts. Some rules hold within a state, and others map one state to the
next. It was used to give active rules (event, condition, action) a
declarative meaning, and the termination of such rules was studied in
it.

What it implies here: chained updates are active rules, and their
termination is the known hard part. The simplest decidable answer, and
the one this topic recommends, is to refuse a cycle among actions at the
check (Q4). (Revised 2026-12-13: that recommendation is withdrawn. The
maintainer: "We already have limit on induction to oscillating cases or
runaway loops"; Q14, closed.)

## Also: Transaction Logic

Transaction Logic (Bonner and Kifer) puts elementary updates, insert and
delete, in rule bodies, in sequence. That is B's shape, but in B the
effects are unordered: all of a case's effects apply together. Order
inside an update is not something the layered todo needs.
