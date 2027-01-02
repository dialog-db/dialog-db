# Journal

## Reflective inquiry

|  | Understanding | Activity |
|---|---|---|
| **Status** | A read's sources are resolved outside the query, in three places: which layers a read with no layer covers, which store and revision a name stands for, and which layer's value wins. Reading a layer through a premise bound from data is observed correctly today for session layers. See the [claims](claims.md). | Directing. The problem is stated; three approaches are in the [matrix](direction.md); two engine gaps are being fixed on `feat/stack-layers-live` (a durable layer moved elsewhere; layers realized on write). |
| **Agenda** | Whether election can take the rank of the layer a claim came from. What a composite costs a read. How Bloom's lattices and Dedalus say "one value per key, the highest rank wins". What `:in` means on a derived concept. What happens to in-memory rows when their layer is later declared durable. Whether a composite's membership is declared in the same two places a layer is. | Next sitting starts at: can precedence be said as a ranked order and an electing pick? Then the cost measurement as a research topic, then the notation for the target layer. |

## 2026-12-08, Diagnosing to Directing: what a read through `active:` should mean

**Asked.**

- Irakli, of a read whose layer variable is bound to the `active:` alias
  matching no rows: "Why not read from active layer?" Then: "that is a
  serious wart, I'm not even sure :active worth having", and "subscriptions
  need to become layer aware or they will be blind to changes to layers".
- Whether `Stack::subscribe` observes a layer added or re-pointed. Answered
  by tests on main (#1001): writes and binding-row changes yes; a layer
  added to an open stack no; a durable layer moved by another stack no.
- Irakli: was the earlier approach, a rule that reads the selected layer
  first, more honest? Tested: the selection row as a premise is followed
  exactly (`q7_*`).
- Irakli: does naming a layer hide the revision and the source it is read
  from? Read from the code: yes, `Stack::layer` resolves a name to one of
  three kinds of store, and the poll compensates with a check per kind.
- Irakli: a special reference for system state, or regular state the
  subscription can react to? The agent: regular state, with one fixed
  root.
- What a read of a layer the stack does not hold should do. Irakli: not an
  error ("subscription that used to work and now errors is the worst kind
  of issue"); a diagnostic, when diagnostics exist; and bind layers on
  demand.
- What a read with no layer should mean. Irakli offered internal and
  external layers, or a layer on every read with merging by rule or
  concept; accepted the second ("This is fine"), with the model of a
  drawing application: read a composite, draw on the active layer.

**Learned.**

- The agent proposed dropping `active:` and making the layer optional;
  withdrawn. `active:` was a symptom: a fourth special case for something
  that is already a row (`dialog.session/layer`).
- The agent proposed that every source expose a position and reads go
  through revision rows; a worker's cost argument says that is worse than
  today for memory layers, which are already maintained from their
  instants. Narrowed to: facts that decided what was read go in the cover.
  Still a hypothesis; not measured.
- The agent called "a layer cannot be added to an open stack" by design;
  it is what the code does, and the maintainer did not decide it.
- The agent kept "an undeclared durable layer is refused"; Irakli: a name
  carries no kind, so there is no such thing. An undeclared layer is
  in-memory.
- A suspected fault in inductive seeding with a variable layer was refuted
  on main (5 tests); it came from the alias.

**Decided.**

- A layer nothing declares is a channel (first decided as in-memory, see below); a durable layer moved elsewhere is
  observed, by recording its pointer facts in the cover. Both being built,
  as a pull request to main. Rests on the open cost hypothesis in the
  ledger.
- #994 (`active:`) stays paused. Not yet dropped: what the notation's
  short write form names depends on this topic.
- Not decided: the approach (the matrix leans to C), the notation for the
  target layer, how precedence is said.

- Where a layer is declared (Irakli, answering whether a composite's
  member rows are per process): in the primary, which is how a layer
  survives across sessions and why its declaration syncs; and a layer
  can also be added to a session without persisting it, which is where a
  layer realized on demand is declared. Whether a composite's membership
  follows the same two places was not answered.

- Changed later the same day (Irakli): a layer nothing declares is a
  channel, not an in-memory layer, so reads and writes there cost almost
  nothing. The agent described that as "seen by rules in that dispatch";
  Irakli corrected it: rules see on a channel only what the Rust side
  put there, so an undeclared layer is a channel nobody opened: a write
  goes nowhere and creates nothing, a read is empty. A diagnostic, which
  is deferred, is then the only way an author learns of a mistyped name. A
  layer declared only in the session, never persisted, is still a real
  in-memory layer.

**Backtracked.** None; the topic was opened today from a review finding.

## 2026-12-08, Directing: a name that is both a channel and a declared layer

**Asked.** What happens when a session or memory declaration arrives for a name a channel is open on. Irakli: closing the channel, failing the transaction and "session wins" all "suck"; the declaration he has in mind comes from the engine itself (a rule or a transaction), not from Rust. He offered a third option: session and channel as one kind of thing, differing in whether assertions are retained, with ports.

**Learned.** Read from code rather than from remarks, after being told to: declarations resolve from three ranked sources; the prefix checks were the only naming enforcement; `control:` is a loopback whose rows still live a tick, so wiring and lifetime are two properties, not one; a session store already logs assertions and retractions per instant.

**Decided.** No naming enforcement (Irakli; opinion). Any layer nothing declares is a channel (Irakli; opinion). Not decided: the conflict. Both conflict rules are held out of the live-layers pull request. The supervisor's earlier proposals (rank the stack's declaration first; refuse a live `Stack::declare`) do not cover a declaration made by a rule and are withdrawn.

**Agenda.** A new column for direction.md: one kind of in-memory layer with a retention and an optional outside end. Before it can be compared: (1) how the outside end's reader carries retractions; (2) what happens to held rows when retention changes mid-session, both ways; (3) whether an outside end on a durable layer means anything before publish; (4) that a layer with no end attached costs what it does today (a measurement).

**Later the same sitting.** Irakli doubted one representation for both ("would incur added overhead"); the code agrees in direction, unmeasured. He then proposed separating input from output. Checked against code: the output is already one thing (a share per layer per dispatch); `control:` shows retention is the input's, not the wiring's. Agenda now starts with: can in-dispatch visibility be stated the same way for a tick input and a retained input.

**Decided, end of sitting.** The name collision: refuse the open when a session or memory layer holds the name; close the channel, with a reason, when such a declaration arrives later; never retain what was sent. Decided on an opinion (Irakli): a mistaken retention re-fires rules, a dropped message does not, and the case is rare. The input/output model is not pursued; its claims stay in the ledger marked so. The in-dispatch visibility question leaves the agenda with it. Agenda returns to: can precedence be said as a ranked order and an electing pick.

## 2026-12-08, Directing (backtracked within the sitting): the name is the kind

**Asked.** Irakli: in hindsight, is there a design where sessions and channels cannot overlap.

**Learned.** Every option examined today coped with one cause: kind is a replicated, writable fact about a name. Main had the kind in the name AND in a fact, and its naming checks existed to keep the two agreeing. Removing the fact, not the name rule, removes the case.

**Decided.** The name is the kind; no fact declares one (Irakli agreed). Unknown `session:<x>` is created on first write; unknown `memory:<x>` is created on first write over the empty tree (Irakli); any other name is a channel that goes nowhere until Rust opens it. Rests on an opinion and on the open hypothesis that declarations are then only a listing.

**Backtracked.** From the three decisions earlier in this sitting (no naming enforcement; refuse the open; close on a later declaration). They coped with a collision this removes. What was learned: the removal of enforcement was aimed at the wrong half of a redundancy.

**Agenda.** The worker's inventory of what still reads declarations; then composites and the ranked pick.

## 2026-12-08, Directing (backtracked again): resolve the name, reject the unknown write

**Asked.** Irakli, after the synthesis and the precedence research: "We're complicating things again."

**Learned.** Five models were proposed in one sitting (undeclared is a channel; no naming enforcement with refuse and close; input and output; the name is the kind; a tree part and a session part). Each answered a case created by the one before. None was the topic's problem. The problem statement already said it: a read's sources are chosen outside the query. The supervisor let the sitting follow each new case instead of returning to the problem cell.

**Decided.** Main's layer model stays: declared kinds, its naming checks, an unknown write rejected. The change is that a layer reference is a resolution recorded in the demand cover, a name that resolves to nothing reads empty, and a layer declared on a live stack is built. Rests on Irakli's opinion and the open cost hypothesis.

**Backtracked.** From all five models to the Problem. The claims they left stay in the ledger, superseded.

**Agenda.** The worker's cost statement for resolution in the cover. Then, separately: composite membership and rank (research is in the ledger), and the notation fault on rank swaps.

**Later, same day.** Decided (Irakli): naming a layer behaves as if a resolving premise stood there; authors do not write it. Opened: precedence. Two sketches from Irakli; the second (`:in [:memory :session]` on the claim) examined against the precedence probes. Agenda starts with his answer to: is per-field mixing acceptable, or is whole-entity precedence needed. Then a measurement of layer position as an election tier (a research topic), and whether an ordered list changes a descriptor's stored identity.

**End of sitting, 2026-12-08.** Layer picking is not decided and blocks nothing; Irakli is thinking about it. Prior art is in the ledger (four families). Agenda for the next sitting, in order: (1) the probe result for a claim's layer and a premise's layer disagreeing today; (2) whether `:in` belongs on the claim; (3) whether a general pick by a joined key is the primitive; (4) per-field mixing versus whole-entity precedence; (5) confirmation that a rule naming a missing layer does not fire.

**Decided, 2026-12-08.** Precedence: the pick on the premise's layer, `:in (max ([:memory :session] ?layer))` (Irakli). To be built as a draft; rests on the open hypotheses that it is an election inside one premise's read and that the layer slot can carry it, which the running probe tests. Still open: many-valued semantics, and the example's read-and-conclude of one attribute.

**Probe back, 2026-12-08.** The layer-slot probe reported; its facts are in the ledger. The hypothesis that the spelling is the existing pick with nothing specific to layers is refuted for the engine: picks rank values, and the slot holds one entity or one variable, so an ordered list is a third form of the slot. The notation refuses the spelling at the reader (the `:in` pair is split off as a second fact). Building started as a draft, engine first (`feat/layer-list-election`). Found on the way: the decided example, as an inductive rule, writes nothing today, because a primary write is not novel when another layer holds the value. Agenda, first: is the example a `rule` or an `assert`, and if an `assert`, what novelty should be measured against.

## 2026-12-08, Directing (backtracked a third time): layers without declarations

**Asked.** How to keep invariants between layer facts (a selection naming an undeclared layer, an invalid type, a retracted declaration). The supervisor proposed deriving what is in force by joining facts. Irakli proposed removing what can dangle instead.

**Learned.** Every invalid state in the table came from a declaration being a separate fact from the thing it declares. The second review of #1004 found data loss in exactly that machinery. The supervisor's four objections (typos, no way to drop a layer, channel rename, a branch as a record) were answered: a typo is no worse than today, a clear command can be added, the rename is free inside the 0.7 migration, and a branch is a concept resolved by a premise.

**Decided.** No declarations. The scheme of a layer's name says its kind (`memory:`, `session:`, `session:<name>`, `channel:<name>`); a layer exists by being named, is created on first write, reads empty before. A name of any other scheme is refused when a rule compiles. A durable layer is a branch concept and the only reference that has to resolve. Selection moves to user space. Rests on Irakli's opinions above and on one open hypothesis: that the precedence read expresses "no selection, use the default".

**Backtracked.** From "main's layer model stays, with resolution in the cover" to a model close to the parked one (`park/stack-layers-channels`). What was learned: repairing declarations kept producing new invalid states; removing them removes the class.

**Agenda.** The survey of what #1004 keeps and what the parked branch offers; then a build plan for Irakli before any building.


## 2026-12-09, Directing: names without bare keywords, and internal against external layers

**Asked.** What `:drafts` means, how a branch layer comes to exist, what an unknown scheme does, and (raised by Irakli) whether a layer added from someone else may run its rules on my data.

**Learned.**

- Rules are unioned across every layer today (`rust/dialog-repository/src/rules.rs`), and a query that names no layer reads every layer. So adding a layer someone else writes lets their rules run over, and write into, my memory.
- What a branch pulls from is already recorded: `dialog.branch/pull` and `dialog.branch/push` facts in the registry, valued by the tracked branch's entity, resolved by built-in rules into `PullUpstream { upstream, name, subject, peer }` (`schema.rs`) and cached per branch as `Route::Local { branch }` or `Route::Remote { peer, addresses, subject, branch }` (`repository/branch/upstream.rs`).
- A branch entity is the hash of `(replica, name)` and a replica the hash of `(subject, peer)`. It tells apart a branch of the same repository held at another peer, which a subject DID alone does not.
- Every upstream record hangs off a local branch (`this` of `PullUpstream` is the pulling branch) and the sync base lives in that branch's `tracking` cell. An upstream with no local branch has no place to record what was last fetched; hypothesis, not verified: the remote edition cached under the host (`RemoteBranchReference`, `RemoteEdition`) is enough.

**Decided.**

- `control:` is renamed `channel:`; bare `channel:` is the built-in loopback.
- Bare layer keywords (`:drafts`) are not allowed in the notation.
- An unknown scheme is refused at compile time. At run time it never matches a selection and an assertion into it goes nowhere.
- A branch is created by asserting a layer concept, from dialog as well as from Rust. The concept's shape is not decided.
- Internal layers are `memory:*` and `session:*`: they take part in layer-less queries and contribute rules, as today. External layers are read and written only when targeted, and their rules do not run, at first.
- Not decided: how an external layer is named and encoded. Irakli (opinion, 2026-12-09): not an `external:` scheme; a DID alone does not work, since it can be the repository's own; an external layer is an upstream used as a layer with no local branch in the path; possibly every layer starts external and some are made internal.

**Agenda.** The layer concept: its facts, what asserting and retracting it does, where an external layer's fetched revision is kept, and what makes a layer internal. The build does not start before this.

## 2026-12-09 (night), Directing: the external-layer probe

**Asked.** Whether a branch at a peer can be read as a layer with no local branch tracking it.

**Learned.** It can. The fetched revision is cached per remote branch entity under the host, not per local branch, and `Snapshot::new(subject, revision)` joined with `QueryLayer::join` reads it. Two things are missing for a layer: a route to the peer for blocks not yet held (only an open branch registers one today), and registry rows that let a rule find the branch by name (only `set_upstream` writes them). The hypothesis in the ledger is now a fact.

**Decided.** Not decided by Irakli. Working assumptions taken overnight on his instruction, to be gone over: internal means held on this replica (`memory:*`, `session:*`); external means a branch at a peer, named by its branch entity, read-only, rules not run, not in layer-less reads; a layer becomes internal by being pulled into a local branch; the fact that makes an upstream a layer lives in the primary's tree. Nothing of external layers is built.

**Agenda.** The relation that makes a remote branch a layer of a stack, and whether its blocks are held under the reader's subject or the remote's.

## 2026-12-10, Directing: a claim names its layers

**Asked.** What a write with no layer should land in, after the overnight work defaulted it to `memory:`. Whether a claim should be required to say where it reads and writes.

**Learned.** A premise with no `in` reads across every internal layer, so a rule with a layer-less premise and a layer-less head can restate a session-only value durably in the primary without its author having said so. The tonk notation names one layer outside the scheme, `control:`.

**Decided.** By Irakli:
- `:in` is required in a claim declaration. Reading several layers is explicit and reading any layer is explicit: `:in memory:` is one layer, `:in ?l` each layer with the layer bound, `:in [memory: session:]` the variants (a value from any listed layer), `:in (max [memory: session:])` precedence, `:in _` any layer. No set form. A list without `max` does not elect.
- A command expands to `channel:` unless `:in` is given.
- `control:` is renamed `channel:` by the migration: `Branch::upgrade_rules` rewrites stored rules that name it.
- `OpenStack::declare` stays for `memory:<name>`.
- The perf baseline is re-recorded from main (pull request #1015).

**Agenda.** Open, not decided: whether the requirement lives in the notation alone, compiling `:in _` to no `in` so stored rules and identities do not move (the agent's recommendation); what `:in _` returns for a cardinality-one cell held in several layers; whether a rule or a document may state one `:in` its premises inherit; whether a head written with `memory:` and the same head written with no `in` through the Rust API are one rule.

## 2026-12-10 (later), Directing: the declaration is the `claim` form

**Backtracked.** Not a phase, a reading. The entry above records "`:in` is required in a claim declaration" and then lists forms as if every premise carried `:in`. That was the agent's misreading. Irakli meant the `claim` form of the notation, `(claim (:note/text text) {:the :xyz.note/text :cardinality :one})`, which already takes `:in` (the prelude's `command` expands to a claim `:in :control`).

**Learned.** In the agreed spelling a fact or premise, `(?n :note/text ?t)`, names no layer; the layer comes from the claim that declares the relation. The primitive form puts the layer first, `(session:a claim/one {:the … :of … :is …})`, with `_` for any layer.

**Decided.** By Irakli:
- A `claim` states `:in`: one layer, a list of layers, or `_` for any.
- A claim over more than one layer is not declared `:cardinality :one`; it is `:many`, and a choice among the layers is written where the relation is applied, with `max` or `min`: `(?target :bookmark/name ?name :in (max ([memory: session:] ?layer)))`. A list without `max` is the variants.
- `command` keeps filling the layer in: `channel:` (today `:control`), unless `:in` is written.

**Agenda.** Whether two claims may declare one attribute (`:the`) with different layers and cardinalities, which a one-layer claim to write through and a many-layer claim to read through need. Whether a premise's `:in` may name a layer its claim does not list. The reader does not accept `:in` in relation position yet, and the fixtures spell layers `:memory`, `:session`, `:control`.

## 2026-12-10 (evening), Directing: is cardinality a declaration or a pick

**Asked.** Irakli: drop `:cardinality` from `claim`; state the pick (`last`, `max`, `min`) where a relation is applied and write with `upsert`. Further: should `claim/one` and `claim/many` exist at all, or should the query engine express both, with `cause` surfaced so "last" is not hidden. How do Bloom and Dedalus do it.

**Learned.**
- Fact: read picks already exist in the query engine as selective aggregators, `last`, `max`, `min` (`rust/dialog-query/src/selective.rs`), and that file states the split: the attribute's cardinality says what a write does, the aggregator which claim a read returns.
- Fact: a read that binds the row's layer elects within the layer; any other read elects across layers as one cell (`attribute/query/only.rs`, `challenged`).
- Fact: `last` orders by standing, an `Edition` (Lamport count of the revision chain) with a hash tie-break; a claim's `Cause` is the set of versions it supersedes (`dialog-corpus/src/history.rs`). Standing is a total order consistent with causality; it does not tell concurrent from ordered.
- Fact: an inductive head emits `Replace` under one and `Assert` under many (`transaction/induce.rs` module doc).
- Fact: a fact's subject is an entity (`dialog-corpus/src/model/fact.rs`), so a symbol-subject lookup fact is not storable.
- Irakli's precedence reading (filter to the highest layer present, then the newest within it) and the agent's (newest per layer, then the highest layer) are the same order, lexicographic on (layer, standing).

**Decided.** Not decided. A head into a multi-layer claim must state `:in` (compile error otherwise), by Irakli. Agent's advice, as opinion: one read primitive with picks as orders over a row's (layer, value, standing); keep replace as a write primitive, not a read-and-retract in the body; a claim may still declare the intent so the compiler checks applications against it.

**Agenda.** Whether `Replace` supersedes every claim of the cell the writer has seen or only the elected one (read the code). What standing a derived or session-layer row has. What `claim/max` does as a head. Whether an inductive rule that reads a pick and writes durably can leave two replicas with different derived facts after merge.

**Learned (same sitting, later).** Irakli: a derived fact should inherit its standing from the facts it was derived from. Fact: it does. A derived row stands as the newest fact any of its derivations consumed, `None` when no derivation bound from a fact, as for a value a formula computed (`rust/dialog-query/src/concept/query/fixpoint.rs`, `Answer`); standing is cited per variable (`cite`). The agent's "a deduced fact has no standing of its own" was said before reading and is withdrawn. Left on the agenda: what a row standing as `None` does under `last`, and whether a premise under `unless` contributes a standing.

**Learned (same sitting, later still).** Irakli: a replacing write should supersede what its writer would have read as last, the elected claim and those concurrent with it, and leave the cell's other claims alone, so an application reading an attribute as one and another reading it as many cooperate. Fact: today `Replace` finds and supersedes every prior at the slot (`rust/dialog-corpus/src/buffered.rs`, the `scan` doc), so the hypothesis "a replacing write supersedes every claim its writer has seen" is confirmed for main, and Irakli's rule is a change to the write path. Fact: the engine can tell ordered from concurrent claims of one cell (`Causality` in `dialog-corpus/src/history/causality.rs`). In a cell only ever written by replace the two rules agree; they differ only where an add and a replace share a cell. The agent's "`upsert/max` has no job" is withdrawn: under this rule a replacing write is paired with a pick and supersedes what that pick elects.

**Agenda, added.** What an ancestor check per prior costs on the commit path when a cell holds two or more live claims. What `claim/max` and `claim/min` do as heads today.

## 2026-12-10 (night), Directing: what a write supersedes, and what is evicted

**Asked.** Irakli: why is `(last ?x)` better than stating it, `(top ?status) :in (max ?layer) :cause (max ?at)`; let a write express what it supersedes in place of `claim/one` doing it; the behaviour wanted is that a value written as one is evicted when superseded (editing a note does not keep every iteration) while a value written as many is superseded by a one-writer but not deleted.

**Learned.**
- The goal splits two things main fuses: superseding a claim (a reader of the newest no longer sees it) and evicting it (the row is gone). Main's `Replace` does both to every prior of the slot.
- Fact: a stored claim carries the versions it supersedes (`supersedes: Vec<Version>`, `rust/dialog-corpus/src/model/data.rs`). So "the claims of a cell no live claim supersedes" is computable from the cell's own rows.
- In a cell only ever replaced, every live claim is concurrent with every other, so a causal-frontier filter changes nothing there; it matters only where adds and replaces share a cell.
- `top` is a deprecated aggregator (`selective.rs`); the hash tie-break needs another word. "max" of causes is the maximal set of a partial order, not one row.
- Two words are being used as one: a claim's own version (where it stands) and its cause (what it supersedes). A read binds the first, a write states the second.

**Decided.** Not decided. Agent's advice changed, as opinion: `last` and `upsert` are sugar over one explicit model: a read is every live claim with its value, layer and version, picked by stated orders, the newest being "not superseded by a live claim, then tie-break"; a write states the versions it supersedes; the engine evicts a superseded claim written to be replaced and keeps one written to be kept.

**Agenda.** Hypotheses to test by reading code: a stored claim does not record whether it was added or replaced (so the rule needs a stored bit, a storage change); sync and conflict detection assume a superseded claim is absent; the notation can state an optional premise (so a write into an empty cell supersedes nothing). The size of a cause that lists every kept claim of a large cell. Which concrete application writes one attribute as one while another writes it as many.

**Learned (same sitting, later).** Irakli objected to two words for cause. Read since:
- Fact: a candidate's `Standing` holds its version (edition and the version's hash), its cause and a rewrite rank; an election orders by version, then cause, then rank, and between claims that stand equal, "two values one revision wrote under one cause", by the value's hash (`Cardinality::newer`, `rust/dialog-corpus/src/model/update.rs`). So the hash tie-break Irakli meant by `top` exists, as the last step.
- Fact: the DAG walk (`causality`) runs at commit and at pull (`branch/commit.rs`, `branch/pull.rs`), not at read. A read elects among the claims that survived it, by standing.
- So in a cell only ever replaced, the concurrent newest are already what is stored, and a read form that names them costs no walk. The agent's "two words" objection is withdrawn: one `:cause`, defined as the claim's place in history, which a read binds and a write is given.
- Irakli: the head collects what the body matched, `:cause (distinct ?seen)`. Agreed: a bare variable would assert the fact once per match.
- A read that stops at the newest, with no pick of one, returns the conflict set. `last` cannot say that.

**Agenda, added.** A word for "one of these, the engine's choice" (the agent proposed `one`). Whether the notation has a set-collecting form for a head.

**Learned (same sitting, last).** Irakli: what the body binds to hand to a write is the seen fact's own reference, not the seen fact's cause. So the agent's withdrawal above was wrong and is itself withdrawn. `:cause` keeps one meaning in a read and in a write, the references a fact supersedes; a fact's own reference is a second thing a read binds, and the engine assigns. Fact: what a claim stores as superseded is versions (`supersedes: Vec<Version>`, `model/data.rs`), and a version names a revision's writes to the cell (`History::claims_at`), so the reference is the version. "Newest" orders by the fact's version, not by its cause. Agenda: the word for it (`:version`, as the code says, or shorter).

**Learned (same sitting, cause again).** Irakli: rename one of the two `Cause` types; and asked whether the history-record finding means main is flawed. It does not: on main a superseded claim is evicted where the walk runs, at commit and pull, so the index rows a read scans are already the newest, and a read needs no `supersedes`. The finding limits only the proposed model, where a kept claim stays live after being superseded. Fact: `model::Cause(Blake3Hash)` is a reference to one fact, the hash of its attribute, entity, value and its own cause, held in a successor's `Fact.cause` (`rust/dialog-corpus/src/model/cause.rs`, `model/fact.rs`); `history::Cause(Vec<Version>)` is the set of versions a claim supersedes. The first identifies a fact, the second is a relation to several. Agent's opinion: rename the first for what it is, a fact reference, and keep `cause` for the relation. Agenda: confirm the rename changes no stored or wire bytes.

**Learned (same sitting, what the fact reference is used for).** Asked by Irakli. Read on main:
- Fact: every write path found sets `Fact.cause` to `None`; only the CSV importer builds one (`rust/dialog-csv/src/lib.rs`). The query layer reads an absent one as the all-zero hash (`rust/dialog-query/src/claim.rs`, `From<Fact> for Claim`).
- Fact: it is one field of `Standing` and so takes part in an election's order, after the version; with every claim holding the same value it decides nothing.
- Fact: an attribute query carries a `cause` term, `Term<Cause>`, and an attribute expression has a `.cause(…)` setter (`attribute/query/all.rs`, `attribute/expression/typed.rs`). So binding and stating a cause on an attribute premise exists in the engine's API, over this field.
- Found by search, not by tracing every writer: an embedder can set it through the expression API.
So the per-fact reference is a lineage the history model replaced and nothing of ours writes. Agenda: remove it, or make it the thing `:cause` binds and states; the rename is worth less than that decision.

## 2026-12-09, Directing: the fact reference looks vestigial

**Asked.** The maintainer: "I'm getting an impression that it may be vestigial from old design."

**Learned.** The hash (`make_reference`) dates from the first facts crate (`85c6adf4`, 2025-04-11), before revisions, editions and `history::Cause` existed. On main today no non-test code builds one: every writer sets `Fact.cause: None`, the query layer reads an absent one as thirty-two zero bytes, and so the `cause` member of `Standing` compares equal for every claim we write. What still carries it: the `cause` column of the CSV format (`dialog-csv`, round-trips whatever a file holds), the `cause` term of an attribute query and the `.cause(…)` setters on expressions, and the fact's stored encoding. Correction to the previous entry: the CSV crate builds one only in a test, not in the importer. Found by search, not by tracing each writer.

**Decided.** The rename to `FactReference` is stopped (worker stopped, nothing pushed): renaming a public type nothing writes is the wrong first move. Not decided: remove the field, or give it a job. What would decide it: whether `:cause` in the notation should bind and state versions (which the history model already has) or a per-fact hash (which nothing maintains). Removal touches the stored fact encoding, the CSV columns and the public query API, so it is a breaking change to scope on its own.

## 2026-12-09, Directing: remove the fact reference; where the history cause lives

**Asked.** The maintainer: "I think we should remove it, but then I'm not sure where does history::Cause is used or stored."

**Learned.** `history::Cause` (a sorted set of `Version`s) has two carriers. A `Revision` carries one, naming its parent revisions; it is in the signed payload and the edition is derived from it. A `history::Claim` carries one, naming the versions of the prior claims at the same `(of, the)` that the write superseded or withdrew; the commit builds it in `dialog-corpus/src/tree.rs` from the rows the write erased, and `Record::into_datum` stores it as `Datum.supersedes` in the history region, mirrored value-free in the coverage region. It is read at commit and pull (causality, conflict detection, repair), never by a query. A row in the fact indexes carries only its own `version` (and `collapsed`); `supersedes` is empty there. The old hash has its own stored slot beside these: `Datum.cause: Option<model::Cause>`, written `None`.

**Decided.** Opinion, the maintainer's, 2026-12-09: remove the per-fact reference. Not yet scoped. Open for the notation: what a write states under `:cause` is a set of versions, which is exactly a `history::Claim`'s cause, so the write side has a home. What a read binds is a row's own version; binding the set a row superseded would need the history region read at query time, which nothing does today.

## 2026-12-09, Directing: a merge retires by coverage, not by walking the graph

**Asked.** The maintainer: when two trees merge, superseded facts are evicted, and is that where the graph is walked to find out a fact was superseded?

**Learned.** No graph walk decides it. Read from `dialog-corpus/src/merge.rs` and `dialog-repository/src/repository/branch/pull.rs`: (1) the writer evicts at write time, erasing the prior rows at the slot from its own tree and recording their versions as the record's `supersedes`, mirrored in the coverage region; (2) a pull diffs the coverage region of each side against the sync base and, for each covering record, scans that slot in the merged tree and removes the rows whose versions the record names (R3, version-exact); (3) an incoming live claim whose revision the receiver has already observed is not re-applied (R1, a lookup in the receiver's context), so a deletion is not resurrected; (4) claims neither side's records cover both stay live, and the read's election picks between them by standing. `causality()` in `history/causality.rs` has no caller outside tests on main (found by search). Correction: earlier entries said the walk "runs at commit and pull"; it does not.

**Decided.** Nothing new. The maintainer restated the opinion that the per-fact reference should go.

## 2026-12-09, Directing: removing the fact reference without changing what is stored

**Asked.** The maintainer: can the cause be removed by always writing `None` to the binary format, unless the format already omits a `None`?

**Learned.** Tree nodes are archived with rkyv (`dialog-search-tree/src/node.rs`), and `Datum.cause: Option<Cause>` is a plain archived field, so its slot is in every stored entry whether or not it is `None`; the format does not omit it. (The serde derive also writes it always: it has no `skip_serializing_if`, unlike `version`, `collapsed` and `supersedes`.) So: keeping the slot and never setting it leaves every node's bytes and hash as they are; dropping the slot changes every entry's bytes and is a tree-format change.

**Decided.** Not decided; proposed in two steps. First, remove the reference from the Rust API (`Fact.cause`, `Standing.cause`, the election tier, the query term and setters, the CSV column) while the stored datum keeps a reserved slot that is carried through as read and never set: breaking for the Rust API, nothing stored changes. Second, drop the slot with the next tree-format change. Open hypothesis: an entry holding a non-`None` cause exists in no replica we care about; confirmed or refuted by scanning one. It decides whether "carried through as read" matters or "always `None`" is enough.

**Decided (same day).** The maintainer approved the two steps ("Perfect"). Step 1 is being built as its own draft pull request, `refactor(corpus)!: remove the per-fact cause reference`, with a byte-pinning test as its first commit. Step 2 waits for the next tree-format change. The hypothesis about stored non-`None` causes stays open; step 1 carries the slot through as read, so it does not depend on it.

## 2026-12-09, Directing: what `:cause` in the sketches was reaching for

**Asked.** The maintainer: the `:cause` of the sketches rested on the reference now being removed; what was meant is the version, and perhaps `supersedes`. Are those stored, and is the implemented model expressible in the notation?

**Learned.** Stored: every index row carries its `version` (and `collapsed`, further versions of the identical value); `supersedes` is stored on history records and coverage entries only. What a write does today, read from `Instruction` (`dialog-corpus/src/model/instruction.rs`) and the commit in `tree.rs`: `Assert(fact, Many)` adds and supersedes nothing; `Assert(fact, One)` elects, over the claims stored at the cell, the one a read returns, erases that one and names its versions as the new claim's cause, and leaves every other claim of the cell in place (claims this replica cannot read are evicted too); asserting the value a read already returns is a no-op; `Retract(fact)` covers that claim's versions. Correction: I had said a replace supersedes every prior at the slot and that the maintainer's rule (supersede what was read as last, leave the rest) would be a change. It is what main does.

So the notation expresses the implemented model already, implicitly: a head into a cardinality-one claim is "supersede the claim `last` returns", a head into a cardinality-many claim is "supersede nothing", a retract covers one claim. Not expressible, in the notation or in `Instruction`: a write that names the versions it supersedes (a set other than the elected one), and a read that binds what a row superseded. A read binding a row's own version is not in the notation either, but the row holds it.

**Decided.** Not decided. The question the sketches now reduce to: is there a use case for a write that supersedes a set other than "the one `last` returns"? If not, `:cause` on a write has no job and the cardinality on the write already says it. Known candidate: resolving concurrent claims, superseding all of them at once (the history tests do it by hand with `Cause::new(vec![a2, b1])`; no instruction does it).

## 2026-12-09, Directing: `:version` on a read, `:supersedes` on a write

**Asked.** The maintainer's summary: expose a row's version as something a premise can match, and give `assert` an optional `:supersedes` taking a set of versions, so that what a cardinality-one assert does implicitly can be said explicitly. Asked for a sketch.

**Learned.** The summary is accurate as a column to examine. Sketch given: a premise `(?e attr (last _) :in L :version ?seen)` with a head `(?e attr v :in L :supersedes (distinct ?seen))` is today's cardinality-one write spelled out; the same head over a premise without `last` supersedes every concurrent claim; a head without `:supersedes` is today's cardinality-many write. Open, each a hypothesis until read from code or decided: (1) a first write has no prior row, so the premise must be optional or the rule never fires; (2) the head collects a set across bindings, a form the notation does not have; (3) a row can stand for several versions (`collapsed`), so `:version` binds more than one per row; (4) whether rows in `memory:` and `session:` layers carry versions at all (`retire_covered` says an unversioned entry cannot be covered by version); (5) a named version outside the written cell retires nothing at merge (coverage is scanned per cell), so it should be refused, not accepted silently; (6) what the engine keeps doing whatever the set says: the no-op when a read already returns the value, netting within one batch, evicting claims this replica cannot read.

**Decided.** Not decided. Agenda: (4) first, since it decides whether the form works where the sketches use it.

## 2026-12-09, Directing: cardinality on the claim, and what "one" means across layers

**Asked.** The maintainer: `:version` on a read and `:supersedes` on a write are wanted later, as a non-breaking addition, not now. Is `assert` in place of `upsert` a problem beyond not cleaning up, when the concept reads with `last`? Sketch: `(?todo todo:title ?title :version (last _))`. Hesitation about `:cardinality` on a claim: on a claim with several layers "one" is misleading (one per layer, or a pick between layers, and a pick by max layer may not fit most cases). Alternative: mark a many relation in its name, `(claim (todo:item* entity :in :memory) :app.todo/item)`.

**Learned.** (Supervisor's analysis, opinions unless marked.)
- Additive later: yes, if `:version` and `:supersedes` are reserved in premise and head position now.
- `assert` for `upsert` under a `last` read differs in more than clean-up: retracting the current value brings the previous one back, because it was never superseded. Hypothesis until run: confirmed by a test that adds two titles, retracts the second and reads `last`.
- "One" across layers has three meanings, each some application's: the newest in each layer (a read that binds the layer; fact, `attribute/query/only.rs`), the newest across layers as one cell (a read that does not bind it; fact, same file), the highest layer's (not what the engine does). A draft in `session:` over a synced `memory:` value wants the third; no single one fits all. So the maintainer's objection holds: a declaration on the claim cannot settle the cross-layer read.
- What a declaration can settle: a write goes to one layer (decided earlier: a head into a claim with several layers states `:in`), and there "one" is "supersede what `last` returns in that layer's cell", "many" is "add".
- `*` in the name and `:as :one` are two spellings of one declaration. The `*` is visible at every use, and it belongs to the application's name for the relation, not to the stored attribute, so two applications can name one attribute `todo:item` and `todo:item*`.

**Decided.** Not decided. Proposed: cardinality stays a declaration, spelled `*` for many, meaning the write and the within-layer read; a read of a claim with several layers must say `:in` (a layer, a variable, or a pick) or it does not compile; the pick is written on the value, `(last ?title)`, with `:version` kept as a field to bind. Open question put to the maintainer: for `todo:status` in `memory:` and `session:`, which of the three cross-layer readings is wanted.

## 2026-12-09, Directing: the star marks a relation with many rows per subject

**Asked.** Shown a sketch with a starred concept field (`:tags*`), the maintainer corrected it: the star goes on the concept, `todo:model*`, because it derives several rows for one entity; otherwise the body must aggregate or pick (`(distinct ?tag)`, `(min ?item)`). A starred field makes no sense.

**Learned.** The supervisor misread the proposal. Restated: `*` on a name says "several rows for one subject", the same for a claim and a concept; a name without it says the subject determines the row, and the compiler checks that. A body row count per subject is more than one when it reads a starred relation into a head variable without a pick or an aggregate, when it exposes a layer variable of a claim with several layers, when it joins through another subject's starred relation, or when the concept has several bodies. Consequence for the open cross-layer question: it stops being a question about the claim; `:in ?layer` in the head makes the concept starred, `:in (max ?layer)` or a named layer does not. Hypotheses: (1) the engine has no aggregate that collects values into one (`distinct` as a set), only picks; to be read from `dialog-query`. (2) `:in (max ?layer)` as "highest layer wins" is not implemented.

**Decided.** Not decided. Opinion, the maintainer's: no starred fields.

## 2026-12-09, Directing: no star means one per entity, across layers too

**Asked.** The maintainer: `distinct` should exist and collect into a set; is the compile-time check blocked by unknowns (it should not be: wherever a read can give several, pick or aggregate); and a claim without a star gives one value per entity, which means one across layers also, the engine picking across them (cardinality one in each, then the highest layer, or a fallback from the top layer down); how is left open.

**Learned.** Read from the notation branch (`origin/test/notation-layering`), which the supervisor had not looked at before saying "I have not checked":
- `(distinct ?x)` exists (`dialog-notation/src/expand/query.rs`): as a term of a read in a `query` it binds `?x` to the set of that term's values, `{}` for none, and never keeps a row from being an answer. `collect` is refused with "is written `distinct`".
- It stands only in a query. A rule and a concept are refused it: "a rule's conclusion is read by rules, so a fold there could feed itself". The engine has the fold (`dialog-query/src/reduce.rs`: count, count-distinct, sum, min, max, avg, grouped) and refuses it in a rule that derives (`ReduceInOpenRule`), admitting it in a query, a subscription or a rule that writes.
- A query has one body (the maintainer, 2026-12-02).
- The check is static, no unknowns: a read gives several rows for its subject when it reads a starred relation forward, when it binds a layer variable of a claim with several layers, or when it reads any relation backward (value known, entity sought: a relation without a star still has many entities for one value). Each is visible in the form.

**Decided.** The maintainer: a relation without `*` gives one row per entity, across layers as well; the engine picks across layers. This withdraws the supervisor's proposal that a read of a claim with several layers must say `:in`. Not decided: which pick across layers (the engine today, for a read that does not bind the layer, takes the newest across layers as one cell; the maintainer leans to the highest layer, possibly read top-down as a fallback). These differ when a lower layer holds the newer claim.

Consequence to settle: the sketch's option B, `(distinct ?tags)` inside `concept`, is what the notation refuses today. Either a starred relation is collected in a `query` over the concept, or the refusal is revisited for a concept whose collected relation is a claim, not a derived relation.

## 2026-12-09, Directing: correction, a concept is the derived relation and `distinct` belongs in its head

**Asked.** The maintainer: the previous entry is wrong. Queries became concepts, and nothing says a concept cannot collect.

**Learned.** The previous entry read the older spelling's analyzer (`dialog-notation/src/expand/query.rs`) and reported its refusal as the design. It is not. Read from the agreed spelling (`design/relations/journal.md` on `design/relations-commands`, #985; `src/phase/` and `src/phase/prelude.clj` on `feat/notation-lists`, #992; fixtures on `feat/chat-on-notation`, #996):

- Fact: `concept` is the derived relation. `(concept (?subject :relation value) premise…)` expands by a prelude rule to `(deduce {:when … :assert #{(?subject :relation value)} :name :relation})`, and declares the claim with `:cardinality :many` when the relation is written in full. It is what `query` was; the maintainer leaned to the word `concept` on 2026-12-04.
- Fact: `query` and `select` "are no definitions of the design" (`src/phase.rs`). They are not expanded; they are handed to the older ask machinery. `(query …)` in `haiku-todo.clj` and `chat.clj` is that leftover, and it is the only place `(distinct ?x)` runs today.
- Opinion, the maintainer's, decided 2026-12-04: "I would put distinct in the head also." The head says of each member whether it is one value, `(option ?x)` or `(distinct ?xs)`.
- Fact: a deduction's write may fold (`Write.fold`, #991): `(count ?x)` and `(list ?x by: ?k)` in a `deduce`'s `:assert`, grouped by the head's one entity, stored and maintained (#992). A fold in an induction or a retraction is refused. The notation refuses any other fold there ("a deduction folds by `count`, or by `list`"), and the engine's aggregators have no set.
- Fact: a read's pick is already a member of the primitive form: `claim/one`, `claim/many`, `claim/max`, `claim/min` (`src/phase/primitive.rs`, `Selector`), chosen today from the claim's `:cardinality`.

So lines of the previous entry that say `distinct` "stands only in a query" and that "a query has one body" describe the leftover, not the design, and its "consequence to settle" is withdrawn. What is true: `distinct` in a concept's head is decided and not built. The gap is one fold, a set, beside `count` and `list` in the write's fold.

**Decided.** Nothing new. The star proposal reads onto what exists: a claim's `*` is `:cardinality :many` said in the name; a concept's `*` says its deduction gives several facts a subject; a head member that reads a starred relation is starred with it, or folded (`distinct`, `count`, `list`) or picked (`max`, `min`).

## 2026-12-09, Directing: the star lands with small readers; what picks among alternatives; prior art

**Asked.** The maintainer: run a round with Haiku readers on the star; relations and concepts named by an entity, `todo:title`, in place of a keyword (the spelling of the name only; a claim is still told apart by name and signature); a concept with no star as one record a subject, enforced; the star in place of `upsert`. Then, of several definitions of an unstarred concept: the relation picks one, and not by the author writing `unless`; something like the lattice types of Bloom^L. And: does a marker like the star exist elsewhere.

**Learned.**
- [K7](rounds/k07.md): 20 readers, four variants, every task right in every variant. Nothing separates `:cardinality`, the star declared, the star at a use only, or entity names on comprehension. Lead: where `distinct` is written (premise, head or both) confused 9 of 20.
- Fact: a keyword is already an entity in the reader (`:todo` is `todo:`; `syntax.rs`, `as_label`). So entity names are a change of spelling.
- Prior art, from documentation and papers found by search, not from use:
  - EdgeDB (Gel) declares `single` or `multi` on a link or property, infers one of five cardinalities for every expression, and refuses a computed `single` whose expression may give more than one; the author fixes it with `assert_single` (fails at run time) or `limit 1` (picks silently).
  - Mercury declares a determinism for each predicate (`det`, `semidet`, `multi`, `nondet`) and the compiler checks it against the one it infers; `cc_multi` commits to one solution of several.
  - XQuery writes the occurrence on the type: none is exactly one, `?`, `*`, `+`.
  - LogiQL (LogicBlox) writes a functional predicate with other syntax at every use, `p[x] = y` against `p(x, y)`.
  - Soufflé's `choice-domain` keeps one tuple a key and picks it arbitrarily. Its subsumption clauses delete a tuple another dominates.
  - Flix and Bloom^L make the value a lattice element: a relation is a map from its key to one value, and several derivations of one key are joined by the lattice's least upper bound (`lmax`, `lmin`, `lset`, `lmap`, `lbool`).
- The agent's reading: the star's nearest relatives are EdgeDB and Mercury (a declared multiplicity the compiler checks) and LogiQL (said at every use). None of the three puts it in the name. What picks among alternatives is the Flix and Bloom^L answer: the relation says how its values join, and the join is the pick. The engine's picks are joins already: `max`, `min`, and `last` over a claim's standing.

**Decided.** Not decided. Proposed by the agent: a relation with no star has a join, `last` unless the claim says `max` or `min`; a write, a read across layers and several definitions of a concept all pick by it. Open: whether order between definitions should ever mean something (a join has none); where `distinct` is written.

## 2026-12-09, Directing: the star is adopted, names stay keywords, a head may list what picks

**Asked.** The maintainer, of the sketches of the last two entries and the conversation after them (the star in the name; a concept with no declared claim; alternatives that pick by a listing written in the head; entity names): which of it stands.

**Learned.** Nothing new was read. One thing is not checked: whether the reader takes a keyword that ends in `*` (`:todo/tag*`). Symbols do end in one (`assert*`, `deduce*`); the keyword case is a hypothesis in the [claims](claims.md).

**Decided.** The maintainer, 2026-12-09: "I think I like design we converged on. We don't have to switch from keywords to entities but lets adopt * and rest we discussed. We also can relax requirements and allow aggregators pickers in premises."

- **The star.** A relation or a concept whose name ends in `*` holds several values, or several records, a subject. One with no star holds one, and the compiler checks it: a head that reads a starred relation stars the concept, folds (`distinct`, `count`, `list`) or picks (`max`, `min`). The star is said in the name, at the declaration and at every use, and takes the place of `:cardinality`.
- **Writes.** An assert of a starred relation adds; an assert of an unstarred one supersedes. There is no `upsert`.
- **Names stay keywords.** Relations and concepts are not renamed to entities (`todo:title`), and formulas stay bare symbols. This withdraws the entity-name variant of K7; its question, what collision would force formulas to keywords, is moot.
- **A concept declares no claim.** What it holds is inferred from its head.
- **Alternatives pick by a listing in the head.** Several definitions of an unstarred concept give one record a subject. The head says which member discriminates and in what order, where the member is written: `(concept (?p :person/model {:tag ([:good :bad] ?tag) :status ?status}) …)`. No `unless`, and no claim to carry the order.
- **Folds and picks may stand in a premise.** A fold or a pick is allowed in a premise as well as in a head. This settles K7's lead (where `distinct` is written): either place.

Rests on: the opinion of the maintainer above; K7 (the star reads as well as `:cardinality`); the open hypotheses on a keyword ending in `*`, on a fold in a premise, and on what a replacing write supersedes.

Not decided, the agent's recommendation in brackets:
- Which end of the listing wins [the rightmost, as `max` over a listed type ranks least first; `(min [..] ?x)` to say the other].
- Whether every definition of one concept must state the same listing [yes, a mismatch is a compile error; a definition that states a constant member need not repeat it].
- Whether the listing is part of the concept's stored identity [no, so that a mismatch between definitions is caught and not stored as two concepts].
- What a fold or a pick in a premise does to the rule that "a deduction's conclusion is read by rules, so a fold there could feed itself": the engine refuses a fold in a rule that derives (`ReduceInOpenRule`) except the write's own fold. Relaxing the notation needs the engine to stratify or to keep refusing the recursive case.
- Carried over: which pick a read across layers makes; `distinct` as a set fold (decided, not built); a pick of a whole record by one ranked member (not built).
