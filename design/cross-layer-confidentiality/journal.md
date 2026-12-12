# Journal

| | Understanding | Activity |
|---|---|---|
| **Status** | **What do we know?** A local composite can read several layers. Read and write permissions cover different actions from release, and push can disclose data before a head changes. | **Where are we at?** Directing. The problem and use cases are recorded and three enforcement strategies are open for review. |
| **Agenda** | **What do we need to know?** Should the pending change appear in the normal local workspace, or only in an explicit preview? What is the smallest trusted path from a source read to a publishable revision? | **Where are we going?** Confirm the review experience first. Trace a mixed-source rule through dispatch and push, including an independent edit made while its output awaits approval. Use that trace to decide where the draft and release boundary belong. |

## 2026-12-10, Directing

**Asked.** What should a person be able to accomplish across layers?
The maintainer described seeing Private Notes locally inside Shared
Workspace, approving disclosures to collaborators, and using shared
inputs freely inside Private Notes when read access is granted. They
proposed UCAN delegation for recurring flows, confidentiality derived
from the source layers for mixed-input LLM output, and review before
local-first sync propagates a change.

**Learned.** Stack reads already identify the immediate layer, and commit
history records the writer. Tracking what a result depended on is a
separate job. Push walks pointed layer trees before it updates the
upstream head. The private mount and the reviewed change therefore both
need a path that stays inside the allowed audience. Provider effects can
also leave the replica before a push.

**Decided.** Open a draft for review with a local-draft direction and a
commit-time alternative. The choice depends on the open hypotheses in
the claims ledger about egress coverage, provenance, and constructing an
independent publishable revision. The security boundary under discussion
covers mediated application data and effects. The signing principal,
first policy representation, and review UX remain open.

## 2026-12-11, Directing

**Asked.** What must the notation and layer work decide now so that
confidentiality can be added later, without designing confidentiality
first? Would one confidentiality level per layer be enough? What does the
information flow control literature add, integrity in particular?

**Learned.**

- Every layer a stack can hold today has the audience of its primary. A
  durable layer `memory:<name>` has no head of its own: the primary
  points at its tree and it is replicated with the primary
  (`placement.rs`, `stack/durable.rs`). Session layers and channels never
  leave the replica. So no flow between two audiences can be written yet.
  This design starts to bind when a layer with a different audience can
  be mounted, such as Private Notes inside Shared Workspace.
- One level per layer is Denning's rule (a derived value takes the least
  upper bound of its sources), and it is enough when levels are totally
  ordered. Audiences are not ordered: notes shared with Alice and notes
  shared with Bob have no higher one. The decentralized systems (Flume,
  HiStar, Myers and Liskov's labels) carry sets of tags; one tag per
  layer is the set of source layers.
- Keeping the set of source layers, and computing what it permits when a
  write is checked, survives a later change of a layer's readers, lets a
  delegation from one source apply, and can tell the person which layer
  was used. A combined label computed at derivation does none of these.
- The source set must include every layer read, not only the layer of
  the fact that won: a layer found empty (an `unless` discloses absence)
  and a layer whose candidate lost an election both count.
- Integrity is the mirror of confidentiality: it asks which layers
  influenced a value. It matters in three places. A rule comes from a
  layer, so a collaborator's rule can write into Private Notes. A
  standing delegation must be scoped to a named rule or relation, or a
  rule from the shared layer can trigger the release itself (robust
  declassification). Text from an untrusted layer that steers an
  assistant is an integrity fault. The same source set answers it.
- A read that omits `:in` reads every visible layer, so it has the widest
  source set and will ask for approval most often. Narrowing with `:in`
  is the author's way to keep it small.
- A claim declares its layers, so for a declared, finite set the compiler
  can say at install which layers a rule can move data between. A layer
  taken from data is checked when the write happens.
- Noninterference gives an acceptance test: two runs that differ only in
  the private layer publish the same revision unless a release was
  approved.

**Decided.** The notation work (`design/notation-integration.md`) keeps
three properties and builds nothing else for this yet.

1. A deduced fact is in no layer. A narrowed read evaluates the rule over
   the narrowed layers, and a derivation's sources are the set of layers
   its evaluation read.
2. Every write resolves to one named layer at one place in the commit
   path, which is where a check will go.
3. Nothing leaves the replica except through sync and provider effects.

Layers are not classified by a declared confidentiality level. A layer's
audience is who can read it, which the access system already knows; a
declared level would be a second statement of the same thing that could
disagree with it. Runtime-created layers stay allowed: a layer created
under a primary has that primary's audience.

**Proposed by the maintainer, same day.** Represent each audience as a
principal, a group, and use UCAN delegations both to record who is in it
and to steer flows. A layer's label is then the principal it belongs to,
and a derivation's sources are a set of principals. A flow from source
to destination is allowed when a delegation chain gives the destination's
principal read access to the source, so the check is one chain lookup
between two groups and never needs the list of members. This is the
acts-for relation of Myers and Liskov's label model, with delegation in
its place. The order among audiences comes from the delegations and is
not declared. Still to trace: who holds a group's key; that chains are
transitive, so a re-delegation widens a flow unless it is attenuated;
that a revocation does not recall what has already synced; and that a
delegation meant to approve a recurring flow is scoped to a rule or a
relation.
