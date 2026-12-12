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

- A branch has no audience of its own. It is local, and what it holds
  reaches other people only through its upstreams, each of which has its
  own subject and its own readers. As built, a durable layer
  `memory:<name>` has no head and no upstreams: the primary points at
  its tree, and a sync pushes every pointed tree to each of the
  primary's upstreams (`stack/sync.rs`, `stack/durable.rs`). So a layer
  mounted this way is disclosed to every upstream of the primary, whoever
  was meant to read it. That is the Private Notes leak, built in. An
  earlier version of this entry concluded that such layers are safe
  because they share the primary's audience; the maintainer corrected
  it.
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
2. A write is never refused for policy. Any layer can be written at
   run time; enforcement is at sync, where the replica compares what a
   branch is about to push with what that upstream is authorized to
   see and, if it is not, holds the push and tells the person (the
   maintainer's intent, restated 2026-12-11). For that the sources of a
   write must outlive the evaluation: each commit records the layers
   its dispatch read, kept on the replica.
3. Nothing leaves the replica except through sync and provider effects.

Layers are not classified by a declared confidentiality level. A layer's
audience is who can read it, which the access system already knows; a
declared level would be a second statement of the same thing that could
disagree with it.

**Open.** How a memory layer is modelled so that it can have readers of
its own: a branch with its own head and upstreams that a stack mounts by
reference, beside or in place of a tree the primary points at. What is
lost is that one commit of the primary names the tree of every layer.

**Alternative raised by the maintainer, same day; not explored.** Fork on
write: a write into a layer that would need a release does not land in
that layer but in a fork of it, which is then reviewed and merged like a
pull request. Compared with holding a push at sync, the layer itself
never holds an unreleased change, so nothing after it is stalled; the
cost is that the writer's own view must read the fork beside the layer.
