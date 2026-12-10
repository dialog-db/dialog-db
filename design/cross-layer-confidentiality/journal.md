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
