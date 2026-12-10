# Direction

People need to compose layers for local work while controlling what
another layer's audience learns from it.

**Decision.** Where should Dialog enforce release authority for an output
influenced by a source layer, and what should happen while approval is
pending?

| Criterion | Current primitives: layer reads, write routing, and replication | Delegation at write: authorize flow by executing layer | IFC at write: check input labels before committing | IFC at release: keep a local draft and gate egress |
|---|---|---|---|---|
| Preserve local composite views | Reads bind each row's layer in a composite. | Reads can continue under source read authority. | Local reads continue under source read authority. | Local reads continue with checks at each audience boundary. |
| Hold mixed-source and indirect disclosures | 🔴 Destination routing and storage access do not evaluate the derivation. | 🔴 An executing layer can receive a derived value through another layer, a provider, or a model session. | 🟢 A label on the write includes upstream inputs and the control decision. | 🟢 A label on the draft includes upstream inputs and the control decision. Labels also govern effects that leave the replica before sync. |
| Review the exact candidate offline | A local commit is available to sync. | 🟡 A denied write needs an additional place to preserve a review candidate. | 🟡 The caller retains or reconstructs the candidate after denial. | 🟢 A local draft preserves the candidate while export stays blocked. |
| Publish an independent edit while a disclosure is pending | A push transfers the candidate revision's reachable data. | The denied change stays out of commit history. | The denied change stays out of commit history. | 🟡 ? An eligible change needs a publishable revision built without pending data or dependencies on it. |
| Reuse access checks | The existing peer and storage providers authorize operations. | UCAN supplies proof verification. The engine needs a release capability and a binding from the executing layer to its delegate. | UCAN can authorize exceptions to source policy. The engine needs provenance at the write boundary. | UCAN can authorize exceptions to source policy. The engine needs provenance, a draft lifecycle, and a pre-upload check of the actual closure. |

## Candidate flow

```mermaid
flowchart LR
    A[Private Notes] --> C[Local query, rule, or assistant]
    B[Shared Workspace] --> C
    C --> D[Proposed shared change with source labels]
    D --> E{Destination eligible?}
    E -->|Approval needed| F[Local draft for review]
    F -->|Scoped release granted| E
    E -->|Allowed| G[Publishable revision]
    G --> H[Authorize exact closure before first upload]
    H --> I[Shared upstream]
```

The local-draft option is the working direction for review. A commit-time
gate is a viable fallback if a publishable revision cannot be constructed
independently from the local draft. A layer-to-layer UCAN fits either
option as proof of permission to release, once the engine can identify
which source policies apply.

### Read, write, and release authority

Check read permission for the local computation, write permission for the
resolved target, and release permission for each source whose readership
would expand. For example, the principal controlling Private Notes could
delegate a release capability scoped to Private Notes, the stable Shared
Workspace destination and approved audience, and a particular relation or
transformation executed by a trusted runtime. A one-time approval could
instead bind a canonical digest of the exact reviewed assertions and
retractions to the destination and audience, under the relevant source
policy versions. Verify scope, proof validity, and revocation semantics
at egress. Destination write authority and source read authority carry
their own scopes. A transformation scope only works if the runtime can
verify which transformation produced the change.

The layer names express the policy relationship in the UI. UCAN proofs
need actual principals and stable resource identifiers. The design
question is which existing principals can sign on behalf of a layer and
how an invocation binds them to the effective recipients. A later change
to a workspace's membership or upstream is another audience decision.
Multi-source results need authority for each source whose policy would be
relaxed. Data already disclosed remains observable to its recipients.

### What to carry forward

Start with the pinned source at query and rule selection. Dialog already
binds `in` for stack reads, and [Match](../../rust/dialog-query/src/selection/match.rs)
has shared frames, claims, and standings. Carry confidentiality as
engine-owned metadata through joins, nested matches, projection,
subscriptions, rule heads, and the produced assertions and retractions.
Rule definitions themselves can carry source policy. Keep the metadata
when staging through a session or another branch and when handing data
to a host provider. A layer alias or the writer of the resulting fact
cannot supply this history.

A conservative first implementation could accumulate the labels of every
source an evaluation may observe. For finer tracking, a result also
depends on reads that determine absence, counts, distinct winners or
ordering, failures, and whether a command or retraction is emitted.
An empty private-backed result can affect an output. Keep conservative
labels at boundaries where the dependencies are incomplete. A result
with unknown provenance from an untrusted caller needs a trusted
classification or review before release. Existing unlabelled history
needs an explicit migration or baseline policy.

### What sync may send

The current [stack sync](../../rust/dialog-repository/src/stack/sync.rs)
carries the primary and its pointed durable trees. The
[push implementation](../../rust/dialog-repository/src/repository/branch/push.rs)
can upload those trees and novel blocks before updating the upstream head.
A private layer mounted for local viewing therefore needs a local
reference or an independently authorized mount. A shared durable pointer
can make the private tree itself eligible for traversal by push.

Keep pending data, metadata, and private pointers outside the graph
eligible for release. One prototype could preserve labelled change
batches in a local overlay and materialize eligible changes on the
publishable head. It must preserve labels and write intent across restart,
pull, and replay. A batch that depends on pending work must wait with it
or be recomputed against eligible inputs. Show the reviewer the exact
change and audience. Recheck if replay, editing, or a policy change
invalidates the approval. Append-only history makes a later retraction
insufficient to clean a prohibited change from the upload graph.

Check an immutable candidate and its outgoing closure per recipient
before the first externally observable operation. That includes archive
blocks, blobs, history, and pointed trees. Apply the same release rule to
direct branch push, snapshots and exports, and provider and channel
outputs. A failed head update can leave blocks already uploaded, so
approval has to cover those blocks independently of the update. ? Where
can the engine enforce this across all providers with access to remote
storage?

### Assistant and provider boundary

For an opaque LLM, let the host accumulate labels for everything
observable to that context, including prior turns, queries, retrieval,
tool results, and reused memory. Any text, tool call, status, or durable
write issued by that context inherits those labels. This follows the
floating-label idea from [LIO](https://www.scs.stanford.edu/~deian/pubs/stefan%3A2011%3Aflexible.pdf).
A clean context may start with fewer obligations only if it receives no
state or output from the restricted context. Asking a model to redact or
summarize produces another candidate for review.

Treat calling a remote model as a disclosure of its inputs. A model
allowed to read private material needs to be within the allowed audience
or receive a separately authorized release. Untrusted rules and model
contexts reach outside sinks only through mediated capabilities, including
logging, channels, and tool calls. The trusted host and approval
interface enforce policy. The scope here is observable application data
and effects within that boundary. Arbitrary native code holding raw
credentials, a compromised replica, and physical timing channels need
their own threat model.

[Myers and Liskov's decentralized labels](https://www.cs.cornell.edu/andru/papers/sp98/paper.html)
motivate source-controlled reader policies.
[CaMeL](https://arxiv.org/abs/2503.18813) shows how an agent host can
enforce data-flow restrictions on tool calls. The
[UCAN specification](https://github.com/ucan-wg/spec) supplies the
delegation vocabulary. The Dialog-specific release command and the
policy-to-principal mapping are design work.
