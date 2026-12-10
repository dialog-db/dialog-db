# Local reads can become disclosures to another layer's readers

**Phase: Directing**

## Description

I open Shared Workspace and add Private Notes to my local view of it.
Views, queries and rules in the resulting stack can read both layers and
show me the result. A rule or assistant can also propose a change to Shared
Workspace based on those reads. I want to review that disclosure before
collaborators receive it, or authorize a particular recurring flow in advance.
In the reverse composition, I add Shared Workspace to Private Notes, grant
the private workspace read access to shared data, and can use that data in
private writes without a sharing prompt.

## Problem

People need to work across layers they can read while controlling which
other readers learn from that work. The authority to read a source and
write a destination does not express consent to disclose information from
one to the other. Once a query, rule, or assistant derives a result, the
replica needs enough information about what influenced it to tell whether
the destination is allowed to receive it.

## Approach under review

Track source confidentiality through a computation and check it at each
disclosure boundary. Keep writes that would broaden readership in a
local, policy-protected draft until an authorized person approves the
specific change or a standing delegation covers it. A draft is visible to
the local operator in the target workspace, while replication uses a
publishable revision assembled from eligible changes. This applies to
anything the recipient could observe, including a tree pointer or a
retraction. The [direction matrix](cross-layer-confidentiality/direction.md)
compares this with delegation alone and with refusing durable writes at
commit time.

Model a layer's confidentiality using its permitted readers and the
authority that controls that policy. Equal-sized audiences can be
unrelated. With multiple sources, every source policy must allow the
destination's audience. A shared-to-private flow can proceed with source
read access and destination write access when the private audience is
already permitted to read the shared data. The private-to-shared flow
needs release authority for any wider readership. The order of layers
and the selected write layer are independent of this decision.

The first question for review is whether a pending change should
participate in the operator's ordinary workspace view or appear only in
an explicit preview. Both require a separate publishable revision. The
[journal](cross-layer-confidentiality/journal.md) records what would
justify either choice and what still needs tracing in the engine.

[Use cases](cross-layer-confidentiality/use-cases.md) ·
[Claims](cross-layer-confidentiality/claims.md) ·
[Glossary](cross-layer-confidentiality/glossary.md) ·
[Related layer-resolution proposal](https://github.com/dialog-db/dialog-db/pull/1002)
