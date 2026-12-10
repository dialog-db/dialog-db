# Glossary

| Term | Meaning |
|---|---|
| Source layer | The security identity of a layer that supplied information to a computation. A query's local name for the layer is an alias. |
| Destination | The specific layer and audience to which a change would be disclosed, or another recipient such as a model provider. |
| Audience | Principals that can observe what is released to a destination, including the remote service where applicable. |
| Source provenance | The source identities and, where needed, pinned revisions and policy versions that account for what influenced an output. In commit history, [origin](../../guide/src/history.md) already names a writer on a branch. |
| Confidentiality label | The set of source policy obligations carried by data or computation. Combining inputs accumulates obligations. |
| Declassification | An authorized release of specific information to readers that a source policy would otherwise exclude. |
| Local draft | A pending target change stored within the source policies' allowed local audience and available for inspection. |
| Publishable revision | A revision whose outgoing data and reachable references are eligible for a particular destination. |
