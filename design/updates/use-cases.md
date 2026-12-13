# Use cases: updates

| intention | How |
|---|---|
| **Problem:** an action's cause and its effects cannot be defined, found and removed apart ([top story](../updates.md#problem)) | |
| **Decomposition** (maintainer, 2026-12-13). A base document declares `(command (:todo/toggle! {:item entity}) :app.todo/toggle)`. One document attaches the status effect. A second, installed and revocable on its own, attaches an audit-log effect. A third replica holds only the declaration, and sends of it are accepted and write nothing there. Each approach on it: [approaches](approaches.md#decomposition-one-cause-effects-attached-apart) | |
| An author declares a cause with no effect yet, and a page can send it | |
| An author removes one effect of a cause, and the others stay | |
| An author retracts a cause, and its effects stop without being lost, and come back when the cause is declared again | |
| An author lists the effects attached to a cause, by query | |
| An author learns at the check that a send or an effect does not fit its cause (a subject where none is declared, a cause never declared) | |
| An author learns at the check that causes send each other in a cycle | |
| An author writes a toggle that reads the state at arrival rather than trusting what the page showed | |
| An author ends a drag from three different events without writing the clearing three times | |
| A replica keeps working when a peer's cause or effect cannot be used here, and can ask what was set aside or is dormant | |
| An author says what writing a derived relation means (the layered todo's status, written into the layer edits go to), and every writer of it, a toggle, a check or a handler, writes the relation rather than knowing where it lands (approach F) | |
| An author reacts to every write of a stored relation, from wherever it comes, without changing what is stored (approach F, an effect on a claim) | |

