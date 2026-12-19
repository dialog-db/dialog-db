Track: **milestone 2, "edits across visible layers succeed by observation": design and decisions**, in `dialog-db/dialog-db`. Read `design/notation-handoff/2026-12-19-tracks/common.md` on branch `docs/notation-requirements` first and follow it.

**This track writes no production code.** The requirements say milestone 2 is "not ready to build" until two things are decided:
- the conflict policy (open decision 12, NI L14);
- whether an edit observes every eligible candidate or only the winner drawn.

Your job is to make it ready: options, a recommendation and a storage design, put to the maintainer.

## Read

- **`design/notation-requirements.md`:** milestone 2 (deliverable, criteria 1 to 5, demo); milestone 1's interaction table and its layers requirements ("Layers"); open decisions 5, 7 and 12.
- **NI, the notation-integration design:**
  - its "Milestone 2" and "L14";
  - everything on layers, election and what a layer stores.
  - Find it from the requirements file's references (`grep -rn 'NI' design/notation-requirements.md | head`).
- **The code that elects what a page shows across layers today, on `origin/feat/layered-todo-m1`:**
  - layers in `dialog-repository`;
  - the electors;
  - `rust/dialog-notation/examples/layered_todo`.

  Say how an edit is written today, and what it knows about what the person saw.

## Deliver

In your folder `design/notation-handoff/2026-12-19-m2/`:

1. **`policy.md`**, with:
   - the conflict policy options, each worked through criteria 1 to 5 and through two replicas receiving writes in opposite orders;
   - what "observed" means: what an edit records as seen, and how a stale page or a concurrent remote edit is never counted as seen (criterion 5);
   - whether an edit observes every eligible candidate or only the winner drawn;
   - your recommendation, and the questions for the maintainer.
2. **`storage.md`:** the storage design for the recommended policy.
   - what is written per edit and where;
   - how election reads it;
   - its cost per edit and per read;
   - what an older replica holding milestone 1's data sees;
   - how it syncs;
   - how a peer's malformed observation is set aside (`.claude/rules/design-principles.md`).
3. **`plan.md`:** pull requests in order, with the criteria each meets, the files each touches, and sizes. Say what collides with milestones 1.1 and 1.2.

Put the questions to the maintainer one at a time, and record each answer, quoted and dated.

## Done

The maintainer has decided the policy and the observation question. Milestone 2's criteria can then be fixed in the requirements file by its owner, and `plan.md`'s first pull request can start. Report with links.
