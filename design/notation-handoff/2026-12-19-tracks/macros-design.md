Track: **"Macros as data", design and decisions**, in `dialog-db/dialog-db`. Read `design/notation-handoff/2026-12-19-tracks/common.md` on branch `docs/notation-requirements` first and follow it.

**This track writes no production code.** The maintainer decided on 2026-12-13 that none of this milestone's code starts before milestone 1 is met ("Yeah lets get M1 done first or it never gets done"). Your job is to make the milestone ready to build the day milestone 1 is met: every decision it needs is put to the maintainer with a recommendation, and the work is planned.

## Read

- **`design/notation-requirements.md`:** the milestone "Macros as data" (deliverable, delivers (a) to (f), the gaps table, "To decide before work starts", criteria, demo); R33 to R40 in the requirements; open decisions 1, 11 and 16.
- **Branch `design/macros`**, and any notes it holds.
- **`rust/dialog-notation/src/phase/expand.rs`:** its module documentation and how expansion works today.
- **`rust/dialog-html`:** `policy.rs` and `applier.js` (the namespace gap).
- **The prior art the maintainer pointed at:** "Type Systems as Macros" (Chang, Knauth, Greenman, POPL 2017). Read it; do not answer from memory.

## Deliver

In your folder `design/notation-handoff/2026-12-19-macros/`:

1. **`decisions.md`**, one section per decision:
   - the order in which stored macros apply: deterministic and the same on every replica, never dependent on arrival order;
   - whether un-namespaced macro words are built-ins only (R40's second half);
   - how a macro asks for resolution (a term's declared claim or type), with what "Type Systems as Macros" suggests and what fits dialog;
   - where this milestone sits against milestones 1.5 and 2 (open decision 16);
   - any other decision you find the milestone needs.

   Each section gives the options, what each costs and breaks, your recommendation and why, and the one question to put to the maintainer.
2. **`plan.md`:** the work split into pull requests in order, each with the criteria it meets (by number), the files it touches, and a size from reading the code.
   - Re-check the gaps table's estimates against the code; say where they were wrong.
   - Name which pull requests could run in parallel with milestones 1.1 and 1.2, and which would collide with them.
3. **A spike, only where a decision cannot be judged without one.** For example, whether a nested rewrite (gap b) fits the current expander. Put it on a throwaway branch `spike/macros-<topic>`, never merged, and record what it showed in your folder.

Then put the decisions to the maintainer, one question at a time, starting with the one that blocks the most. Record each answer, quoted and dated.

## Done

The maintainer has answered each decision, or deferred it knowingly. `plan.md` reflects the answers, and its first pull request can start the day milestone 1 is met. Report to the maintainer with links to the two files.
