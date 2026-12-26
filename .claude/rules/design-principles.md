# Design principles

Two properties every part of dialog keeps. A change that breaks either is
a defect, not a trade-off to record as debt.

## What is accepted runs

Whatever a check accepts must work afterwards. If the analyzer accepts a
document, staging a rule succeeds, or a commit lands, then reading,
selecting, subscribing to and syncing the result must not fail because of
what was accepted.

- An input the system cannot carry is refused where its author can act on
  it (the check, the compile, the commit), with a specific error. It is
  never accepted there and failed later at select, subscribe or sync.
- A limit (a depth, a size, a shape the engine does not support) is either
  removed or enforced at that same point. A limit that first shows when
  the result is used is a bug.
- When you add an error variant that can be raised after acceptance for a
  reason that is not data or I/O, move the refusal earlier or support the
  input.

Test it both ways: the refused input is refused at the check with the
specific variant (see `authority-tests.md`), and the accepted input runs
through every way it can be used.

## Data never breaks a working system

A replica holds data it did not write: what a peer synced, what an older
or newer release stored, what another session committed. None of it may
stop a working replica from opening, reading, committing or syncing.

- Data this replica cannot use is set aside and reported, and the rest
  keeps working. Rules are the model: a synced rule that does not decode,
  type or plan is quarantined (`dialog.rule/quarantined`,
  `dialog.rule/invalid`) and answers nothing, while every other rule and
  fact answers as before.
- A local writer is refused at the commit (the principle above). A peer
  cannot be refused, since its data arrives already written, so the read
  side tolerates it. Both halves are needed: the commit check is not a
  reason to trust what is stored.
- No value, name, key or rule body a peer can write may panic, loop,
  make a branch or layer impossible to open, or change what unrelated
  data answers.
- Setting data aside is visible: a query can ask what was quarantined and
  why. Dropping it silently is not tolerating it.
- Two kinds of refusal are tolerated differently. Data the replica cannot
  carry (it does not decode, type or plan) is set aside. Data that runs
  with a well-defined meaning but is refused locally because it is
  probably a mistake (an `unless` that can never match, #1171) is not set
  aside when a peer wrote it: it runs, and the replica reports it as a
  warning a query can ask for. Setting it aside would drop answers it
  gives correctly, and its author may not be the one who made it so (a
  claim another peer retyped).

Test it as a peer: write the bad data through the path a peer's data
takes (not through the checked local API), then assert the replica still
opens, the unrelated reads answer as before, and the bad data is reported
as set aside.
