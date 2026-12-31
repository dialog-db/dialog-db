# Round trips are never traded away

On a replica that holds part of a space, a read waits for the network once
for every request that depends on the one before it. More of those is the
worst regression a change can bring (the maintainer, 2026-12-23), worse
than more blocks or more instructions.

- No read, commit, pull or push may take more round trips than before,
  whatever it saves in blocks or time. If a change needs one more, stop
  and ask the maintainer, with the numbers.
- A change to a read, commit, merge or sync path counts the trips on a
  cold replica, before and after, for the smallest case too: one fact, one
  rule, one layer and several. The pull request shows both counts.
- A test that bounds the blocks a cold operation fetches asserts its round
  trips as well. Fewer blocks can hide a longer chain: a read ahead that
  is removed may have been what kept the later reads from waiting.
- Lookups that do not depend on one another are asked for together.
- A path the Replication gate does not run (`rust/dialog-soak`) is not
  gated. Say so in the pull request, and add the scenario.
