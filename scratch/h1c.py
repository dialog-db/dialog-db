p = 'CHANGELOG.md'
s = open(p).read()
start = s.index('### A stack sets aside a layer declaration it cannot build, and opens')
end = s.index('### A rule whose value holds repeats is kept as a shape')
s = s[:start] + '''### A stack sets aside a layer declaration that arrives already written and that it cannot build, and opens

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A commit of this release refuses a layer declaration no stack can build
(see the entry below). A `dialog.layer/type` declaration that arrives
already written, by a pull from a peer, from another release, or from
another session into the primary's session store, no longer fails the
stack. Examples are a type this release does not know, an alias, a
layer under `active:`, a channel under `memory:`, and a durable layer
outside `memory:<name>`. The stack builds every other layer, and
`Stack::set_aside` reports the ones it skipped as `SetAsideLayer` (the
layer, the declared type and the reason). Before, the open failed with
`CommitError::InvalidPlacement`, and so did every later read through a
stack once a pull brought such a declaration.

What this changes for you:

- `branch.stack()` opens on a branch whose schema holds a declaration
  it cannot build. Before, it failed with `InvalidPlacement`.
- A write naming a set-aside layer is refused with
  `CommitError::UnboundLayer`, and nothing is written, as for any
  layer the stack does not hold.
- The session store outranks the tree for a layer both declare, even
  when the stack sets its declaration aside: that layer is not built.
- A session store that declares one layer two ways declares it no way:
  the layer is set aside and not built.
- A declaration the stack makes itself (`Stack::declare`) that it
  cannot build still fails the open with `InvalidPlacement`. That
  declaration comes from the program, not from data.

Why: data that a peer, another release or another session wrote must
never stop a replica from opening, reading, committing or syncing. A
later release may add a type of layer, and a peer may not run the
commit's check.

''' + s[end:]

start = s.index('### A commit declaring a durable layer under a name no stack can open is refused')
end = s.index('### An agreed view selected alone is kept incrementally')
s = s[:start] + '''### A commit declaring a layer no stack can build is refused

[#1025](https://github.com/dialog-db/dialog-db/pull/1025).

A write of `dialog.layer/type` that no stack can build is refused at
the commit with `CommitError::InvalidPlacement`. That covers a type this
release does not know, an alias, a layer named `active:` or under it, a
channel under `memory:`, `session:` or `active:`, and a durable layer
whose name is not `memory:<name>` with `<name>` a branch name. Before,
it committed. Then every later open of a stack on that branch failed on
it, so one bad declaration bricked the branch. The check is the one the
open makes.

What this changes for you:

- A transaction that declares such a layer fails at the commit, and
  nothing is written. Through a stack or a bare branch, the result is
  the same.
- So does a commit whose rules write such a declaration, a command's
  rule asserting `(?layer :layer/type :branch)` from its payload: the
  check runs again on what the rules derived, before anything is
  minted.

Why: the commit is where the mistake can be refused without leaving
anything behind. What arrives already written is set aside instead
(the entry above).

''' + s[end:]
open(p, 'w').write(s)
