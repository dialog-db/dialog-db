# Glossary

- **layer:** a named store of facts a stack reads and writes. Its kind
  (in-memory, durable, channel) comes from its declaration, not its name.
- **primary:** the branch's own tree, named `memory:`.
- **own layer:** the stack's in-memory layer, named `session:`. The one
  fixed root: where the stack records what it knows about its other
  layers.
- **durable layer:** a layer declared to be a persistent tree, whose
  pointer (the revision it stands at) is a pair of facts in the primary.
- **channel:** a layer with two ends. Rules read on it what the Rust
  side put there, and what rules write to it arrives at the Rust side;
  its rows live for one tick inside a dispatch. Channels need no declaration: a layer nothing
  declares is a channel. The Rust side opens one, which asserts a row
  into `session:`, so a rule can tell that a channel is open. One that is
  not open takes writes that go nowhere and reads as empty.
- **active layer:** the layer a write that names none lands in. Today the
  `dialog.session/layer` row of `session:`, called the selection in the
  code.
- **composite:** an ordered set of layers read together. Its members and
  their order are facts. The default source of a read that names none.
- **resolution:** deciding which store, at which revision, a read's
  source stands for.
- **demand cover:** the key ranges an evaluation read, which a
  subscription's poll tests each change against.
