p = 'rust/dialog-repository/src/stack/layout.rs'
s = open(p).read()
old = '''/// Read a declaration the stack's own dispatch published into the
/// primary as one the stack builds, or as one it sets aside.
fn declared_as(layer: &Entity, value: &Value) -> Result<LayerType, SetAsideLayer> {
    declared(layer, value)
}

'''
assert old in s
s = s.replace(old, '')
s = s.replace('match declared_as(layer, value) {', 'match declared(layer, value) {')
open(p, 'w').write(s)

p = 'rust/dialog-repository/src/stack.rs'
s = open(p).read()
old = '''    pub fn layers(&self) -> Vec<Entity> {'''
i = s.index(old)
# find doc comment start before
doc = s.rfind('\n\n', 0, i) + 2
new = '''    /// The layer declarations of the primary's tree and of its session
    /// store that this stack set aside, since no stack can build them: a
    /// `dialog.layer/type` this release does not know, or a name its
    /// type does not take (an alias, a channel under `memory:`, a
    /// durable layer outside `memory:<name>`). Data a peer, another
    /// release or another session wrote never fails the open, a read or
    /// a dispatch: the stack builds every other layer, and reports these
    /// here, the tree's first. A write naming one is refused with
    /// [`CommitError::UnboundLayer`], as for any layer the stack does
    /// not hold. A declaration the stack makes itself
    /// ([`declare`](Self::declare)) is the program's, and one it cannot
    /// build still fails the open.
    pub fn set_aside(&self) -> Vec<crate::SetAsideLayer> {
        self.inner.layout.set_aside()
    }

'''
s = s[:doc] + new + s[doc:]
open(p, 'w').write(s)
