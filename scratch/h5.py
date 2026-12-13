p = 'rust/dialog-repository/src/placement.rs'
s = open(p).read()
old = s[s.index('/// The declarations among `types`, the `dialog.layer/type` facts one'):]
old = old[:old.index('    (built, aside)\n}\n') + len('    (built, aside)\n}\n')]
new = '''/// The declarations among `types`, the `dialog.layer/type` facts one
/// place holds, by layer, and those set aside. A place declares a layer
/// once: of several facts of one layer, the last stands, and is built
/// or set aside alone.
pub(crate) fn declarations(
    types: impl IntoIterator<Item = Fact>,
) -> (HashMap<Entity, LayerType>, Vec<SetAsideLayer>) {
    let mut standing: Vec<(Entity, Value)> = Vec::new();
    for fact in types {
        standing.retain(|(layer, _)| *layer != fact.of);
        standing.push((fact.of, fact.is));
    }
    let mut built = HashMap::new();
    let mut aside = Vec::new();
    for (layer, value) in standing {
        match declared(&layer, &value) {
            Ok(kind) => {
                built.insert(layer, kind);
            }
            Err(set) => aside.push(set),
        }
    }
    (built, aside)
}
'''
s = s.replace(old, new)
open(p, 'w').write(s)

p = 'rust/dialog-repository/src/stack/layout.rs'
s = open(p).read()
old = '''    /// What the three places declare together.
    fn resolved(&self) -> Result<Vec<(Entity, LayerType)>, CommitError> {
        let mut layers = Layers::of(self.committed.clone(), self.overlaid.clone());'''
new = '''    /// What the three places declare together. A declaration of the
    /// session store set aside outranks the tree's of the same layer as
    /// any of its declarations does: the layer is not built.
    fn resolved(&self) -> Result<Vec<(Entity, LayerType)>, CommitError> {
        let mut committed = self.committed.clone();
        for aside in &self.overlaid_aside {
            committed.remove(&aside.layer);
        }
        let mut layers = Layers::of(committed, self.overlaid.clone());'''
assert old in s
s = s.replace(old, new)
open(p, 'w').write(s)
