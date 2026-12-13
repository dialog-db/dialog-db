import re
p = 'rust/dialog-repository/src/placement.rs'
s = open(p).read()
old = '''/// The declarations among `types`, the `dialog.layer/type` facts one
/// place holds, by layer.
pub(crate) fn declarations(
    types: impl IntoIterator<Item = Fact>,
) -> Result<HashMap<Entity, LayerType>, CommitError> {
    let mut declared = HashMap::new();
    for fact in types {
        let kind = scheme(&fact.of, &fact.is)?;
        declared.insert(fact.of, kind);
    }
    Ok(declared)
}
'''
new = '''/// Check that a stack can build `layer` declared `kind`: not an alias
/// nor named under [`ACTIVE`] ([`alias_name`]), and, but for the three
/// every stack has, a channel named as one ([`channel_name`]) and a
/// durable layer named `memory:<name>` ([`durable_name`]).
pub(crate) fn buildable(layer: &Entity, kind: LayerType) -> Result<(), CommitError> {
    alias_name(layer, kind)?;
    if *layer == memory_layer() || *layer == session_layer() || *layer == control_layer() {
        return Ok(());
    }
    match kind {
        LayerType::Alias | LayerType::Session => Ok(()),
        LayerType::Channel => channel_name(layer),
        LayerType::Branch => durable_name(layer),
    }
}

/// A `dialog.layer/type` declaration in the primary's tree or its
/// session store that no stack can build: it names no type of layer
/// this release knows, or a name its type does not take. A peer, an
/// older or newer release, or another session may have written it, so
/// a stack does not fail on it: it sets it aside, builds every other
/// layer, and reports it ([`Stack::set_aside`](crate::Stack::set_aside)),
/// as the rule analysis sets aside a rule it cannot carry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetAsideLayer {
    /// The layer declared.
    pub layer: Entity,
    /// The `dialog.layer/type` it was declared with.
    pub declared: Value,
    /// Why no stack can build it.
    pub reason: String,
}

/// Read `value`, the `dialog.layer/type` of `layer` in the primary's
/// tree or its session store, as a layer a stack builds, or as one it
/// sets aside.
pub(crate) fn declared(layer: &Entity, value: &Value) -> Result<LayerType, SetAsideLayer> {
    scheme(layer, value)
        .and_then(|kind| buildable(layer, kind).map(|()| kind))
        .map_err(|error| SetAsideLayer {
            layer: layer.clone(),
            declared: value.clone(),
            reason: error.to_string(),
        })
}

/// The declarations among `types`, the `dialog.layer/type` facts one
/// place holds, by layer, and those set aside.
pub(crate) fn declarations(
    types: impl IntoIterator<Item = Fact>,
) -> (HashMap<Entity, LayerType>, Vec<SetAsideLayer>) {
    let mut built = HashMap::new();
    let mut aside = Vec::new();
    for fact in types {
        match declared(&fact.of, &fact.is) {
            Ok(kind) => {
                built.insert(fact.of, kind);
            }
            Err(set) => aside.push(set),
        }
    }
    (built, aside)
}
'''
assert old in s
s = s.replace(old, new)
open(p, 'w').write(s)

p = 'rust/dialog-repository/src/lib.rs'
s = open(p).read()
s = s.replace('''    ACTIVE, CONTROL, LayerDeclaration, LayerType, MEMORY, SESSION, active_layer, alias_attr,''', '''    ACTIVE, CONTROL, LayerDeclaration, LayerType, MEMORY, SESSION, SetAsideLayer, active_layer,
    alias_attr,''', 1)
open(p, 'w').write(s)
