p = 'rust/dialog-repository/src/stack/layout.rs'
s = open(p).read()

def rep(old, new):
    global s
    assert old in s, old
    s = s.replace(old, new, 1)

rep('''use crate::placement::{
    LayerDeclaration, LayerType, Layers, alias_name, channel_name, control_layer, declarations,
    durable_name, layer_type_attr, memory_layer, scheme, session_layer,
};''', '''use crate::placement::{
    LayerDeclaration, LayerType, Layers, SetAsideLayer, buildable, control_layer, declarations,
    declared, layer_type_attr, memory_layer, session_layer,
};''')

rep('''    committed: HashMap<Entity, LayerType>,
    overlaid: HashMap<Entity, LayerType>,
    /// What the stack declares itself.''', '''    committed: HashMap<Entity, LayerType>,
    overlaid: HashMap<Entity, LayerType>,
    /// The declarations of the primary's tree no stack can build, set
    /// aside ([`SetAsideLayer`]).
    committed_aside: Vec<SetAsideLayer>,
    /// Those of the primary's session store.
    overlaid_aside: Vec<SetAsideLayer>,
    /// What the stack declares itself.''')

rep('''    /// Resolve at `head` and the primary's session store as it stands,
    /// and build what is declared, as a stack does when it opens: a
    /// channel or a durable layer declared under a name its type does not
    /// take fails it, with nothing built.''', '''    /// Resolve at `head` and the primary's session store as it stands,
    /// and build what is declared, as a stack does when it opens. A
    /// declaration the stack holds itself that it cannot build (a
    /// channel or a durable layer under a name its type does not take,
    /// an alias) fails it, with nothing built; one the primary's tree or
    /// session store holds is set aside ([`SetAsideLayer`]), since a
    /// peer or another release may have written it, and every other
    /// layer is built.''')

rep('''        let (committed, overlaid, sequence) = self.read(head, store, true, true).await?;
        let mut state = self.state.write();
        state.at = head.map(|head| head.tree.clone());
        state.committed = committed.unwrap_or_default();
        state.overlaid = overlaid.unwrap_or_default();
        state.overlay = sequence;''', '''        let (committed, overlaid, sequence) = self.read(head, store, true, true).await?;
        let mut state = self.state.write();
        state.at = head.map(|head| head.tree.clone());
        (state.committed, state.committed_aside) = committed.unwrap_or_default();
        (state.overlaid, state.overlaid_aside) = overlaid.unwrap_or_default();
        state.overlay = sequence;''')

rep('''    /// The declarations the primary's tree at `head` holds, when `tree`,
    /// and its session store, when `overlay`, with the sequence the store
    /// stood at.
    async fn read(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
        tree: bool,
        overlay: bool,
    ) -> Result<
        (
            Option<HashMap<Entity, LayerType>>,
            Option<HashMap<Entity, LayerType>>,
            u64,
        ),
        CommitError,
    > {
        let session = self.primary.overlay();
        let sequence = session.revision().sequence;
        let committed = match (tree, head) {
            (false, _) => None,
            (true, None) => Some(HashMap::new()),
            (true, Some(head)) => Some(committed(&self.durables(), &head.tree, store).await?),
        };
        let overlaid = if overlay {
            Some(declarations(
                session.scan(&Selector::new().the(layer_type_attr())),
            )?)
        } else {
            None
        };
        Ok((committed, overlaid, sequence))
    }''', '''    /// The declarations the primary's tree at `head` holds, when `tree`,
    /// and its session store, when `overlay`, each with those set aside,
    /// and the sequence the store stood at.
    async fn read(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
        tree: bool,
        overlay: bool,
    ) -> Result<(Option<Declarations>, Option<Declarations>, u64), CommitError> {
        let session = self.primary.overlay();
        let sequence = session.revision().sequence;
        let committed = match (tree, head) {
            (false, _) => None,
            (true, None) => Some(Declarations::default()),
            (true, Some(head)) => Some(committed(&self.durables(), &head.tree, store).await?),
        };
        let overlaid = overlay
            .then(|| declarations(session.scan(&Selector::new().the(layer_type_attr()))));
        Ok((committed, overlaid, sequence))
    }''')

rep('''        if let Some(committed) = committed {
            state.committed = committed;
            state.at = at;
        }
        if let Some(overlaid) = overlaid {
            state.overlaid = overlaid;
            state.overlay = sequence;
        }''', '''        if let Some(committed) = committed {
            (state.committed, state.committed_aside) = committed;
            state.at = at;
        }
        if let Some(overlaid) = overlaid {
            (state.overlaid, state.overlaid_aside) = overlaid;
            state.overlay = sequence;
        }''')

rep('''        for (layer, asserted, value) in declared {
            let kind = scheme(layer, value)?;
            if *asserted {
                state.committed.insert(layer.clone(), kind);
            } else if state.committed.get(layer) == Some(&kind) {
                state.committed.remove(layer);
            }
        }''', '''        for (layer, asserted, value) in declared {
            state.committed_aside.retain(|aside| aside.layer != *layer);
            match declared_as(layer, value) {
                Ok(kind) if *asserted => {
                    state.committed.insert(layer.clone(), kind);
                }
                Ok(kind) => {
                    if state.committed.get(layer) == Some(&kind) {
                        state.committed.remove(layer);
                    }
                }
                Err(aside) if *asserted => {
                    state.committed.remove(layer);
                    state.committed_aside.push(aside);
                }
                Err(_) => {}
            }
        }''')

rep('''    /// What the stack declares itself.
    pub(crate) fn declared(&self) -> Changes {
        self.state.read().held.clone()
    }
''', '''    /// What the stack declares itself.
    pub(crate) fn declared(&self) -> Changes {
        self.state.read().held.clone()
    }

    /// The declarations of the primary's tree and of its session store
    /// that no stack can build, set aside where the stack last resolved:
    /// the tree's first, each by layer name.
    pub(crate) fn set_aside(&self) -> Vec<SetAsideLayer> {
        let state = self.state.read();
        let mut committed = state.committed_aside.clone();
        let mut overlaid = state.overlaid_aside.clone();
        committed.sort_by_key(|aside| aside.layer.to_string());
        overlaid.sort_by_key(|aside| aside.layer.to_string());
        committed.extend(overlaid);
        committed
    }
''')

rep('''    /// Build the layers `resolved` names that are not built, and drop the
    /// built ones it no longer names. A channel or a durable layer named
    /// for what its type does not take fails, when `strict`, with nothing
    /// built, and is otherwise left unbuilt. Answers whether what the
    /// stack holds changed.''', '''    /// Build the layers `resolved` names that are not built, and drop the
    /// built ones it no longer names. A layer no stack can build (see
    /// [`buildable`]), which only the stack's own declarations still
    /// hold, fails, when `strict`, with nothing built, and is otherwise
    /// left unbuilt. Answers whether what the stack holds changed.''')

rep('''        for (layer, kind) in resolved {
            if let Err(error) = alias_name(&layer, kind) {
                if strict {
                    return Err(error);
                }
                continue;
            }
            if layer == memory || layer == own || layer == control {
                continue;
            }
            let named = match kind {
                LayerType::Alias => continue,
                LayerType::Session => Ok(()),
                LayerType::Channel => channel_name(&layer),
                LayerType::Branch => durable_name(&layer),
            };
            match named {
                Ok(()) => wanted.push((layer, kind)),
                Err(error) if strict => return Err(error),
                Err(_) => {}
            }
        }''', '''        for (layer, kind) in resolved {
            match buildable(&layer, kind) {
                Err(error) if strict => return Err(error),
                Err(_) => continue,
                Ok(()) => {}
            }
            if layer == memory || layer == own || layer == control || kind == LayerType::Alias {
                continue;
            }
            wanted.push((layer, kind));
        }''')

rep('''/// The declarations the primary's tree `root` holds, by layer: of each
/// layer's `dialog.layer/type` cell, the claim `last` elects.
async fn committed(
    durables: &Durables,
    root: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<HashMap<Entity, LayerType>, CommitError> {''', '''/// The declarations one place holds, by layer, and those set aside.
type Declarations = (HashMap<Entity, LayerType>, Vec<SetAsideLayer>);

/// Read a declaration the stack's own dispatch published into the
/// primary as one the stack builds, or as one it sets aside.
fn declared_as(layer: &Entity, value: &Value) -> Result<LayerType, SetAsideLayer> {
    declared(layer, value)
}

/// The declarations the primary's tree `root` holds, by layer: of each
/// layer's `dialog.layer/type` cell, the claim `last` elects; and those
/// set aside.
async fn committed(
    durables: &Durables,
    root: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<Declarations, CommitError> {''')

rep('''    let mut declared = HashMap::with_capacity(cells.len());
    for (layer, (value, _)) in cells {
        let kind = scheme(&layer, &value)?;
        declared.insert(layer, kind);
    }
    Ok(declared)
}''', '''    let mut built = HashMap::with_capacity(cells.len());
    let mut aside = Vec::new();
    for (layer, (value, _)) in cells {
        match declared(&layer, &value) {
            Ok(kind) => {
                built.insert(layer, kind);
            }
            Err(set) => aside.push(set),
        }
    }
    Ok((built, aside))
}''')
open(p, 'w').write(s)
