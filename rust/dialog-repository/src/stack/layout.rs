//! What each layer name of a stack stands for, and the layers built for
//! it.
//!
//! A layer's type is what its declaration says, and a stack builds a
//! layer for every name declared: a store in memory for a session
//! layer, a channel for a channel, a line read at the tree the primary
//! points it at for a durable layer. Three places declare a layer, a
//! later one outranking an earlier for the same name: the primary's
//! tree, the primary's session store ([`Branch::overlay`]) and the stack
//! itself ([`Stack::declare`](crate::Stack::declare)). The **resolution**
//! is what the three say together, read where the primary's head and its
//! session store stand.
//!
//! The stack resolves again whenever one of the three moved: a
//! declaration it holds itself at once, a dispatch through it that
//! declared a layer in the primary once its publish has won, and a move
//! of the primary it did not make (a pull, another stack or another
//! handle) or of its session store when a dispatch, a sync, a poll of a
//! subscription or a read through the stack next finds it. A layer the
//! resolution adds is built, empty, beside the others; one it drops is
//! no longer held: a write naming it is refused with
//! [`CommitError::UnboundLayer`], a read of it is empty, and a session
//! layer's rows are gone. A declaration that changes a layer's type is
//! both. Each change of what the stack holds moves its
//! [`generation`](Layout::generation) and schedules a poll: a
//! subscription evaluated at another generation evaluates afresh, since
//! a name its reads resolved may now stand for another layer.
//!
//! A dispatch that declares nothing leaves the resolution where it is:
//! its publish carries it from the head the dispatch began on to the one
//! it left, with no read. The primary's declarations are read again,
//! one range of the attribute index, only when the primary moved by
//! something the stack did not publish itself, or by a dispatch that
//! declared a layer it could not carry over.

use std::collections::HashMap;
use std::iter::{from_fn, once};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dialog_capability::Did;
use dialog_corpus::{Change, Changes, Entity, Selector, Value};
use parking_lot::{Mutex, RwLock};

use super::durable::{Durables, Pinned, claims, standing};
use crate::placement::{
    LayerDeclaration, LayerType, Layers, SetAsideLayer, buildable, control_layer, declarations,
    declared, layer_type_attr, memory_layer, session_layer,
};
use crate::{Branch, Channel, CommitError, Ephemeral, Revision, TreeEnv, TreeReference};

/// One session layer's store, and the slot of the one built after it.
struct Node {
    name: Entity,
    memory: Ephemeral,
    /// Whether the resolution names it a session layer now: one it
    /// dropped stays in the list, empty, and is held again if a later
    /// resolution names it so again.
    held: AtomicBool,
    next: OnceLock<Box<Node>>,
}

/// The stores of a stack's session layers, in the order they were
/// built: a list only ever appended to, whose entries never move, so a
/// store is lent for as long as the stack is
/// ([`Stack::layer`](crate::Stack::layer)), and reading it takes no lock.
#[derive(Default)]
struct Stores {
    first: OnceLock<Box<Node>>,
    /// Held while a store is appended, so two builds of one name build
    /// it once.
    building: Mutex<()>,
}

impl Stores {
    fn nodes(&self) -> impl Iterator<Item = &Node> {
        let mut at = self.first.get();
        from_fn(move || {
            let node = at?;
            at = node.next.get();
            Some(&**node)
        })
    }

    fn node(&self, name: &Entity) -> Option<&Node> {
        self.nodes().find(|node| node.name == *name)
    }

    /// Hold the store of `name`, appending an empty one if there is none.
    fn hold(&self, name: &Entity) {
        let _building = self.building.lock();
        if let Some(node) = self.node(name) {
            node.held.store(true, Ordering::Release);
            return;
        }
        let mut slot = &self.first;
        while let Some(node) = slot.get() {
            slot = &node.next;
        }
        // The slot is the last, and building is held: nothing else sets it.
        let _ = slot.set(Box::new(Node {
            name: name.clone(),
            memory: Ephemeral::new(),
            held: AtomicBool::new(true),
            next: OnceLock::new(),
        }));
    }

    /// Hold the store of `name` no more, emptied.
    fn release(&self, name: &Entity) {
        if let Some(node) = self.node(name) {
            node.held.store(false, Ordering::Release);
            node.memory.clear();
        }
    }
}

/// What the stack resolved, and where it read it.
#[derive(Default)]
struct State {
    /// The tree of the primary whose declarations `committed` holds.
    at: Option<TreeReference>,
    /// The sequence the primary's session store stood at when
    /// `overlaid` was read.
    overlay: u64,
    committed: HashMap<Entity, LayerType>,
    overlaid: HashMap<Entity, LayerType>,
    /// The declarations of the primary's tree no stack can build, set
    /// aside ([`SetAsideLayer`]).
    committed_aside: Vec<SetAsideLayer>,
    /// Those of the primary's session store.
    overlaid_aside: Vec<SetAsideLayer>,
    /// What the stack declares itself.
    held: Changes,
    /// The layers built for the resolution, every stack's three left
    /// out, in the order they were built.
    built: Vec<(Entity, LayerType)>,
    /// The channels [`Stack::channel`](crate::Stack::channel) created,
    /// which no declaration names.
    created: Vec<Entity>,
    /// Most recent removal, replacement, or change to session/channel membership.
    rebuilt_at: u64,
    /// Durable layers added since `rebuilt_at`, ordered by generation.
    attached: Vec<(u64, Entity)>,
}

impl State {
    /// What the three places declare together. A declaration of the
    /// session store set aside outranks the tree's of the same layer as
    /// any of its declarations does: the layer is not built.
    fn resolved(&self) -> Result<Vec<(Entity, LayerType)>, CommitError> {
        let mut committed = self.committed.clone();
        for aside in &self.overlaid_aside {
            committed.remove(&aside.layer);
        }
        let mut layers = Layers::of(committed, self.overlaid.clone());
        layers.lay(&self.held)?;
        Ok(layers.layers())
    }
}

/// A declaration a published commit wrote into the primary: the layer,
/// whether it was asserted, and the type it names.
pub(crate) type Declared = (Entity, bool, Value);

/// The `dialog.layer/type` writes among `changes`, a commit's writes
/// into the primary.
pub(crate) fn declared_in(changes: &Changes) -> Vec<Declared> {
    let the = layer_type_attr();
    changes
        .iter()
        .filter(|(_, attribute, _)| **attribute == the)
        .map(|(of, _, change)| match change {
            Change::Assert(value, _) => (of.clone(), true, value.clone()),
            Change::Retract(value) => (of.clone(), false, value.clone()),
        })
        .collect()
}

/// The layers of a stack, what each name stands for, and where that was
/// read (see the [module docs](self)). Shared by every clone of the
/// stack and every transaction through it.
pub(crate) struct Layout {
    primary: Branch,
    profile: Did,
    /// The stack's own layer, `session:`.
    own: Ephemeral,
    stores: Stores,
    state: RwLock<State>,
    durables: RwLock<Arc<Durables>>,
    /// The channels but the loopback: those declared, then those
    /// created.
    channels: RwLock<Vec<Channel>>,
    generation: AtomicU64,
    scheduled: Arc<AtomicBool>,
}

impl Layout {
    /// The layout of a stack on `primary` by `profile`, whose own layer
    /// is `own`, holding `held`, its own declarations, with none built.
    pub(crate) fn new(
        primary: &Branch,
        profile: &Did,
        own: Ephemeral,
        held: Changes,
        scheduled: Arc<AtomicBool>,
    ) -> Self {
        Self {
            primary: primary.clone(),
            profile: profile.clone(),
            own,
            stores: Stores::default(),
            state: RwLock::new(State {
                held,
                ..State::default()
            }),
            durables: RwLock::new(Arc::new(Durables::new(primary, Vec::new(), profile))),
            channels: RwLock::new(Vec::new()),
            generation: AtomicU64::new(0),
            scheduled,
        }
    }

    /// Resolve at `head` and the primary's session store as it stands,
    /// and build what is declared, as a stack does when it opens. A
    /// declaration the stack holds itself that it cannot build (a
    /// channel or a durable layer under a name its type does not take,
    /// an alias) fails it, with nothing built; one the primary's tree or
    /// session store holds is set aside ([`SetAsideLayer`]), since a
    /// peer or another release may have written it, and every other
    /// layer is built.
    pub(crate) async fn open(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        let (committed, overlaid, sequence) = self.read(head, store, true, true).await?;
        let mut state = self.state.write();
        state.at = head.map(|head| head.tree.clone());
        (state.committed, state.committed_aside) = committed.unwrap_or_default();
        (state.overlaid, state.overlaid_aside) = overlaid.unwrap_or_default();
        state.overlay = sequence;
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, true)?;
        Ok(())
    }

    /// The declarations the primary's tree at `head` holds, when `tree`,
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
        let overlaid =
            overlay.then(|| declarations(session.scan(&Selector::new().the(layer_type_attr()))));
        Ok((committed, overlaid, sequence))
    }

    /// Resolve again where `head`, a head of the primary, and its session
    /// store stand, when the stack last resolved elsewhere, and build
    /// what changed. Answers whether what the stack holds changed. With
    /// both where they were, it costs a comparison of two trees and of
    /// two sequences.
    pub(crate) async fn resolve(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<bool, CommitError> {
        let at = head.map(|head| head.tree.clone());
        let sequence = self.primary.overlay().revision().sequence;
        let (tree, overlay) = {
            let state = self.state.read();
            (state.at != at, state.overlay != sequence)
        };
        if !tree && !overlay {
            return Ok(false);
        }
        let (committed, overlaid, sequence) = self.read(head, store, tree, overlay).await?;
        let mut state = self.state.write();
        if let Some(committed) = committed {
            (state.committed, state.committed_aside) = committed;
            state.at = at;
        }
        if let Some(overlaid) = overlaid {
            (state.overlaid, state.overlaid_aside) = overlaid;
            state.overlay = sequence;
        }
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)
    }

    /// A commit through the stack built on `base` was published at
    /// `tip`, writing `writes` into the primary: the resolution, read
    /// at `base`, is carried to `tip` with those declarations laid over
    /// it, and what they change is built. One read elsewhere is left to
    /// be read again.
    pub(crate) fn published(
        &self,
        base: Option<&TreeReference>,
        tip: &TreeReference,
        writes: &[Declared],
    ) -> Result<(), CommitError> {
        let mut state = self.state.write();
        if state.at.as_ref() != base {
            return Ok(());
        }
        state.at = Some(tip.clone());
        if writes.is_empty() {
            return Ok(());
        }
        for (layer, asserted, value) in writes {
            state.committed_aside.retain(|aside| aside.layer != *layer);
            match declared(layer, value) {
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
        }
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)?;
        Ok(())
    }

    /// Hold `declaration`, the stack's own, and build what it changes.
    pub(crate) fn declare(&self, declaration: impl dialog_corpus::Statement) {
        let mut state = self.state.write();
        declaration.assert(&mut state.held);
        // A declaration naming no type of layer builds nothing; the open
        // of a stack holding it fails.
        if let Ok(resolved) = state.resolved() {
            let _ = self.build(&mut state, resolved, false);
        }
    }

    /// What the stack declares itself.
    pub(crate) fn declared(&self) -> Changes {
        self.state.read().held.clone()
    }

    /// The declarations of the primary's tree and of its session store
    /// that no stack can build, set aside where the stack last resolved:
    /// the tree's first, each by layer name; then those a durable layer's
    /// tree holds, which no stack reads, in the layers' order.
    pub(crate) fn set_aside(&self) -> Vec<SetAsideLayer> {
        let state = self.state.read();
        let mut committed = state.committed_aside.clone();
        let mut overlaid = state.overlaid_aside.clone();
        committed.sort_by_key(|aside| aside.layer.to_string());
        overlaid.sort_by_key(|aside| aside.layer.to_string());
        committed.extend(overlaid);
        committed.extend(self.durables().set_aside());
        committed
    }

    /// Build the layers `resolved` names that are not built, and drop the
    /// built ones it no longer names. A layer no stack can build (see
    /// [`buildable`]), which only the stack's own declarations still
    /// hold, fails, when `strict`, with nothing built, and is otherwise
    /// left unbuilt. Answers whether what the stack holds changed.
    fn build(
        &self,
        state: &mut State,
        resolved: Vec<(Entity, LayerType)>,
        strict: bool,
    ) -> Result<bool, CommitError> {
        let (memory, own, control) = (memory_layer(), session_layer(), control_layer());
        let mut wanted = Vec::with_capacity(resolved.len());
        for (layer, kind) in resolved {
            match buildable(&layer, kind) {
                Err(error) if strict => return Err(error),
                Err(_) => continue,
                Ok(()) => {}
            }
            if layer == memory || layer == own || layer == control || kind == LayerType::Alias {
                continue;
            }
            wanted.push((layer, kind));
        }
        let dropped: Vec<(Entity, LayerType)> = state
            .built
            .iter()
            .filter(|built| !wanted.contains(built))
            .cloned()
            .collect();
        let added: Vec<(Entity, LayerType)> = wanted
            .iter()
            .filter(|layer| !state.built.contains(layer))
            .cloned()
            .collect();
        if dropped.is_empty() && added.is_empty() {
            return Ok(false);
        }
        let mut durables = false;
        for (layer, kind) in &dropped {
            match kind {
                LayerType::Session => self.stores.release(layer),
                LayerType::Channel if !state.created.contains(layer) => {
                    self.channels
                        .write()
                        .retain(|channel| channel.entity() != layer);
                }
                LayerType::Channel => {}
                LayerType::Branch => durables = true,
                LayerType::Alias => unreachable!("aliases are never built"),
            }
        }
        state.built.retain(|built| !dropped.contains(built));
        for (layer, kind) in &added {
            match kind {
                LayerType::Session => self.stores.hold(layer),
                LayerType::Channel => {
                    let mut channels = self.channels.write();
                    if !channels.iter().any(|channel| channel.entity() == layer) {
                        channels.push(Channel::new(layer.clone()));
                    }
                }
                LayerType::Branch => durables = true,
                LayerType::Alias => unreachable!("aliases are never built"),
            }
            state.built.push((layer.clone(), *kind));
        }
        if durables {
            self.rebuild_durables(state);
        }
        let next = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        if dropped.is_empty() && added.iter().all(|(_, kind)| *kind == LayerType::Branch) {
            state
                .attached
                .extend(added.into_iter().map(|(name, _)| (next, name)));
        } else {
            state.attached.clear();
            state.rebuilt_at = next;
        }
        // What a stack builds when it opens, no subscription has read.
        if !strict {
            self.scheduled.store(true, Ordering::Release);
        }
        Ok(true)
    }

    /// Replace the durable layers with those `state` built, each held
    /// where it was, and one added held nowhere until read: the layers
    /// are read again at the next head they are read at.
    fn rebuild_durables(&self, state: &State) {
        let layers: Vec<Entity> = state
            .built
            .iter()
            .filter(|(_, kind)| *kind == LayerType::Branch)
            .map(|(layer, _)| layer.clone())
            .collect();
        let mut held = self.durables.write();
        let pinned = held.pinned();
        let revisions = layers
            .iter()
            .map(|layer| {
                let at = held.layers().iter().position(|old| old == layer)?;
                pinned.revisions.get(at).cloned().flatten()
            })
            .collect();
        let kept = layers.iter().all(|layer| held.layers().contains(layer));
        let durables = Durables::new(&self.primary, layers, &self.profile).carrying(&held);
        durables.set(Pinned {
            at: if kept { pinned.at } else { None },
            revisions,
        });
        *held = Arc::new(durables);
    }

    /// How many times what the stack holds changed since it opened.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Whether only empty, unrelated durable layers were attached since the
    /// caller evaluated. A populated layer could introduce rules even for
    /// a query whose data reads are all elsewhere.
    pub(crate) fn retains(&self, since: u64, names: &[Entity], head: Option<&Revision>) -> bool {
        let state = self.state.read();
        if since < state.rebuilt_at {
            return false;
        }
        let durables = self.durables();
        let pinned = durables.pinned();
        if pinned.at.as_ref() != head.map(|r| &r.tree) {
            return false;
        }
        let first = state
            .attached
            .partition_point(|(generation, _)| *generation <= since);
        state.attached[first..].iter().all(|(_, name)| {
            !names.contains(name)
                && durables
                    .layers()
                    .iter()
                    .position(|layer| layer == name)
                    .is_some_and(|at| pinned.revisions.get(at).is_some_and(Option::is_none))
        })
    }

    /// The durable layers, as last built.
    pub(crate) fn durables(&self) -> Arc<Durables> {
        self.durables.read().clone()
    }

    /// The session layers held, by name, in the order they were built;
    /// the stack's own not among them.
    pub(crate) fn sessions(&self) -> Vec<(Entity, Ephemeral)> {
        self.stores
            .nodes()
            .filter(|node| node.held.load(Ordering::Acquire))
            .map(|node| (node.name.clone(), node.memory.clone()))
            .collect()
    }

    /// The memory layers held: the stack's own first, then the session
    /// layers in the order they were built.
    pub(crate) fn memories(&self) -> Vec<(Entity, Ephemeral)> {
        once((session_layer(), self.own.clone()))
            .chain(self.sessions())
            .collect()
    }

    /// The store of the session layer `name`, if one is held.
    pub(crate) fn session(&self, name: &Entity) -> Option<&Ephemeral> {
        let node = self.stores.node(name)?;
        node.held.load(Ordering::Acquire).then_some(&node.memory)
    }

    /// The channels but the loopback: those declared, then those created.
    pub(crate) fn channels(&self) -> Vec<Channel> {
        self.channels.read().clone()
    }

    /// The channel named `name` but the loopback, if one is held.
    pub(crate) fn channel(&self, name: &Entity) -> Option<Channel> {
        self.channels
            .read()
            .iter()
            .find(|channel| channel.entity() == name)
            .cloned()
    }

    /// Create the channel `name` unless one is held: its row, `<name>
    /// dialog.layer/type channel:`, is written into the stack's own
    /// layer. Answers the channel and whether it was created.
    pub(crate) fn create(&self, name: &Entity) -> Result<(Channel, bool), CommitError> {
        let mut state = self.state.write();
        let mut channels = self.channels.write();
        if let Some(channel) = channels.iter().find(|channel| channel.entity() == name) {
            return Ok((channel.clone(), false));
        }
        let mut changes = Changes::new();
        dialog_corpus::Statement::assert(
            LayerDeclaration::new(name.clone(), LayerType::Channel),
            &mut changes,
        );
        self.own.apply(changes)?;
        let channel = Channel::new(name.clone());
        channels.push(channel.clone());
        state.created.push(name.clone());
        Ok((channel, true))
    }

    /// The session layers and channels built for the resolution, in the
    /// order they were built, then the durable layers, then the channels
    /// created that no declaration names.
    pub(crate) fn names(&self) -> Vec<Entity> {
        let state = self.state.read();
        let ordered = state
            .built
            .iter()
            .filter(|(_, kind)| *kind != LayerType::Branch)
            .map(|(layer, _)| layer.clone());
        let durables = self.durables().layers().to_vec();
        let created = state
            .created
            .iter()
            .filter(|layer| !state.built.iter().any(|(built, _)| built == *layer))
            .cloned();
        ordered
            .chain(durables)
            .chain(created.collect::<Vec<_>>())
            .collect()
    }
}

/// The declarations one place holds, by layer, and those set aside.
type Declarations = (HashMap<Entity, LayerType>, Vec<SetAsideLayer>);

/// The declarations the primary's tree `root` holds, by layer: of each
/// layer's `dialog.layer/type` cell, the claim `last` elects; and those
/// set aside.
async fn committed(
    durables: &Durables,
    root: &TreeReference,
    store: &dyn TreeEnv,
) -> Result<Declarations, CommitError> {
    let archive = durables.archive();
    let mut cells: HashMap<Entity, (Value, Option<_>)> = HashMap::new();
    for (of, value, versions) in claims(&archive, root, &layer_type_attr(), None, store).await? {
        let standing = standing(&versions);
        match cells.get(&of) {
            Some((_, held)) if *held >= standing => {}
            _ => {
                cells.insert(of, (value, standing));
            }
        }
    }
    let mut built = HashMap::with_capacity(cells.len());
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
}
