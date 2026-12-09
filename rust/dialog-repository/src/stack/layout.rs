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

use std::collections::{HashMap, HashSet};
use std::iter::{from_fn, once};
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dialog_capability::Did;
use dialog_corpus::{Change, Changes, Entity, Selector, Value};
use parking_lot::{Mutex, RwLock};

use super::durable::{Durables, Pinned, claims, standing};
use crate::placement::{
    LayerDeclaration, LayerType, Layers, channel_name, control_layer, declarations, durable_name,
    layer_type_attr, memory_layer, scheme, session_layer,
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

    /// Hold the store of `name`, empty: appended if there is none, and
    /// emptied if it is held again after it was released. A layer
    /// declared again is a new layer, so nothing written into the store
    /// of the one dropped, before or after it was dropped, comes back.
    fn hold(&self, name: &Entity) {
        let _building = self.building.lock();
        if let Some(node) = self.node(name) {
            if !node.held.load(Ordering::Acquire) {
                node.memory.clear();
                node.held.store(true, Ordering::Release);
            }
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
    /// What the stack declares itself.
    held: Changes,
    /// The layers built for the resolution, every stack's three left
    /// out, in the order they were built.
    built: Vec<(Entity, LayerType)>,
    /// The channels [`Stack::channel`](crate::Stack::channel) created,
    /// which no declaration names.
    created: Vec<Entity>,
}

impl State {
    /// What the three places declare together, a declaration naming no
    /// type of layer refused, as a stack refuses it when it opens.
    fn resolved(&self) -> Result<Vec<(Entity, LayerType)>, CommitError> {
        let mut layers = Layers::of(self.committed.clone(), self.overlaid.clone());
        layers.lay(&self.held)?;
        Ok(layers.layers())
    }

    /// What the three places declare together, as a live stack reads
    /// them: a declaration naming no type of layer declares nothing.
    fn laid(&self) -> Vec<(Entity, LayerType)> {
        let mut layers = Layers::of(self.committed.clone(), self.overlaid.clone());
        layers.lay_valid(&self.held);
        layers.layers()
    }
}

/// What one place declares, as a live stack reads it: the type each
/// layer's declaration names, elected among the claims of its cell that
/// name a type of layer, and the layers whose cell holds claims none of
/// which does. A claim naming no type of layer declares nothing and
/// unseats nothing: a layer of `disputed` keeps the type the stack held
/// for it in this place, so a typo neither drops a layer nor empties its
/// store, whichever place it lies in and however the stack comes to read
/// it.
#[derive(Default)]
struct Place {
    declared: HashMap<Entity, LayerType>,
    disputed: HashSet<Entity>,
}

impl Place {
    /// What this place declares, laid over `held`, what the stack held
    /// for it.
    fn laid_over(mut self, held: &HashMap<Entity, LayerType>) -> HashMap<Entity, LayerType> {
        for layer in self.disputed {
            if let Some(kind) = held.get(&layer) {
                self.declared.insert(layer, *kind);
            }
        }
        self.declared
    }
}

/// What one read of the places declaring layers found: the primary's
/// tree, its session store, and the sequence the store stood at.
pub(super) struct Read {
    committed: Option<Place>,
    overlaid: Option<Place>,
    sequence: u64,
}

/// A resolution begun: the tree it reads at, where the stack stood when
/// it began, and which places it reads again.
pub(super) struct Pending {
    at: Option<TreeReference>,
    seen: Option<TreeReference>,
    sequence: u64,
    pub(super) tree: bool,
    pub(super) overlay: bool,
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
    /// and build what is declared, as a stack does when it opens: a
    /// channel or a durable layer declared under a name its type does not
    /// take fails it, with nothing built.
    pub(crate) async fn open(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        let read = self.read(head, store, true, true, true).await?;
        let mut state = self.state.write();
        state.at = head.map(|head| head.tree.clone());
        state.committed = read
            .committed
            .map(|place| place.declared)
            .unwrap_or_default();
        state.overlaid = read
            .overlaid
            .map(|place| place.declared)
            .unwrap_or_default();
        state.overlay = read.sequence;
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, true)?;
        Ok(())
    }

    /// The declarations the primary's tree at `head` holds, when `tree`,
    /// and its session store, when `overlay`, with the sequence the store
    /// stood at. A declaration naming no type of layer fails the read
    /// when `strict`, as when a stack opens, and otherwise declares
    /// nothing and unseats nothing (see [`Place`]).
    pub(super) async fn read(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
        tree: bool,
        overlay: bool,
        strict: bool,
    ) -> Result<Read, CommitError> {
        let session = self.primary.overlay();
        let sequence = session.revision().sequence;
        let committed = match (tree, head) {
            (false, _) => None,
            (true, None) => Some(Place::default()),
            (true, Some(head)) => {
                Some(committed(&self.durables(), &head.tree, store, strict).await?)
            }
        };
        let overlaid = if overlay {
            let types = session.scan(&Selector::new().the(layer_type_attr()));
            Some(if strict {
                Place {
                    declared: declarations(types)?,
                    disputed: HashSet::new(),
                }
            } else {
                let (valid, invalid): (Vec<_>, Vec<_>) = types
                    .into_iter()
                    .partition(|fact| scheme(&fact.of, &fact.is).is_ok());
                let declared = declarations(valid)?;
                let disputed = invalid
                    .into_iter()
                    .map(|fact| fact.of)
                    .filter(|layer| !declared.contains_key(layer))
                    .collect();
                Place { declared, disputed }
            })
        } else {
            None
        };
        Ok(Read {
            committed,
            overlaid,
            sequence,
        })
    }

    /// Resolve again where `head`, a head of the primary, and its session
    /// store stand, when the stack last resolved elsewhere, and build
    /// what changed. Answers whether what the stack holds changed. With
    /// both where they were, it costs a comparison of two trees and of
    /// two sequences.
    ///
    /// A resolution never moves backwards. Only a `head` that is the
    /// primary's head as its handle now stands moves the tree it was read
    /// at: a read pinned at a head the primary has since left (a poll or
    /// a query that began before a dispatch published) reads the layers
    /// the stack holds and resolves nothing, since what an older head
    /// declares would drop the layers declared since, and a session
    /// layer's rows with them. And of a resolution read while another
    /// resolution or a publish moved the stack's, the place that moved
    /// is not kept, the newer read standing, and the other is (see
    /// [`lay`](Self::lay)).
    pub(crate) async fn resolve(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<bool, CommitError> {
        let Some(pending) = self.pending(head) else {
            return Ok(false);
        };
        let read = self
            .read(head, store, pending.tree, pending.overlay, false)
            .await?;
        Ok(self.lay(pending, read))
    }

    /// What a resolution at `head` would read again, and where the stack
    /// stood when it began: `None` when both places are where the stack
    /// last read them, or the primary has left `head`.
    pub(super) fn pending(&self, head: Option<&Revision>) -> Option<Pending> {
        let at = head.map(|head| head.tree.clone());
        let current = self.primary.revision().map(|head| head.tree);
        let sequence = self.primary.overlay().revision().sequence;
        let state = self.state.read();
        let tree = state.at != at && at == current;
        let overlay = state.overlay != sequence;
        (tree || overlay).then(|| Pending {
            at,
            seen: state.at.clone(),
            sequence: state.overlay,
            tree,
            overlay,
        })
    }

    /// Lay what `read` found over the resolution, each place only if the
    /// stack still stands where it stood when the read began there, or,
    /// for the session store, at an older sequence than the one read: a
    /// publish or another resolution that moved one place while the read
    /// ran leaves the other's read standing, so a declaration made in the
    /// session store meanwhile is built now, not at some later poll.
    pub(super) fn lay(&self, pending: Pending, read: Read) -> bool {
        let mut state = self.state.write();
        let mut moved = false;
        if let Some(place) = read.committed
            && state.at == pending.seen
        {
            state.committed = place.laid_over(&state.committed);
            state.at = pending.at;
            moved = true;
        }
        if let Some(place) = read.overlaid
            && (state.overlay == pending.sequence || read.sequence > state.overlay)
        {
            state.overlaid = place.laid_over(&state.overlaid);
            state.overlay = read.sequence;
            moved = true;
        }
        if !moved {
            return false;
        }
        let resolved = state.laid();
        // Not strict, so nothing is refused.
        self.build(&mut state, resolved, false).unwrap_or(false)
    }

    /// A commit through the stack built on `base` was published at
    /// `tip`, writing `declared` into the primary: the resolution, read
    /// at `base`, is carried to `tip` with those declarations laid over
    /// it, and what they change is built. One read elsewhere is left to
    /// be read again.
    ///
    /// It runs once the publish has won, so it cannot fail: a
    /// declaration naming no type of layer declares nothing and unseats
    /// nothing, as on a live read of the primary (see [`Place`]; a stack
    /// opened on it later refuses it, as before).
    ///
    /// A retraction of the claim the stack held drops the layer, as a
    /// read of a cell left with no claim does, but leaves the tree to be
    /// read again at the next resolution: on a replica that merged two
    /// claims of the cell, another may still stand, and the read elects
    /// it, so what is carried never outlasts what a read of `tip` says.
    pub(crate) fn published(
        &self,
        base: Option<&TreeReference>,
        tip: &TreeReference,
        declared: &[Declared],
    ) {
        let mut state = self.state.write();
        if state.at.as_ref() != base {
            return;
        }
        let mut carried = true;
        for (layer, asserted, value) in declared {
            let Ok(kind) = scheme(layer, value) else {
                continue;
            };
            if *asserted {
                state.committed.insert(layer.clone(), kind);
            } else if state.committed.get(layer) == Some(&kind) {
                state.committed.remove(layer);
                carried = false;
            }
        }
        if carried {
            state.at = Some(tip.clone());
        }
        if declared.is_empty() {
            return;
        }
        let resolved = state.laid();
        // Not strict, so nothing is refused.
        let _ = self.build(&mut state, resolved, false);
    }

    /// Hold `declaration`, the stack's own, and build what it changes.
    /// A declaration of it naming no type of layer is not held, the rest
    /// of it is: it would declare nothing, unseat what the stack holds
    /// of its layer, and fail the open of a stack holding it.
    pub(crate) fn declare(&self, declaration: impl dialog_corpus::Statement) {
        let mut declared = Changes::new();
        declaration.assert(&mut declared);
        let the = layer_type_attr();
        let mut layers: Vec<Entity> = declared
            .iter()
            .filter(|(_, attribute, _)| **attribute == the)
            .map(|(layer, _, _)| layer.clone())
            .collect();
        layers.dedup();
        for layer in layers {
            let kept: Vec<Change> = declared
                .take_cell(&the, &layer)
                .into_iter()
                .filter(|change| {
                    let (Change::Assert(value, _) | Change::Retract(value)) = change;
                    scheme(&layer, value).is_ok()
                })
                .collect();
            if !kept.is_empty() {
                declared.put_cell(the.clone(), layer, kept);
            }
        }
        if declared.is_empty() {
            return;
        }
        let mut state = self.state.write();
        state.held.merge(declared);
        let resolved = state.laid();
        // Not strict, so nothing is refused.
        let _ = self.build(&mut state, resolved, false);
    }

    /// What the stack declares itself.
    pub(crate) fn declared(&self) -> Changes {
        self.state.read().held.clone()
    }

    /// Build the layers `resolved` names that are not built, and drop the
    /// built ones it no longer names. A channel or a durable layer named
    /// for what its type does not take fails, when `strict`, with nothing
    /// built, and is otherwise left unbuilt. Answers whether what the
    /// stack holds changed.
    fn build(
        &self,
        state: &mut State,
        resolved: Vec<(Entity, LayerType)>,
        strict: bool,
    ) -> Result<bool, CommitError> {
        let (memory, own, control) = (memory_layer(), session_layer(), control_layer());
        let mut wanted = Vec::with_capacity(resolved.len());
        for (layer, kind) in resolved {
            if layer == memory || layer == own || layer == control {
                continue;
            }
            let named = match kind {
                LayerType::Session => Ok(()),
                LayerType::Channel => channel_name(&layer),
                LayerType::Branch => durable_name(&layer),
            };
            match named {
                Ok(()) => wanted.push((layer, kind)),
                Err(error) if strict => return Err(error),
                Err(_) => {}
            }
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
            }
            state.built.push((layer.clone(), *kind));
        }
        if durables {
            self.rebuild_durables(state);
        }
        self.generation.fetch_add(1, Ordering::AcqRel);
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
        let durables = Durables::new(&self.primary, layers, &self.profile);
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

/// The declarations the primary's tree `root` holds, by layer: of each
/// layer's `dialog.layer/type` cell, the claim `last` elects. When
/// `strict`, as a stack opens, an elected claim naming no type of layer
/// fails the read. Otherwise the election is among the claims that name
/// one, and a cell holding none is disputed (see [`Place`]).
async fn committed(
    durables: &Durables,
    root: &TreeReference,
    store: &dyn TreeEnv,
    strict: bool,
) -> Result<Place, CommitError> {
    let archive = durables.archive();
    let mut cells: HashMap<Entity, (LayerType, Option<_>)> = HashMap::new();
    let mut invalid: HashMap<Entity, (Value, Option<_>)> = HashMap::new();
    for (of, value, versions) in claims(&archive, root, &layer_type_attr(), None, store).await? {
        let standing = standing(&versions);
        match scheme(&of, &value) {
            Ok(kind) => match cells.get(&of) {
                Some((_, held)) if *held >= standing => {}
                _ => {
                    cells.insert(of, (kind, standing));
                }
            },
            Err(_) => match invalid.get(&of) {
                Some((_, held)) if *held >= standing => {}
                _ => {
                    invalid.insert(of, (value, standing));
                }
            },
        }
    }
    if strict {
        // The claim `last` elects among them all, as a stack refuses it
        // when it opens.
        for (layer, (value, standing)) in &invalid {
            if cells
                .get(layer)
                .is_none_or(|(_, elected)| *elected <= *standing)
            {
                scheme(layer, value)?;
            }
        }
    }
    let disputed = invalid
        .into_keys()
        .filter(|layer| !cells.contains_key(layer))
        .collect();
    Ok(Place {
        declared: cells
            .into_iter()
            .map(|(layer, (kind, _))| (layer, kind))
            .collect(),
        disputed,
    })
}
