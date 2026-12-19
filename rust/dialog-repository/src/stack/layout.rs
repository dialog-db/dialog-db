//! What each layer name of a stack stands for, and the layers built for
//! it.
//!
//! A layer's name says what it is (see [`placement`](crate::placement)).
//! A session layer, `session:<name>`, and a channel, `channel:<name>`,
//! need no declaration: the stack holds its own layer, `session:`, and
//! the loopback, `channel:`, from the moment it opens, and creates every
//! other one the first time it is needed (a published dispatch landing a
//! write in it, [`Stack::channel`](crate::Stack::channel),
//! [`Stack::arrivals`](crate::Stack::arrivals)). Before that the layer
//! is not held, and a read of it reads nothing. A layer once created is
//! held for as long as the stack is, and is the stack's own: two stacks
//! over one primary that each write a layer of one name hold two
//! layers.
//!
//! A durable layer, `memory:<name>`, is declared, and a stack builds a
//! line read at the tree the primary points it at for every one
//! declared. Three places declare one, a later one outranking an
//! earlier for the same name: the primary's tree, the primary's session
//! store ([`Branch::overlay`]) and the stack itself
//! ([`OpenStack::declare`](crate::OpenStack::declare),
//! [`Stack::declare`](crate::Stack::declare)). The **resolution** is
//! what the three say together, read where the primary's head and its
//! session store stand.
//!
//! The stack resolves again whenever one of the three moved: a
//! declaration it holds itself at once, a dispatch through it that
//! declared a layer in the primary once its publish has won, and a move
//! of the primary it did not make (a pull, another stack or another
//! handle) or of its session store when a dispatch, a sync, a poll of a
//! subscription or a read through the stack next finds it. A durable
//! layer the resolution adds is built, empty, beside the others; one it
//! drops is no longer held: a write naming it is refused with
//! [`CommitError::UnboundLayer`] and a read of it is empty. Each change
//! of the durable layers moves the stack's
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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dialog_capability::Did;
use dialog_corpus::{Change, Changes, Entity, Fact, Selector, Value};
use parking_lot::RwLock;

use super::durable::{Durables, Pinned, Pointed, claims, standing};
use super::registry::Registry;
use crate::placement::{
    Declarations, Declared, LayerType, Layers, LegacyLayer, SetAsideLayer, buildable, declarations,
    declared, layer_type_attr, memory_layer,
};
use crate::{Branch, Channel, CommitError, Ephemeral, Revision, TreeEnv, TreeReference};

/// What the stack resolved, and where it read it.
#[derive(Default)]
struct State {
    /// The tree of the primary whose declarations `committed` holds.
    at: Option<TreeReference>,
    /// The sequence the primary's session store stood at when
    /// `overlaid` was read.
    overlay: u64,
    /// The declarations of the primary's tree.
    committed: Declarations,
    /// Those of the primary's session store.
    overlaid: Declarations,
    /// What the stack declares itself.
    held: Changes,
    /// The durable layers built for the resolution, the primary left
    /// out, in the order they were built.
    built: Vec<Entity>,
    /// Most recent removal or replacement of a durable layer.
    rebuilt_at: u64,
    /// Durable layers added since `rebuilt_at`, ordered by generation.
    attached: Vec<(u64, Entity)>,
    /// The ticket of the resolution it holds ([`Layout::tickets`]).
    ticket: u64,
}

impl State {
    /// What the three places declare together. A declaration of the
    /// session store set aside outranks the tree's of the same layer as
    /// any of its declarations does: the layer is not built.
    fn layers(&self) -> Result<Layers, CommitError> {
        let mut committed = self.committed.built.clone();
        for aside in &self.overlaid.aside {
            committed.remove(&aside.layer);
        }
        let mut layers = Layers::of(committed, self.overlaid.built.clone());
        layers.lay(&self.held)?;
        Ok(layers)
    }

    /// The durable layers the three places declare together.
    fn resolved(&self) -> Result<Vec<Entity>, CommitError> {
        Ok(self
            .layers()?
            .layers()
            .into_iter()
            .map(|(layer, LayerType::Branch)| layer)
            .collect())
    }
}

/// A declaration a published commit wrote into the primary: the layer,
/// whether it was asserted, and the type it names.
pub(crate) type Written = (Entity, bool, Value);

/// The `dialog.layer/type` writes among `changes`, a commit's writes
/// into the primary.
pub(crate) fn declared_in(changes: &Changes) -> Vec<Written> {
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
    /// The session layers and channels, by name: the stack's own,
    /// `session:`, the loopback, `channel:`, and those created since.
    registry: Registry,
    state: RwLock<State>,
    durables: RwLock<Arc<Durables>>,
    generation: AtomicU64,
    /// One per resolution begun, in the order they began: a resolution
    /// that ends after a later one began, which read a head at least as
    /// new, leaves the state as the later one leaves it.
    tickets: AtomicU64,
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
            registry: Registry::new(own, scheduled.clone()),
            state: RwLock::new(State {
                held,
                ..State::default()
            }),
            durables: RwLock::new(Arc::new(Durables::new(primary, Vec::new(), profile))),
            generation: AtomicU64::new(0),
            tickets: AtomicU64::new(0),
            scheduled,
        }
    }

    /// Resolve at `head` and the primary's session store as it stands,
    /// and build the durable layers declared, as a stack does when it
    /// opens. A declaration the stack holds itself that it cannot build
    /// (a durable layer under a name other than `memory:<name>`) fails
    /// it, with nothing built; one the primary's tree or session store
    /// holds is set aside ([`SetAsideLayer`]), since a peer or another
    /// release may have written it, and every other layer is built.
    pub(crate) async fn open(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        let ticket = self.ticket();
        let (committed, overlaid, sequence) = self.read(head, store, true, true).await?;
        let mut state = self.state.write();
        state.ticket = ticket;
        state.at = head.map(|head| head.tree.clone());
        state.committed = committed.unwrap_or_default();
        state.overlaid = overlaid.unwrap_or_default();
        state.overlay = sequence;
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, true)?;
        Ok(())
    }

    /// The declarations the primary's tree at `head` holds, when `tree`,
    /// and its session store, when `overlay`, and the sequence the store
    /// stood at.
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
        let ticket = self.ticket();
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
        // A resolution begun later, at a head as new or newer, ended
        // first: what it left stands, and the next resolve at an older
        // place than it finds nothing to do.
        if ticket < state.ticket {
            return Ok(false);
        }
        state.ticket = ticket;
        if let Some(committed) = committed {
            state.committed = committed;
            state.at = at;
        }
        if let Some(overlaid) = overlaid {
            state.overlaid = overlaid;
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
        writes: &[Written],
    ) -> Result<(), CommitError> {
        let mut state = self.state.write();
        if state.at.as_ref() != base {
            return Ok(());
        }
        state.ticket = self.ticket();
        state.at = Some(tip.clone());
        if writes.is_empty() {
            return Ok(());
        }
        for (layer, asserted, value) in writes {
            let committed = &mut state.committed;
            committed.aside.retain(|aside| aside.layer != *layer);
            match declared(layer, value) {
                Declared::Layer(kind) if *asserted => {
                    committed.built.insert(layer.clone(), kind);
                }
                Declared::Layer(kind) => {
                    if committed.built.get(layer) == Some(&kind) {
                        committed.built.remove(layer);
                    }
                }
                Declared::Aside(aside) if *asserted => {
                    committed.built.remove(layer);
                    committed.aside.push(aside);
                }
                Declared::Legacy(Some(legacy)) if *asserted => {
                    if !committed.legacy.contains(&legacy) {
                        committed.legacy.push(legacy);
                    }
                }
                Declared::Aside(_) | Declared::Legacy(_) => {}
            }
        }
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)?;
        Ok(())
    }

    /// A ticket for a resolution beginning now ([`Layout::tickets`]).
    fn ticket(&self) -> u64 {
        self.tickets.fetch_add(1, Ordering::Relaxed) + 1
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
        let mut committed = state.committed.aside.clone();
        let mut overlaid = state.overlaid.aside.clone();
        committed.sort_by_key(|aside| aside.layer.to_string());
        overlaid.sort_by_key(|aside| aside.layer.to_string());
        committed.extend(overlaid);
        committed.extend(self.durables().set_aside());
        committed
    }

    /// The layers an earlier release declared a session layer or a
    /// channel under a name whose scheme does not say that type, in the
    /// primary's tree, its session store or the stack's own
    /// declarations, where the stack last resolved, sorted by name.
    pub(crate) fn legacy(&self) -> Vec<LegacyLayer> {
        let state = self.state.read();
        let mut legacy: Vec<LegacyLayer> = Vec::new();
        let held = state.layers().map(|layers| layers.legacy().to_vec());
        for layer in state
            .committed
            .legacy
            .iter()
            .chain(&state.overlaid.legacy)
            .chain(held.iter().flatten())
        {
            if !legacy.contains(layer) {
                legacy.push(layer.clone());
            }
        }
        legacy.sort_by_key(|legacy| legacy.layer.to_string());
        legacy
    }

    /// Build the durable layers `resolved` names that are not built, and
    /// drop the built ones it no longer names. A layer no stack can build
    /// (see [`buildable`]), which only the stack's own declarations
    /// still hold, fails, when `strict`, with nothing built, and is
    /// otherwise left unbuilt. Answers whether what the stack holds
    /// changed.
    fn build(
        &self,
        state: &mut State,
        resolved: Vec<Entity>,
        strict: bool,
    ) -> Result<bool, CommitError> {
        let memory = memory_layer();
        let mut wanted = Vec::with_capacity(resolved.len());
        for layer in resolved {
            match buildable(&layer, LayerType::Branch) {
                Err(error) if strict => return Err(error),
                Err(_) => continue,
                Ok(()) => {}
            }
            if layer == memory {
                continue;
            }
            wanted.push(layer);
        }
        let dropped: Vec<Entity> = state
            .built
            .iter()
            .filter(|built| !wanted.contains(built))
            .cloned()
            .collect();
        let added: Vec<Entity> = wanted
            .iter()
            .filter(|layer| !state.built.contains(layer))
            .cloned()
            .collect();
        if dropped.is_empty() && added.is_empty() {
            return Ok(false);
        }
        state.built.retain(|built| !dropped.contains(built));
        state.built.extend(added.iter().cloned());
        self.rebuild_durables(state);
        let next = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        if dropped.is_empty() {
            state
                .attached
                .extend(added.into_iter().map(|name| (next, name)));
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
        let layers: Vec<Entity> = state.built.clone();
        let mut held = self.durables.write();
        let pinned = held.pinned();
        let revisions = layers
            .iter()
            .map(|layer| {
                let at = held.layers().iter().position(|old| old == layer)?;
                pinned.revisions.get(at).cloned().flatten()
            })
            .collect();
        let carried = |claims: &[Vec<Pointed>]| -> Vec<Vec<Pointed>> {
            layers
                .iter()
                .map(|layer| {
                    held.layers()
                        .iter()
                        .position(|old| old == layer)
                        .and_then(|at| claims.get(at).cloned())
                        .unwrap_or_default()
                })
                .collect()
        };
        let contested = carried(&pinned.contested);
        let unread = carried(&pinned.unread);
        let blocked = layers
            .iter()
            .map(|layer| {
                let at = held.layers().iter().position(|old| old == layer)?;
                pinned.blocked.get(at).cloned().flatten()
            })
            .collect();
        let kept = layers.iter().all(|layer| held.layers().contains(layer));
        let reported = pinned
            .reported
            .into_iter()
            .filter(|reported| layers.contains(&reported.layer))
            .collect();
        let waiting = pinned
            .waiting
            .into_iter()
            .filter(|waiting| layers.contains(&waiting.layer))
            .collect();
        let durables = Durables::new(&self.primary, layers, &self.profile).carrying(&held);
        durables.set(Pinned {
            at: if kept { pinned.at } else { None },
            revisions,
            reported,
            waiting,
            contested,
            unread,
            blocked,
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

    /// The session layers and channels the stack holds (see
    /// [`Registry`]).
    pub(crate) fn registry(&self) -> &Registry {
        &self.registry
    }

    /// The stack's own layer, `session:`.
    pub(crate) fn own(&self) -> &Ephemeral {
        self.registry.own()
    }

    /// The session layers created, by name, in the order they were; the
    /// stack's own not among them.
    pub(crate) fn sessions(&self) -> Vec<(Entity, Ephemeral)> {
        self.registry
            .sessions()
            .map(|(layer, memory)| (layer.clone(), memory.clone()))
            .collect()
    }

    /// The memory layers held: the stack's own first, then the session
    /// layers in the order they were created.
    pub(crate) fn memories(&self) -> Vec<(Entity, Ephemeral)> {
        self.registry.memories()
    }

    /// The store of the session layer `name`, if one is held: the
    /// stack's own for `session:`, one created for `session:<name>`.
    pub(crate) fn session(&self, name: &Entity) -> Option<&Ephemeral> {
        self.registry.session(name)
    }

    /// Every channel the stack holds, the loopback first, then the ones
    /// created, in the order they were.
    pub(crate) fn channels(&self) -> Vec<Channel> {
        self.registry.channels()
    }

    /// The channel named `name`, if one is held: the loopback for
    /// `channel:`, one created for `channel:<name>`.
    pub(crate) fn channel(&self, name: &Entity) -> Option<Channel> {
        self.registry.channel(name)
    }

    /// The durable layers built for the resolution, in the order they
    /// were built, then the session layers created, then the channels
    /// created, each in the order they were; the three every stack has
    /// not among them.
    pub(crate) fn names(&self) -> Vec<Entity> {
        let durables = self.durables().layers().to_vec();
        durables
            .into_iter()
            .chain(self.registry.sessions().map(|(layer, _)| layer.clone()))
            .chain(
                self.registry
                    .channels()
                    .into_iter()
                    .skip(1)
                    .map(|channel| channel.entity().clone()),
            )
            .collect()
    }
}

/// The declarations the primary's tree `root` holds (see
/// [`Declarations`]): of each layer's `dialog.layer/type` cell, the
/// claim `last` elects.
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
    let the = layer_type_attr();
    Ok(declarations(cells.into_iter().map(|(of, (is, _))| Fact {
        the: the.clone(),
        of,
        is,
    })))
}
