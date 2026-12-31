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
//!
//! Two reads of the declarations at two heads can end in either order,
//! and a release before dialog-db/dialog-db#682 can move a head
//! backwards, so what a read may replace is decided by where the primary
//! stands when it ends, and by edition only between two heads it has left
//! (see [`State::outlives`]). A reader pinned at a head the stack has left is
//! answered at its own head all the same, with layers of its own.

use dialog_common::Arrange as _;
use std::collections::HashMap;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dialog_capability::Did;
use dialog_corpus::{Change, Changes, Entity, Fact, Selector, Value};
#[cfg(test)]
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::durable::{Durables, Pinned, Pointed, begin_pointed, claims, standing};
use super::registry::Registry;
use crate::placement::{
    Declarations, Declared, LayerType, Layers, LegacyLayer, SetAsideLayer, buildable, declarations,
    declared, layer_type_attr, memory_layer,
};
use crate::stack::subscribe::Scheduled;
use crate::{Branch, Channel, CommitError, Ephemeral, Revision, TreeEnv, TreeReference};
use futures_util::future::{Either, select};

/// What the stack resolved, and where it read it.
#[derive(Default)]
struct State {
    /// The head of the primary whose declarations `committed` holds.
    at: Option<Revision>,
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
    /// out, in name order.
    built: Vec<Entity>,
    /// Most recent removal or replacement of a durable layer.
    rebuilt_at: u64,
    /// Durable layers added since `rebuilt_at`, ordered by generation.
    attached: Vec<(u64, Entity)>,
}

impl State {
    /// Whether the declarations held stand, when a read at `head` ends
    /// with the primary at `current`: they were read at `current` and
    /// `head` is another, or neither was and `head` is of an earlier
    /// edition. A read at `current` always replaces them.
    fn outlives(&self, head: Option<&Revision>, current: Option<&Revision>) -> bool {
        if tree(head) == tree(current) {
            return false;
        }
        let edition = |head: Option<&Revision>| head.map(|head| head.version().edition);
        let held = self.at.as_ref();
        tree(held) == tree(current) || edition(held) > edition(head)
    }

    /// Hold what `session`, the primary's session store, declares now.
    fn overlay(&mut self, session: &Ephemeral) {
        let sequence = session.revision().sequence;
        if self.overlay != sequence {
            self.overlaid = declarations(session.scan(&Selector::new().the(layer_type_attr())));
            self.overlay = sequence;
        }
    }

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

/// The tree `head` names.
fn tree(head: Option<&Revision>) -> Option<&TreeReference> {
    head.map(|head| &head.tree)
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
            Change::Assert(value, _) | Change::AssertThrough(value, _) => {
                (of.clone(), true, value.clone())
            }
            Change::Retract(value) | Change::RetractThrough(value, ..) => {
                (of.clone(), false, value.clone())
            }
        })
        .collect()
}

/// Lay `writes`, declarations a commit wrote into the primary, over
/// `committed`, those its tree held before.
fn lay(committed: &mut Declarations, writes: &[Written]) {
    for (layer, asserted, value) in writes {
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
    scheduled: Arc<Scheduled>,
    /// What another read lands between the two locks of the next
    /// [`resolve`](Self::resolve) that takes both (see
    /// [`land_between_locks`](Self::land_between_locks)).
    #[cfg(test)]
    between: Mutex<Option<(Revision, Declarations)>>,
}

#[cfg(test)]
impl Layout {
    /// Have a read at `head` end inside the next [`resolve`](Self::resolve)
    /// that finds the layout elsewhere: after it has let go of the read
    /// lock and before it takes the write lock, where nothing awaits and
    /// only another thread can come between.
    pub(crate) async fn land_between_locks(
        &self,
        head: &Revision,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        let committed = self.committed(Some(head), store).await?;
        *self.between.lock() = Some((head.clone(), committed));
        Ok(())
    }

    /// Whether the read [`land_between_locks`](Self::land_between_locks)
    /// set up has yet to land.
    pub(crate) fn is_to_land(&self) -> bool {
        self.between.lock().is_some()
    }

    /// Land the read set up, if one is, as [`resolve`](Self::resolve) ends
    /// it.
    fn between_locks(&self) -> Result<(), CommitError> {
        let Some((head, committed)) = self.between.lock().take() else {
            return Ok(());
        };
        let mut state = self.state.write();
        state.overlay(self.primary.overlay());
        state.committed = committed;
        state.at = Some(head);
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)?;
        Ok(())
    }
}

impl Layout {
    /// The layout of a stack on `primary` by `profile`, whose own layer
    /// is `own`, holding `held`, its own declarations, with none built.
    pub(crate) fn new(
        primary: &Branch,
        profile: &Did,
        own: Ephemeral,
        held: Changes,
        scheduled: Arc<Scheduled>,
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
            scheduled,
            #[cfg(test)]
            between: Mutex::default(),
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
        let committed = self.committed(head, store).await?;
        let mut state = self.state.write();
        state.overlay(self.primary.overlay());
        state.at = head.cloned();
        state.committed = committed;
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, true)?;
        Ok(())
    }

    /// The declarations the primary's tree at `head` holds.
    async fn committed(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<Declarations, CommitError> {
        let Some(head) = head else {
            return Ok(Declarations::default());
        };
        // Where the primary points the layers is read next, once they are
        // known: its block is fetched beside this one, not after it. A tree
        // that declares none points at none, and does not wait for that block.
        let durables = self.durables();
        let archive = durables.archive();
        beside(
            pin!(committed(&durables, &head.tree, store)),
            pin!(begin_pointed(&archive, &head.tree, store)),
            |committed| matches!(committed, Ok(declared) if !declared.built.is_empty()),
        )
        .await
    }

    /// Resolve again where `head`, a head of the primary, and its session
    /// store stand, when the stack last resolved elsewhere, and build
    /// what changed. With both where they were, it costs a comparison of
    /// two trees and of two sequences.
    ///
    /// Answers the durable layers `head` declares. They are the stack's,
    /// unless the stack holds what a later head declares by the time
    /// `head` was read ([`State::outlives`]): the stack's then stay as
    /// they are, and the ones answered are apart from them
    /// ([`Resolved::held`]).
    pub(crate) async fn resolve(
        &self,
        head: Option<&Revision>,
        store: &dyn TreeEnv,
    ) -> Result<Resolved, CommitError> {
        {
            let state = self.state.read();
            if tree(state.at.as_ref()) == tree(head)
                && state.overlay == self.primary.overlay().revision().sequence
            {
                return Ok(Resolved::held(self.durables()));
            }
        }
        #[cfg(test)]
        self.between_locks()?;
        // Where the tree stands is asked again under the write lock: a
        // read at another head can have ended since the lock above.
        {
            let mut state = self.state.write();
            if tree(state.at.as_ref()) == tree(head) {
                state.overlay(self.primary.overlay());
                let resolved = state.resolved()?;
                self.build(&mut state, resolved, false)?;
                return Ok(Resolved::held(self.durables()));
            }
        }
        let committed = self.committed(head, store).await?;
        // The session store is read under the lock, with no await between
        // its sequence and what it holds: however long the tree took to
        // read, what is held of the store is never older than what was.
        let mut state = self.state.write();
        state.overlay(self.primary.overlay());
        let mut apart = None;
        if state.outlives(head, self.primary.revision().as_ref()) {
            apart = Some(self.apart(&state, committed)?);
        } else {
            state.committed = committed;
            state.at = head.cloned();
        }
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)?;
        Ok(match apart {
            Some(durables) => Resolved {
                durables,
                held: false,
            },
            None => Resolved::held(self.durables()),
        })
    }

    /// The durable layers `committed`, the declarations of a head the
    /// stack has left, declares with the session store and the stack
    /// itself, pointed nowhere until they are read at that head.
    fn apart(&self, state: &State, committed: Declarations) -> Result<Arc<Durables>, CommitError> {
        let state = State {
            committed,
            overlaid: state.overlaid.clone(),
            held: state.held.clone(),
            ..State::default()
        };
        let layers = wanted(state.resolved()?, false)?;
        let pinned = Pinned::of(None, layers.len());
        let durables =
            Durables::new(&self.primary, layers, &self.profile).carrying(&self.durables());
        durables.set(pinned);
        Ok(Arc::new(durables))
    }

    /// A commit through the stack built on `base` was published at
    /// `tip`, writing `writes` into the primary: the resolution, read
    /// at `base`, is carried to `tip` with those declarations laid over
    /// it, and what they change is built. One read elsewhere is left to
    /// be read again.
    pub(crate) fn published(
        &self,
        base: Option<&TreeReference>,
        tip: &Revision,
        writes: &[Written],
    ) -> Result<(), CommitError> {
        let mut state = self.state.write();
        if tree(state.at.as_ref()) != base {
            return Ok(());
        }
        state.at = Some(tip.clone());
        if writes.is_empty() {
            return Ok(());
        }
        lay(&mut state.committed, writes);
        let resolved = state.resolved()?;
        self.build(&mut state, resolved, false)?;
        Ok(())
    }

    /// Which of `layers`, the durable layers a transaction reads, the
    /// stack holds no more once `writes`, the declarations the transaction
    /// or its chain wrote into the primary, are published, with `session`
    /// as the primary's session store: what [`published`](Self::published)
    /// drops. A layer withdrawn and declared again is held. None is
    /// withdrawn while the stack holds a declaration of its own that says
    /// no layer, since it then resolves nothing.
    pub(crate) fn withdrawn(
        &self,
        layers: impl IntoIterator<Item = Entity>,
        session: &Ephemeral,
        writes: &[Written],
    ) -> Vec<Entity> {
        if writes.is_empty() {
            return Vec::new();
        }
        let mut layers: Vec<Entity> = layers.into_iter().collect();
        let mut committed = Declarations::default();
        for layer in &layers {
            committed.built.insert(layer.clone(), LayerType::Branch);
        }
        lay(&mut committed, writes);
        let state = State {
            committed,
            overlaid: declarations(session.scan(&Selector::new().the(layer_type_attr()))),
            held: self.declared(),
            ..State::default()
        };
        match state.resolved() {
            Ok(resolved) => layers.retain(|layer| !resolved.contains(layer)),
            Err(_) => layers.clear(),
        }
        layers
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
        committed.arrange_by_key(|aside| aside.layer.to_string());
        overlaid.arrange_by_key(|aside| aside.layer.to_string());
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
        legacy.arrange_by_key(|legacy| legacy.layer.to_string());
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
        let wanted = wanted(resolved, strict)?;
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
        // By name, so that neither the order the layers were declared in nor
        // a withdrawal undone since says which is read, or reported, first.
        state.built = wanted;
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
            self.scheduled.set();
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

    /// The durable layers built for the resolution, in name order, then
    /// the session layers created, then the channels created, each of
    /// those in the order they were; the three every stack has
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

/// The durable layers a head declares, as [`Layout::resolve`] answers
/// them.
pub(crate) struct Resolved {
    pub(crate) durables: Arc<Durables>,
    /// Whether they are the stack's: not when the stack holds what a
    /// later head declares.
    pub(crate) held: bool,
}

impl Resolved {
    /// `durables`, the stack's.
    fn held(durables: Arc<Durables>) -> Self {
        Self {
            durables,
            held: true,
        }
    }
}

/// The layers of `resolved` a stack builds, the primary left out: one no
/// stack can build (see [`buildable`]) fails, when `strict`, and is
/// otherwise left out too.
fn wanted(resolved: Vec<Entity>, strict: bool) -> Result<Vec<Entity>, CommitError> {
    let memory = memory_layer();
    let mut wanted = Vec::with_capacity(resolved.len());
    for layer in resolved {
        match buildable(&layer, LayerType::Branch) {
            Err(error) if strict => return Err(error),
            Ok(()) if layer != memory => wanted.push(layer),
            _ => {}
        }
    }
    Ok(wanted)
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

/// What `read` answers, with `ahead` running beside it. `ahead` is waited for
/// where `wanted` says that the answer needs it, and dropped where not.
async fn beside<T>(
    read: impl Future<Output = T> + Unpin,
    ahead: impl Future<Output = ()> + Unpin,
    wanted: impl FnOnce(&T) -> bool,
) -> T {
    match select(read, ahead).await {
        Either::Left((answer, ahead)) => {
            if wanted(&answer) {
                ahead.await;
            }
            answer
        }
        Either::Right(((), read)) => read.await,
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::beside;
    use futures_util::FutureExt as _;
    use futures_util::future::{pending, ready};

    /// A stack that declares no layers opens where the block that would point
    /// them is never served, and one that declares some waits for it.
    #[dialog_common::test]
    fn it_waits_for_what_is_read_ahead_where_it_is_wanted_alone() {
        let unwanted = beside(ready(1), pending(), |_| false);
        assert_eq!(unwanted.now_or_never(), Some(1));
        let wanted = beside(ready(1), pending(), |_| true);
        assert_eq!(wanted.now_or_never(), None);
        let ended = beside(ready(1), ready(()), |_| true);
        assert_eq!(ended.now_or_never(), Some(1));
    }
}
