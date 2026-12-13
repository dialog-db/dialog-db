//! The session layers and channels a stack holds, by name.
//!
//! Nothing declares a session layer or a channel: its name says what it
//! is (see [`placement`](crate::placement)). A stack holds its own layer,
//! `session:`, and the loopback, `channel:`, from the moment it opens,
//! and creates every other one the first time it is needed: a session
//! layer when a published dispatch lands a write in it, a channel when a
//! published dispatch lands a write in it, or when it is asked for
//! ([`Stack::channel`](crate::Stack::channel),
//! [`Stack::arrivals`](crate::Stack::arrivals)). Before that the layer
//! is not held, and a read of it reads nothing. A layer once created is
//! held for as long as the stack is.
//!
//! A created layer is the stack's own: two stacks over one primary that
//! each write a layer of one name hold two layers, and neither reads
//! what the other's holds.
//!
//! Creating a layer records it in the stack's own layer, `session:`, in
//! the same step: `(session:<name> dialog.layer/type session:)`, and
//! likewise `channel:` for a channel (see [`record`]), so a query can
//! enumerate the layers that exist and a subscription reacts when one
//! comes to exist. Asking for a layer the stack holds writes nothing.
//! The two every stack has, `session:` and `channel:`, are not recorded,
//! as the primary, `memory:`, is not.

use std::iter::{from_fn, once};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use parking_lot::{Mutex, RwLock};

use crate::placement::{channel_layer, layer_type_attr, session_layer};
use crate::{Channel, Ephemeral};

/// The discovery record of `layer`, a session layer or a channel: its
/// `dialog.layer/type`, the bare scheme `kind` it is named under.
pub(crate) fn record(layer: &Entity, kind: Entity) -> Changes {
    let mut changes = Changes::new();
    changes.associate(
        layer_type_attr(),
        layer.clone(),
        Value::Entity(kind),
        Cardinality::One,
    );
    changes
}

/// One created session layer, and the slot of the one created after it.
struct Node {
    name: Entity,
    memory: Ephemeral,
    next: OnceLock<Box<Node>>,
}

/// The session layers a stack created, in the order it created them: a
/// list only ever appended to, whose entries never move, so a layer is
/// lent for as long as the stack is (see [`Stack::layer`](crate::Stack::layer)),
/// and reading it takes no lock.
#[derive(Default)]
struct Sessions {
    first: OnceLock<Box<Node>>,
    /// Held while a layer is created, so two creations of one name create
    /// it once.
    creating: Mutex<()>,
}

impl Sessions {
    /// The created layers, in the order they were created.
    fn iter(&self) -> impl Iterator<Item = (&Entity, &Ephemeral)> {
        let mut at = self.first.get();
        from_fn(move || {
            let node = at?;
            at = node.next.get();
            Some((&node.name, &node.memory))
        })
    }
}

/// The session layers and channels of a stack, shared by every clone of
/// the stack and every transaction through it, whose publish creates the
/// layers its writes land in: the stack's own layer, the session layers
/// it created, the loopback, and the channels it created.
#[derive(Clone)]
pub(crate) struct Registry {
    own: Ephemeral,
    sessions: Arc<Sessions>,
    loopback: Channel,
    channels: Arc<RwLock<Vec<Channel>>>,
    /// The stack's mark that a poll of its subscriptions is scheduled:
    /// set when a layer is created, since its record moved `session:`.
    scheduled: Arc<AtomicBool>,
}

impl Registry {
    /// The layers of a stack just opened: `own`, its own layer, and the
    /// loopback, nothing else. `scheduled` is the stack's mark that a
    /// poll of its subscriptions is scheduled.
    pub(crate) fn new(own: Ephemeral, scheduled: Arc<AtomicBool>) -> Self {
        Self {
            own,
            sessions: Arc::default(),
            loopback: Channel::new(channel_layer()),
            channels: Arc::default(),
            scheduled,
        }
    }

    /// Record `layer`, just created, in the stack's own layer as a `kind`
    /// layer (see [`record`]), and schedule a poll.
    fn recorded(&self, layer: &Entity, kind: Entity) {
        // The own layer is a line of facts that refuses only an asset
        // change, and a record is one fact.
        let _ = self.own.apply(record(layer, kind));
        self.scheduled.store(true, Ordering::Release);
    }

    /// The stack's own layer, `session:`.
    pub(crate) fn own(&self) -> &Ephemeral {
        &self.own
    }

    /// The session layer `name`, if the stack holds it: its own for
    /// `session:`, one it created for `session:<name>`.
    pub(crate) fn session(&self, name: &Entity) -> Option<&Ephemeral> {
        if *name == session_layer() {
            return Some(&self.own);
        }
        self.sessions
            .iter()
            .find_map(|(layer, memory)| (layer == name).then_some(memory))
    }

    /// The session layer `name`, created empty if the stack holds none of
    /// that name, and recorded in `session:` in the same step. The caller
    /// names a session layer.
    pub(crate) fn bind_session(&self, name: &Entity) -> Ephemeral {
        if let Some(memory) = self.session(name) {
            return memory.clone();
        }
        let _creating = self.sessions.creating.lock();
        if let Some(memory) = self.session(name) {
            return memory.clone();
        }
        let mut slot = &self.sessions.first;
        while let Some(node) = slot.get() {
            slot = &node.next;
        }
        let memory = Ephemeral::new();
        // The slot is the last, and `creating` is held: nothing else
        // sets it.
        let _ = slot.set(Box::new(Node {
            name: name.clone(),
            memory: memory.clone(),
            next: OnceLock::new(),
        }));
        self.recorded(name, session_layer());
        memory
    }

    /// The session layers the stack created, by name, in the order it
    /// created them; its own is not among them.
    pub(crate) fn sessions(&self) -> impl Iterator<Item = (&Entity, &Ephemeral)> {
        self.sessions.iter()
    }

    /// The memory layers of the stack, by name: its own, `session:`,
    /// first, then the session layers it created, in the order it did.
    pub(crate) fn memories(&self) -> Vec<(Entity, Ephemeral)> {
        once((session_layer(), self.own.clone()))
            .chain(
                self.sessions
                    .iter()
                    .map(|(layer, memory)| (layer.clone(), memory.clone())),
            )
            .collect()
    }

    /// The channel `name`, if the stack holds it: the loopback for
    /// `channel:`, one it created for `channel:<name>`.
    pub(crate) fn channel(&self, name: &Entity) -> Option<Channel> {
        if name == self.loopback.entity() {
            return Some(self.loopback.clone());
        }
        self.channels
            .read()
            .iter()
            .find(|channel| channel.entity() == name)
            .cloned()
    }

    /// The channel `name`, created if the stack holds none of that name,
    /// and recorded in `session:` in the same step. The caller names a
    /// channel.
    pub(crate) fn bind_channel(&self, name: &Entity) -> Channel {
        if let Some(channel) = self.channel(name) {
            return channel;
        }
        let mut channels = self.channels.write();
        if let Some(channel) = channels.iter().find(|channel| channel.entity() == name) {
            return channel.clone();
        }
        let channel = Channel::new(name.clone());
        channels.push(channel.clone());
        // Recorded while `channels` is held, so a second creation of the
        // name finds the channel only once its record is written.
        self.recorded(name, channel_layer());
        channel
    }

    /// Every channel the stack holds, the loopback first, then the ones
    /// it created, in the order it did.
    pub(crate) fn channels(&self) -> Vec<Channel> {
        once(self.loopback.clone())
            .chain(self.channels.read().iter().cloned())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;

    /// A session layer and a channel are created once by name, the first
    /// time they are asked for, and listed in the order they were; the
    /// stack's own layer and the loopback are held from the start.
    #[dialog_common::test]
    fn it_creates_each_layer_once_by_name() -> anyhow::Result<()> {
        let registry = Registry::new(Ephemeral::new(), Arc::default());
        let state: Entity = "session:state".parse()?;
        let tab: Entity = "session:tab".parse()?;
        let mail: Entity = "channel:mail".parse()?;
        assert!(registry.session(&session_layer()).is_some());
        assert!(registry.channel(&channel_layer()).is_some());
        assert!(registry.session(&state).is_none());
        assert!(registry.channel(&mail).is_none());

        let first = registry.bind_session(&state);
        registry.bind_session(&tab);
        let again = registry.bind_session(&state);
        assert_eq!(first.revision(), again.revision());
        let names: Vec<Entity> = registry
            .memories()
            .into_iter()
            .map(|(layer, _)| layer)
            .collect();
        assert_eq!(names, vec![session_layer(), state, tab]);

        registry.bind_channel(&mail);
        registry.bind_channel(&mail);
        let channels: Vec<Entity> = registry
            .channels()
            .iter()
            .map(|channel| channel.entity().clone())
            .collect();
        assert_eq!(channels, vec![channel_layer(), mail]);
        Ok(())
    }

    /// Threads creating the same session layers at once create one store
    /// per name: every write any thread made into a name is in the one
    /// store the registry holds for it, and it holds each name once.
    /// Native only: the browser runs a test on one thread, and
    /// `it_creates_each_layer_once_by_name` pins creation by name there.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn it_creates_one_store_per_name_across_threads() -> anyhow::Result<()> {
        const THREADS: usize = 16;
        const ROUNDS: usize = 200;
        let registry = Registry::new(Ephemeral::new(), Arc::default());
        let names: Vec<Entity> = (0..8)
            .map(|i| format!("session:n{i}").parse())
            .collect::<Result<_, _>>()?;
        use std::thread::scope;
        scope(|scope| {
            for thread in 0..THREADS {
                let (registry, names) = (registry.clone(), names.clone());
                scope.spawn(move || {
                    for round in 0..ROUNDS {
                        let name = &names[(thread + round) % names.len()];
                        let doc: Entity =
                            format!("doc:{thread}-{round}").parse().expect("an entity");
                        registry
                            .bind_session(name)
                            .assert(dialog_query::the!("ui/seen").of(doc).is(true))
                            .expect("a write");
                        let _ = registry.memories();
                    }
                });
            }
        });
        let memories = registry.memories();
        assert_eq!(
            memories.len(),
            1 + names.len(),
            "session: and each name once"
        );
        let held: usize = memories
            .iter()
            .skip(1)
            .map(|(_, memory)| memory.len())
            .sum();
        assert_eq!(held, THREADS * ROUNDS, "no write went to a lost store");
        assert_eq!(
            registry.own().len(),
            names.len(),
            "session: holds one record a name"
        );
        Ok(())
    }
}
