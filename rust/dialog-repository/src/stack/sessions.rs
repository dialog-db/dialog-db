//! Session layers a stack builds after it opened.
//!
//! A layer's type is its declaration's, never its name's. A stack builds
//! the layers its schema declares when it opens, and a session layer
//! declared while it is open is built then: one
//! [`Stack::declare`](crate::Stack::declare) declares, whose
//! `dialog.layer/type session:` row is written into the stack's own
//! layer, one a published dispatch declares in the primary, and one a
//! published dispatch declares in `session:` alone, for this stack and
//! never persisted. A layer built so is empty, and from then on every
//! read and every subscription of the stack reads it, as it reads one
//! built when the stack opened.
//!
//! A layer nothing declares is a channel, and needs no declaration; one
//! not open takes a write that goes nowhere and reads as empty (see
//! [`Stack::channel`](crate::Stack::channel)). Nothing here builds one.
//! A session layer declared for a name a channel is open on takes the
//! name: the channel is closed, with the reason its readers and senders
//! read ([`Closed`](crate::Closed)), its row in `session:` retracted in
//! the instant the layer's own is written, and what was sent into it
//! and no dispatch took is dropped. A dispatch already running ends with
//! the layers it began with.
//!
//! A built layer is the stack's own, as one built when it opened is: two
//! stacks over one primary that each build a layer of one name hold two
//! layers, and neither reads what the other's holds.

use std::iter::from_fn;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use dialog_corpus::{Change, Changes, Entity, Statement as _, Value};
use parking_lot::{Mutex, RwLock};

use crate::placement::{LayerDeclaration, LayerType, layer_type_attr};
use crate::{Channel, Closed, CommitError, Ephemeral};

/// The layers `changes` declare session layers, asserting their
/// `dialog.layer/type session:` row, in the order the batch holds them:
/// what a stack opening on them would build as session layers.
pub(crate) fn declared_sessions(changes: &Changes) -> Vec<Entity> {
    let kind = Value::Entity(LayerType::Session.entity());
    let the = layer_type_attr();
    changes
        .iter()
        .filter_map(|(of, attribute, change)| match change {
            Change::Assert(is, _) if *attribute == the && *is == kind => Some(of.clone()),
            _ => None,
        })
        .collect()
}

/// One built layer, and the slot of the one built after it.
struct Node {
    name: Entity,
    memory: Ephemeral,
    next: OnceLock<Box<Node>>,
}

/// The layers a stack built after it opened, in the order it built them:
/// a list only ever appended to, whose entries never move, so a layer is
/// lent for as long as the stack is (see [`Stack::layer`](crate::Stack::layer)),
/// and reading it takes no lock.
#[derive(Default)]
struct Built {
    first: OnceLock<Box<Node>>,
    /// Held while a layer is built, so two builds of one name build it
    /// once.
    building: Mutex<()>,
}

impl Built {
    /// The built layers, in the order they were built.
    fn iter(&self) -> impl Iterator<Item = (&Entity, &Ephemeral)> {
        let mut at = self.first.get();
        from_fn(move || {
            let node = at?;
            at = node.next.get();
            Some((&node.name, &node.memory))
        })
    }
}

/// The session layers a stack builds after it opened, shared by every
/// clone of the stack and every transaction through it, whose publish
/// builds the layers its commits declare: the layers, the stack's own
/// layer, which the declaration row of a layer
/// [`Stack::declare`](crate::Stack::declare) declares is written into,
/// and the stack's mark that a poll is scheduled.
#[derive(Clone)]
pub(crate) struct Sessions {
    built: Arc<Built>,
    own: Ephemeral,
    scheduled: Arc<AtomicBool>,
    /// The stack's channels but the loopback, which a session layer
    /// declared for one's name closes.
    channels: Arc<RwLock<Vec<Channel>>>,
}

impl Sessions {
    /// The layers a stack, whose own layer is `own`, whose mark of a
    /// scheduled poll is `scheduled` and whose channels are `channels`,
    /// builds.
    pub(crate) fn new(
        own: Ephemeral,
        scheduled: Arc<AtomicBool>,
        channels: Arc<RwLock<Vec<Channel>>>,
    ) -> Self {
        Self {
            built: Arc::default(),
            own,
            scheduled,
            channels,
        }
    }

    /// The built layers, by name, in the order they were built. Empty,
    /// and nothing allocated, for a stack that built none.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&Entity, &Ephemeral)> {
        self.built.iter()
    }

    /// The built layer named `name`, if any.
    pub(crate) fn get(&self, name: &Entity) -> Option<&Ephemeral> {
        self.iter()
            .find_map(|(layer, memory)| (layer == name).then_some(memory))
    }

    /// Build the session layer `name`, empty, unless it is built already:
    /// the layer. Building writes, when `recorded`, the layer's
    /// `dialog.layer/type session:` row into the stack's own layer as one
    /// instant (a layer a published commit declares has its row where the
    /// commit wrote it already), and schedules a poll: the row, and the
    /// layer, are what a subscription may read. A channel open under
    /// `name` is closed in the same instant: its row retracted, what was
    /// sent into it dropped, its readers woken to the end of the stream.
    pub(crate) fn bind(&self, name: &Entity, recorded: bool) -> Result<Ephemeral, CommitError> {
        let _building = self.built.building.lock();
        if let Some(memory) = self.get(name) {
            return Ok(memory.clone());
        }
        let closing = {
            let channels = self.channels.read();
            channels.iter().position(|channel| channel.entity() == name)
        };
        let mut row = Changes::new();
        if recorded {
            LayerDeclaration::new(name.clone(), LayerType::Session).assert(&mut row);
        }
        if closing.is_some() {
            LayerDeclaration::new(name.clone(), LayerType::Channel).retract(&mut row);
        }
        if !row.is_empty() {
            self.own.apply(row)?;
        }
        if let Some(at) = closing {
            let channel = self.channels.write().remove(at);
            channel.close(Closed {
                layer: name.clone(),
                declared: LayerType::Session,
            });
        }
        let mut slot = &self.built.first;
        while let Some(node) = slot.get() {
            slot = &node.next;
        }
        let memory = Ephemeral::new();
        // The slot is the last, and building is held: nothing else sets it.
        let _ = slot.set(Box::new(Node {
            name: name.clone(),
            memory: memory.clone(),
            next: OnceLock::new(),
        }));
        self.scheduled.store(true, Ordering::Release);
        Ok(memory)
    }
}
