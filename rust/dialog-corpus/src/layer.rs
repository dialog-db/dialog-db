//! The name of the primary, the layer a row with no layer named lies in.
//!
//! Where a row lies is a dimension of the row, `in`. A write naming no
//! layer lands in the primary, and a row read with no layer stamped on
//! it ([`FactView::layer`](crate::FactView::layer)) is the primary's: a
//! read over several layers stamps the rows of the others and leaves the
//! primary's bare, so the common case moves nothing per row.

use std::num::NonZeroU32;
use std::sync::{LazyLock, RwLock};

use crate::Entity;

/// A layer by its place in the process's table of the layers read: four
/// bytes where the layer's name is a pointer, so a standing carrying one
/// keeps its size. A process reads a handful of layers, and each is
/// entered once and kept: an entity from data is asked whether it is one
/// ([`is_layer`]) before it is entered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LayerId(NonZeroU32);

/// The layers entered, by their id less one.
static LAYERS: RwLock<Vec<Entity>> = RwLock::new(Vec::new());

impl LayerId {
    /// The id of `layer`, entering it when it is new.
    pub fn of(layer: &Entity) -> Self {
        let position = |layers: &[Entity]| layers.iter().position(|known| known == layer);
        let read = LAYERS
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(at) = position(&read) {
            return Self::at(at);
        }
        drop(read);
        let mut layers = LAYERS
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let at = match position(&layers) {
            Some(at) => at,
            None => {
                layers.push(layer.clone());
                layers.len() - 1
            }
        };
        Self::at(at)
    }

    fn at(index: usize) -> Self {
        let id = u32::try_from(index + 1).expect("a process reads fewer than u32::MAX layers");
        Self(NonZeroU32::new(id).expect("one past an index is not zero"))
    }

    /// The layer this id stands for.
    pub fn entity(self) -> Entity {
        let layers = LAYERS
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        layers[self.0.get() as usize - 1].clone()
    }

    /// The id of the primary, [`MEMORY`].
    pub fn primary() -> Self {
        static PRIMARY: LazyLock<LayerId> = LazyLock::new(|| LayerId::of(&MEMORY_LAYER));
        *PRIMARY
    }

    /// Whether this is the id of the primary, [`MEMORY`].
    pub fn is_primary(self) -> bool {
        self == Self::primary()
    }

    /// The id as a number, never zero: a key to tell layers apart by
    /// without reading the table.
    pub fn get(self) -> u32 {
        self.0.get()
    }
}

/// The name of the primary: the base durable branch of a session.
pub const MEMORY: &str = "memory:";

// Parsed once: a read binding each row's layer asks for it per row.
static MEMORY_LAYER: LazyLock<Entity> =
    LazyLock::new(|| MEMORY.parse().expect("a bare scheme is an entity"));

/// Whether `layer` is a channel, `channel:` or one of its own name,
/// `channel:mail`: what it holds lasts one invocation.
pub fn is_channel(layer: &Entity) -> bool {
    layer.as_str().starts_with("channel:")
}

/// Whether `layer` names a layer at all: one under `memory:`, `session:` or
/// `channel:`. A name under any other scheme names none.
pub fn is_layer(layer: &Entity) -> bool {
    ["memory:", "session:", "channel:"]
        .iter()
        .any(|scheme| layer.as_str().starts_with(scheme))
}

/// The entity of the primary, [`MEMORY`].
pub fn memory_layer() -> Entity {
    MEMORY_LAYER.clone()
}
