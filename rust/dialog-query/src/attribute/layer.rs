//! Which layers a read reads, and whether it finds what rules deduce.
//!
//! What a rule deduces is in no layer. A read naming no layer finds it
//! beside the facts of every layer, and a read naming the primary beside
//! those of the primary. A read naming another layer, or binding the layer
//! of each fact, finds the facts stored there and nothing deduced.

use std::sync::Arc;

use dialog_corpus::{Entity, LayerId, Value, memory_layer};

use crate::Term;
use crate::concept::descriptor::ConceptDescriptor;
use crate::parameters::Parameters;

/// Whether a read in `layer` finds what rules deduce (see the module).
///
/// A variable is one whatever it is bound to as the read runs: were it
/// not, what a body answers would depend on the order its premises are
/// planned in.
pub(crate) fn finds_deduced(layer: &Term<Entity>) -> bool {
    match layer {
        Term::Constant(Value::Entity(layer)) => *layer == memory_layer(),
        Term::Constant(_) => false,
        Term::Variable { name, .. } => name.is_none(),
    }
}

/// Whether a read of `concept` with `terms` finds what rules deduce: every
/// field of it names the primary or no layer.
pub(crate) fn finds_deduced_in(concept: &ConceptDescriptor, terms: &Parameters) -> bool {
    concept.with().iter().all(|(_, field)| {
        let Some(layer) = field.descriptor().layer() else {
            return true;
        };
        match layer.name().and_then(|slot| terms.get(slot)) {
            Some(Term::Constant(Value::Entity(layer))) => *layer == memory_layer(),
            _ => finds_deduced(layer),
        }
    })
}

/// How one field of a concept reads its layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum LayerRead {
    /// The field names none.
    Every,
    /// The one it names.
    In(LayerId),
    /// Each, bound to a variable.
    Each,
}

/// The layers the fields of a concept are read in, in the order of the
/// fields: what tells one read of a concept's stored facts from another.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LayersRead(Arc<[LayerRead]>);

impl LayersRead {
    /// The layers a read of `concept` with `terms` reads its fields in. A
    /// layer the concept leaves to a variable is the one the caller's term
    /// for it names.
    pub(crate) fn of(concept: &ConceptDescriptor, terms: Option<&Parameters>) -> Self {
        let read = |layer: Option<&Term<Entity>>| {
            let named = match layer {
                None => return LayerRead::Every,
                Some(Term::Constant(layer)) => Some(layer),
                Some(Term::Variable { name: None, .. }) => return LayerRead::Every,
                Some(Term::Variable {
                    name: Some(slot), ..
                }) => terms
                    .and_then(|terms| terms.get(slot))
                    .and_then(Term::as_constant),
            };
            match named {
                Some(Value::Entity(layer)) => LayerRead::In(LayerId::of(layer)),
                _ => LayerRead::Each,
            }
        };
        let fields = concept.with();
        Self(
            fields
                .iter()
                .map(|(_, field)| read(field.descriptor().layer()))
                .collect(),
        )
    }

    /// Whether the read finds what rules deduce: every field names the
    /// primary or no layer.
    pub(crate) fn find_deduced(&self) -> bool {
        self.0.iter().all(|read| match read {
            LayerRead::Every => true,
            LayerRead::In(layer) => layer.is_primary(),
            LayerRead::Each => false,
        })
    }
}
