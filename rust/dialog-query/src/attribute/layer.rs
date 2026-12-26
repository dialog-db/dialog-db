//! Which layers a read reads, and which of what rules deduce it finds.
//!
//! What a rule deduces is in the layer its head says: the one it names, the
//! one its body binds the head's layer variable to, or the primary where it
//! says none. A read finds it as it finds a fact stored there: one naming no
//! layer finds every layer's, one naming a layer that layer's, and one
//! binding the layer binds it. No layer is a channel, whose facts last one
//! invocation, so a head bound to one deduces nothing.

use std::sync::Arc;

use dialog_corpus::{Entity, LayerId, Value, is_channel};

use crate::Term;
use crate::concept::descriptor::ConceptDescriptor;
use crate::parameters::Parameters;
use crate::rule::deductive::DeductiveRule;
use crate::selection::Match;

/// Where a rule deduces what its head concludes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HeadLayer {
    /// In the one it names, the primary where it says none.
    In(LayerId),
    /// In the one its body binds the variable to.
    Bound(Term<Entity>),
}

impl HeadLayer {
    /// The layer `rule` concludes in.
    pub(crate) fn of(rule: &DeductiveRule) -> Self {
        match rule.write_layer() {
            Some(Term::Constant(Value::Entity(layer))) => HeadLayer::In(LayerId::of(layer)),
            Some(layer @ Term::Variable { name: Some(_), .. }) => HeadLayer::Bound(layer.clone()),
            _ => HeadLayer::In(LayerId::primary()),
        }
    }

    /// The layer what `row`, a row of the rule's body, concludes is in, or
    /// `None` where it is bound to none a conclusion can be in: a channel,
    /// or what is no layer.
    pub(crate) fn at(&self, row: &Match) -> Option<LayerId> {
        match self {
            HeadLayer::In(layer) => Some(*layer),
            HeadLayer::Bound(layer) => match row.value_of(layer.name()?) {
                Some(Value::Entity(layer)) if !is_channel(layer) => Some(LayerId::of(layer)),
                _ => None,
            },
        }
    }
}

/// The parameter an attribute concept binds the layer of each fact it reads
/// under, where it leaves it to a variable.
pub(crate) fn layer_slot(concept: &ConceptDescriptor) -> Option<&str> {
    let (_, field) = concept.attribute_field()?;
    field.descriptor().layer()?.name()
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

    /// Whether the read finds what is deduced in `layer`.
    pub(crate) fn find(&self, layer: LayerId) -> bool {
        self.0.iter().all(|read| match read {
            LayerRead::Every | LayerRead::Each => true,
            LayerRead::In(read) => *read == layer,
        })
    }

    /// Whether the read may find what a head in `head` concludes.
    pub(crate) fn may_find(&self, head: &HeadLayer) -> bool {
        match head {
            HeadLayer::In(layer) => self.find(*layer),
            HeadLayer::Bound(_) => true,
        }
    }

    /// Whether the read finds what is deduced in the primary layer.
    pub(crate) fn find_primary(&self) -> bool {
        self.find(LayerId::primary())
    }

    /// Whether a field of the read binds the layer of each fact.
    pub(crate) fn binds(&self) -> bool {
        self.0.contains(&LayerRead::Each)
    }
}
