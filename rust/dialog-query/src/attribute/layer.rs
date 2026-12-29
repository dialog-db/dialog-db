//! Which layers a read reads, and which of what rules deduce it finds.
//!
//! What a rule deduces is in the layer its head says: the one it names, the
//! one its body binds the head's layer variable to, or the primary where it
//! says none. A read finds it as it finds a fact stored there: one naming no
//! layer finds every layer's, one naming a layer that layer's, and one
//! binding the layer binds it. A head bound to a channel, whose facts last
//! one invocation, or to an entity that names no layer deduces nothing.

use std::sync::Arc;

use dialog_corpus::{Entity, LayerId, Value, is_channel, is_layer};

use crate::Term;
use crate::concept::descriptor::ConceptDescriptor;
use crate::parameters::Parameters;
use crate::recall::Recall;
use crate::rule::deductive::DeductiveRule;
use crate::selection::Match;
use crate::type_system::Type as Kind;

/// Where a rule deduces what its head concludes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum HeadLayer {
    /// In the one it names, the primary where it says none.
    In(LayerId),
    /// In the one its body binds the variable to.
    Bound(Term<Entity>),
    /// In none: it names what no conclusion can be in.
    Nowhere,
}

/// The id of `layer` where a conclusion can be in it: a layer, and no
/// channel. Asked before the layer is entered in the process's table, which
/// keeps every name, since a body may bind any entity.
fn concluding(layer: &Entity) -> Option<LayerId> {
    (is_layer(layer) && !is_channel(layer)).then(|| LayerId::of(layer))
}

impl HeadLayer {
    /// The layer `rule` concludes in, a variable one by its name in the rows
    /// of `rule`'s own body. A head split from a rule names the variables of
    /// its body anew, so the rows of that rule's body are read by
    /// [`recalled`](Self::recalled) instead.
    pub(crate) fn of(rule: &DeductiveRule) -> Self {
        let head = rule.conclusion().with().iter().next();
        Self::said(head.and_then(|(_, field)| field.descriptor().layer()))
    }

    /// The layer the head `recall` evaluates concludes in, a variable one by
    /// its name in the rows recalled.
    pub(crate) fn recalled(recall: &Recall) -> Self {
        Self::said(recall.layer.as_deref())
    }

    fn said(layer: Option<&Term<Entity>>) -> Self {
        match layer {
            Some(Term::Constant(Value::Entity(layer))) => {
                concluding(layer).map_or(HeadLayer::Nowhere, HeadLayer::In)
            }
            Some(layer @ Term::Variable { name: Some(_), .. }) => HeadLayer::Bound(layer.clone()),
            Some(_) => HeadLayer::Nowhere,
            None => HeadLayer::In(LayerId::primary()),
        }
    }

    /// The layer what `row`, a row of the rule's body, concludes is in, or
    /// `None` where it is bound to none a conclusion can be in: a channel,
    /// or what is no layer.
    pub(crate) fn at(&self, row: &Match) -> Option<LayerId> {
        match self {
            HeadLayer::In(layer) => Some(*layer),
            HeadLayer::Bound(layer) => match row.value_of(layer.name()?) {
                Some(Value::Entity(layer)) => concluding(layer),
                _ => None,
            },
            HeadLayer::Nowhere => None,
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
    /// None: what it names is no layer.
    Nothing,
}

/// The layers the fields of a concept are read in, in the order of the
/// fields: what tells one read of a concept's stored facts from another.
/// Empty where no field names one, as in most reads, so that such a read
/// allocates nothing for it. In a cycle of rules, with what else tells one
/// read of a relation from another ([`through`](Self::through)). Last, whether
/// what rules deduce is read alone, and no stored fact.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LayersRead(Arc<[LayerRead]>, Option<Kind>, bool, bool);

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
                Some(Value::Entity(layer)) if is_layer(layer) => LayerRead::In(LayerId::of(layer)),
                Some(_) => LayerRead::Nothing,
                None => LayerRead::Each,
            }
        };
        let layers = || {
            let fields = concept.with().iter();
            fields.map(|(_, field)| read(field.descriptor().layer()))
        };
        match layers().all(|read| read == LayerRead::Every) {
            true => Self(Arc::default(), None, false, concept.reads_deduced_alone()),
            false => Self(
                layers().collect(),
                None,
                false,
                concept.reads_deduced_alone(),
            ),
        }
    }

    /// This read, of a relation through `kind`, where it is read through a
    /// type, and of the `last` value of a cell or of each.
    pub(crate) fn through(self, kind: Option<Kind>, last: bool) -> Self {
        Self(self.0, kind, last, self.3)
    }

    /// The type the relation is read through, if it is read through one.
    pub(crate) fn lens(&self) -> Option<&Kind> {
        self.1.as_ref()
    }

    /// Whether the read finds what is deduced in `layer`.
    pub(crate) fn find(&self, layer: LayerId) -> bool {
        self.0.iter().all(|read| match read {
            LayerRead::Every | LayerRead::Each => true,
            LayerRead::In(read) => *read == layer,
            LayerRead::Nothing => false,
        })
    }

    /// Whether the read may find what a head in `head` concludes.
    pub(crate) fn may_find(&self, head: &HeadLayer) -> bool {
        match head {
            HeadLayer::In(layer) => self.find(*layer),
            HeadLayer::Bound(_) => true,
            HeadLayer::Nowhere => false,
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
