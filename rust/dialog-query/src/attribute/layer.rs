//! What the `in` of an attribute read says where it names no layer.
//!
//! A read that says nothing of its layer, a [blank](Term::blank), reads
//! in the layer the rule holding it is read in, and elects across every
//! layer where the rule is read in none. A read written over
//! [`every_layer`] elects across every layer wherever its rule is read:
//! it said which layers it reads, as a read naming one does.
//!
//! The two are told apart where a premise is stored by whether it spells
//! an `in` at all: nothing for the first, `{"?": {}}` for the second.
//! In a term they are told apart by the kind the blank carries, an entity
//! or none, which no layer a read names has.

use std::sync::LazyLock;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::corpus::Type as ValueType;
use crate::negation::Negation;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::Shaped;
use crate::type_system::Type;
use crate::types::Any;
use crate::{Entity, Term};

/// The layer of a read across every layer, whatever layer the rule
/// holding it is read in (`:in _`).
pub fn every_layer() -> Term<Entity> {
    Term::blank().with_kind(Type::from(ValueType::Entity).optional())
}

/// The layer of a read across every layer, as [`every_layer`], that
/// answers what it keeps once for each place it lies in: a fact two
/// layers hold, once in each, and a value deduced in several ways, once
/// for each set of layers it was read from. What it keeps is elected
/// across every layer all the same.
///
/// A read binding each layer rewrites the members of a body to read so
/// (`Within::Places`), to answer what the body
/// deduces in every layer it lies in. No rule is written or stored with
/// one: the blank carries a kind no layer has.
pub(crate) fn each_place() -> Term<Entity> {
    EACH_PLACE.clone()
}

/// [`each_place`], made once: every step of a body is asked for it.
static EACH_PLACE: LazyLock<Term<Entity>> =
    LazyLock::new(|| Term::blank().with_kind(Type::from(ValueType::Boolean).optional()));

/// Whether a read in `layer` answers once for each place
/// ([`each_place`]).
pub(crate) fn by_place(layer: &Term<Entity>) -> bool {
    matches!(layer, Term::Variable { name: None, .. }) && *layer == *EACH_PLACE
}

/// Whether a read in `layer` says nothing of its layer.
pub(crate) fn unsaid(layer: &Term<Entity>) -> bool {
    matches!(layer, Term::Variable { name: None, .. }) && *layer == Term::blank()
}

/// `layer` as a rule spells it once `changed` has renamed it or made it a
/// blank: a variable nothing else reads says which layers its read reads,
/// each of them, so the blank in its place is [`every_layer`].
pub(crate) fn respelled(layer: &Term<Entity>, changed: Term<Entity>) -> Term<Entity> {
    match layer.is_blank() {
        true => layer.clone(),
        false if changed.is_blank() => every_layer(),
        false => changed,
    }
}

/// `premises` with each read across [`every_layer`] one that says
/// nothing: the one spelling of the two in a rule no read is evaluated
/// within a layer of, an inductive one, where they read the same.
pub(crate) fn unlayered(premises: Vec<Premise>) -> Vec<Premise> {
    premises
        .into_iter()
        .map(|premise| match premise {
            Premise::Assert(proposition) => Premise::Assert(unlayer(proposition)),
            Premise::Unless(Negation(proposition)) => {
                Premise::Unless(Negation(unlayer(proposition)))
            }
        })
        .collect()
}

fn unlayer(proposition: Proposition) -> Proposition {
    let every = |layer: &Term<Entity>| layer.is_blank() && !unsaid(layer);
    match proposition {
        Proposition::Attribute(query) if every(query.layer()) => {
            Proposition::Attribute(Box::new(query.with_layer(Term::blank())))
        }
        Proposition::OptionalAttribute(query) if every(query.query().layer()) => {
            Proposition::OptionalAttribute(Box::new(query.with_layer(Term::blank())))
        }
        Proposition::Shaped(shaped) => match *shaped {
            Shaped::Read(mut read) if every(&read.layer) => {
                read.layer = Term::blank();
                Proposition::Shaped(Box::new(Shaped::Read(read)))
            }
            shaped => Proposition::Shaped(Box::new(shaped)),
        },
        other => other,
    }
}

/// `layer` as a stored premise spells it, where it spells one.
pub(crate) fn spelled(layer: &Term<Entity>) -> Term<Any> {
    match *layer == every_layer() {
        true => Term::blank(),
        false => Term::from(layer),
    }
}

/// Writes the `in` of a premise that says one (see the module).
pub(crate) fn serialize<S: Serializer>(
    layer: &Term<Entity>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match *layer == every_layer() {
        true => Term::<Any>::blank().serialize(serializer),
        false => layer.serialize(serializer),
    }
}

/// Reads the `in` of a premise that says one (see the module).
pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Term<Entity>, D::Error> {
    let layer = Term::deserialize(deserializer)?;
    Ok(match unsaid(&layer) {
        true => every_layer(),
        false => layer,
    })
}
