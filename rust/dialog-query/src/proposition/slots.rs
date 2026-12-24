//! The slots of a premise whose value has to be of one type for the
//! premise to be evaluated: an entity, a symbol, bytes or a boolean.
//!
//! A scan is keyed by its relation, its entity, its layer and its claim's
//! cause, and a concept is read by its entity and its fields' layers. A
//! value of another type in such a slot names nothing to read, and reading
//! by it can fail rather than answer no rows. Two places ask what these
//! slots are, and both ask here, so that a slot one of them knows the other
//! does too:
//!
//! - A rule is refused as it compiles where such a slot holds a constant
//!   of another type (`readable_constants` in [`rule`](crate::rule)).
//! - A value that arrives through a variable cannot be refused then. A
//!   premise under `unless` gives its variables no type, so a row may hold
//!   another there: nothing matches it (`negate` in the planner's `plan`).
//!
//! Under `when` a premise gives the variable its slot's type, and a scan
//! that binds the variable passes over a value of another. That does not
//! hold of every way a variable is bound: a `coalesce` fallback, a member
//! of a map, an absent optional field and a `cause` an equality gives can
//! still fail the read (dialog-db/dialog-db#1265).
//!
//! Every premise kind and every field of a read is matched here with no
//! wildcard: adding one does not compile until it says what it needs.

use crate::Parameters;
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::{BY, CAUSE, ConceptQuery, DEDUCED};
use crate::constraint::Constraint;
use crate::corpus::{Type as ValueType, Value};
use crate::proposition::Proposition;
use crate::proposition::shaped::{Read, Selected, Shaped};
use crate::term::Term;
use crate::types::Typed;

/// A slot that takes values of one type.
pub(crate) struct Slot<'a> {
    /// The slot, as a premise spells it.
    pub(crate) name: &'a str,
    /// The type of the values it takes.
    pub(crate) needs: ValueType,
    /// The constant it holds, if it holds one.
    pub(crate) constant: Option<&'a Value>,
    /// The variable it holds, if it holds a named one.
    pub(crate) variable: Option<&'a str>,
}

impl<'a> Slot<'a> {
    /// The slot `name`, which takes values of the type `needs`, holding
    /// `term`.
    pub(crate) fn new<T: Typed>(name: &'a str, needs: ValueType, term: &'a Term<T>) -> Self {
        Slot {
            name,
            needs,
            constant: term.as_constant(),
            variable: term.name(),
        }
    }

    /// What the slot takes, as an error says it.
    pub(crate) fn expected(&self) -> &'static str {
        match self.needs {
            ValueType::Symbol => "symbol",
            ValueType::Bytes => "byte string",
            ValueType::Boolean => "boolean",
            _ => "entity",
        }
    }

    /// The constant the slot holds when it is of another type than the
    /// slot takes.
    pub(crate) fn misread(&self) -> Option<&'a Value> {
        self.constant
            .filter(|value| value.data_type() != self.needs)
    }
}

impl Proposition {
    /// The slots of this premise that take values of one type (see the
    /// [module](self)).
    pub(crate) fn slots(&self) -> Vec<Slot<'_>> {
        match self {
            Proposition::Attribute(query) => query.slots(),
            Proposition::OptionalAttribute(query) => query.query().slots(),
            Proposition::Concept(query) => query.slots(),
            // A formula reads a cell through its type and a row that holds
            // another there matches nothing (`FormulaQuery::expand_with`).
            Proposition::Formula(_) => Vec::new(),
            // A handle that names no block, whatever it is, projects
            // nothing (`ResolverQuery::reference`).
            Proposition::Resolver(_) => Vec::new(),
            Proposition::Constraint(constraint) => constraint.slots(),
            Proposition::Shaped(shaped) => match &**shaped {
                Shaped::Read(read) => read.slots(),
                Shaped::Formula(_) => Vec::new(),
            },
        }
    }
}

impl Read {
    fn slots(&self) -> Vec<Slot<'_>> {
        let Read {
            the,
            cardinality: _,
            pick: _,
            optional: _,
            of,
            // Any value.
            is: _,
            // A text, or no key of the collection, which is refused as the
            // read is made (`shaped::read_from`).
            key: _,
            cause,
            layer,
            deduced,
            by,
        } = self;
        let mut slots = vec![
            Slot::new("of", ValueType::Entity, of),
            Slot::new("cause", ValueType::Bytes, cause),
            Slot::new("in", ValueType::Entity, layer),
            Slot::new("deduced", ValueType::Boolean, deduced),
            Slot::new("by", ValueType::Entity, by),
        ];
        match the {
            Selected::Relation(the) => slots.push(Slot::new("the", ValueType::Symbol, the)),
            Selected::Collection(_) => {}
        }
        slots
    }
}

impl ConceptQuery {
    pub(crate) fn slots(&self) -> Vec<Slot<'_>> {
        let ConceptQuery { predicate, terms } = self;
        let mut slots = Vec::new();
        // What a concept is read by beside its fields, whose values are
        // any: a field answers no row for a value it does not hold.
        for (name, key, needs) in [
            ("this", "this", ValueType::Entity),
            ("deduced", DEDUCED, ValueType::Boolean),
            ("by", BY, ValueType::Entity),
            ("cause", CAUSE, ValueType::Bytes),
        ] {
            if let Some(term) = terms.get(key) {
                slots.push(Slot::new(name, needs, term));
            }
        }
        layers(predicate, Some(terms), &mut slots);
        slots
    }
}

/// The layer each field of `concept` is read in: the constant the field
/// names, or what `terms` binds the variable it names to. The concepts its
/// fields conform to are read by their entity alone, so only the constants
/// they name are slots of the premise.
fn layers<'a>(
    concept: &'a ConceptDescriptor,
    terms: Option<&'a Parameters>,
    slots: &mut Vec<Slot<'a>>,
) {
    for (_, field) in concept.with().iter() {
        if let Some(layer) = field.descriptor().layer() {
            match layer.name() {
                None => slots.push(Slot::new("in", ValueType::Entity, layer)),
                Some(name) => {
                    if let Some(term) = terms.and_then(|terms| terms.get(name)) {
                        slots.push(Slot::new("in", ValueType::Entity, term));
                    }
                }
            }
        }
        if let Some(target) = field.conforms() {
            layers(target, None, slots);
        }
    }
}

impl Constraint {
    fn slots(&self) -> Vec<Slot<'_>> {
        match self {
            // Each compares, tests or passes on the values it is given,
            // whatever their type, and holds of none it cannot compare.
            Constraint::Equality(_)
            | Constraint::Coalesce(_)
            | Constraint::TypeOf(_)
            | Constraint::StartsWith(_)
            | Constraint::LessThan(_)
            | Constraint::AtMost(_)
            | Constraint::GreaterThan(_)
            | Constraint::AtLeast(_)
            | Constraint::Partition(_) => Vec::new(),
        }
    }
}
