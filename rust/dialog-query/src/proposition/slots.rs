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
//! - A value that arrives through a variable cannot be refused then: a
//!   `coalesce` fallback, a member of a map or an optional field may give
//!   the variable another. A row that holds such a value matches nothing
//!   (`fit` in the [planner](crate::planner)).
//!
//! Every premise kind and every field of a read is matched here with no
//! wildcard: adding one does not compile until it says what it needs.

use crate::Parameters;
use crate::concept::descriptor::ConceptDescriptor;
use crate::concept::query::{CAUSE, ConceptQuery, DEDUCED};
use crate::constraint::Constraint;
use crate::corpus::{Type as ValueType, Value};
use crate::proposition::Proposition;
use crate::proposition::shaped::{Read, Selected, Shaped};
use crate::term::Term;
use crate::types::Typed;
use std::sync::Arc;

/// A slot that takes values of one type.
pub(crate) struct Slot<'a> {
    /// The slot, as a premise spells it.
    pub(crate) name: &'a str,
    /// The type of the values it takes.
    pub(crate) needs: ValueType,
    /// The constant it holds, if it holds one.
    pub(crate) constant: Option<&'a Value>,
    /// The variable it holds, if it holds a named one.
    pub(crate) variable: Option<&'a Arc<str>>,
}

impl<'a> Slot<'a> {
    /// The slot `name`, which takes values of the type `needs`, holding
    /// `term`.
    pub(crate) fn new<T: Typed>(name: &'a str, needs: ValueType, term: &'a Term<T>) -> Self {
        Slot {
            name,
            needs,
            constant: term.as_constant(),
            variable: match term {
                Term::Variable { name, .. } => name.as_ref(),
                Term::Constant(_) => None,
            },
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
        let mut slots = Vec::new();
        self.each_slot(&mut |slot| slots.push(slot));
        slots
    }

    /// [`slots`](Self::slots), one after another: every rule that is
    /// compiled asks for those of its body.
    pub(crate) fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
        match self {
            Proposition::Attribute(query) => query.each_slot(visit),
            Proposition::OptionalAttribute(query) => query.query().each_slot(visit),
            Proposition::Concept(query) => query.each_slot(visit),
            // A formula reads a cell through its type and a row that holds
            // another there matches nothing (`FormulaQuery::expand_with`).
            Proposition::Formula(_) => {}
            // A handle that names no block, whatever it is, projects
            // nothing (`ResolverQuery::reference`).
            Proposition::Resolver(_) => {}
            Proposition::Constraint(constraint) => constraint.no_slots(),
            Proposition::Shaped(shaped) => match &**shaped {
                Shaped::Read(read) => read.each_slot(visit),
                Shaped::Formula(_) => {}
            },
        }
    }
}

impl Read {
    fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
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
        } = self;
        visit(Slot::new("of", ValueType::Entity, of));
        visit(Slot::new("cause", ValueType::Bytes, cause));
        visit(Slot::new("in", ValueType::Entity, layer));
        visit(Slot::new("deduced", ValueType::Boolean, deduced));
        match the {
            Selected::Relation(the) => visit(Slot::new("the", ValueType::Symbol, the)),
            Selected::Collection(_) => {}
        }
    }
}

impl ConceptQuery {
    fn each_slot<'a>(&'a self, visit: &mut dyn FnMut(Slot<'a>)) {
        let ConceptQuery { predicate, terms } = self;
        // What a concept is read by beside its fields, whose values are
        // any: a field answers no row for a value it does not hold.
        for (name, key, needs) in [
            ("this", "this", ValueType::Entity),
            ("deduced", DEDUCED, ValueType::Boolean),
            ("cause", CAUSE, ValueType::Bytes),
        ] {
            if let Some(term) = terms.get(key) {
                visit(Slot::new(name, needs, term));
            }
        }
        layers(predicate, Some(terms), visit);
    }
}

/// The layer each field of `concept` is read in: the constant the field
/// names, or what `terms` binds the variable it names to. The concepts its
/// fields conform to are read by their entity alone, so only the constants
/// they name are slots of the premise.
fn layers<'a>(
    concept: &'a ConceptDescriptor,
    terms: Option<&'a Parameters>,
    visit: &mut dyn FnMut(Slot<'a>),
) {
    for (_, field) in concept.with().iter() {
        if let Some(layer) = field.descriptor().layer() {
            match layer.name() {
                None => visit(Slot::new("in", ValueType::Entity, layer)),
                Some(name) => {
                    if let Some(term) = terms.and_then(|terms| terms.get(name)) {
                        visit(Slot::new("in", ValueType::Entity, term));
                    }
                }
            }
        }
        if let Some(target) = field.conforms() {
            layers(target, None, visit);
        }
    }
}

impl Constraint {
    /// No constraint has such a slot: adding one that does stops this from
    /// compiling.
    fn no_slots(&self) {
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
            | Constraint::Partition(_) => {}
        }
    }
}
