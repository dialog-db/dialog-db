//! What stands beside the arithmetic of a rule for the engine alone.
//!
//! [`lower`](super::lower) gives a result that the rest of the rule reads a
//! variable of its own, and compares the two by an equality.
//!
//! A quotient of the grammar divides floats, and by no zero. The engine's
//! own divides two whole numbers as whole ones, so a rule the notation
//! compiles, or [`lower`](super::lower), gives it each operand through a
//! variable that reads a number as a float, and has the engine's quotient of
//! `1` by the divisor beside it, which answers of every divisor but a zero.
//! Neither is part of what the rule says: they are found here and left out.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

use super::error::{BuildError, Unsayable};
use super::lower::{QUOTIENT, is_made};
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::negation::Negation;
use crate::proposition::Proposition;
use crate::rule::deductive::rename;
use crate::type_system::{Primitive, Type as Kind};
use crate::types::Any;
use crate::{Parameters, Premise, Term};

/// The cells of a quotient.
const OF: &str = "of";
const BY: &str = "by";
const IS: &str = "is";

/// What is left out of a rule's premises, and what is said in its place.
#[derive(Default)]
pub(super) struct Divided {
    /// What each variable that reads an operand as a float reads, and what
    /// each that takes a result is compared with, by its name.
    reads: BTreeMap<String, Term<Any>>,
    /// The quotients that divide whole numbers as whole ones, by their place.
    whole: BTreeSet<usize>,
    /// The premises left out, by their place.
    beside: BTreeSet<usize>,
}

impl Divided {
    /// Those of `premises`, where `said` are the variables the rest of the
    /// rule names. One that divides a number read as a float by one that may be
    /// whole, or the other way round, is refused: the grammar has no word for it.
    pub(super) fn of(premises: &[Premise], said: &BTreeSet<String>) -> Result<Self, BuildError> {
        let quotients: Vec<(usize, Parameters)> = premises
            .iter()
            .enumerate()
            .filter_map(|(at, premise)| Some((at, quotient(premise)?)))
            .collect();
        let mut divided = Divided::default();
        let results: BTreeSet<String> = premises
            .iter()
            .filter_map(|premise| match premise {
                Premise::Assert(Proposition::Formula(query)) => {
                    let result = named(&query.parameters(), IS)?.to_string();
                    is_made(&result).then_some(result)
                }
                _ => None,
            })
            .collect();
        if quotients.is_empty() && results.is_empty() {
            return Ok(divided);
        }
        // In how many premises each variable stands.
        let mut stands: BTreeMap<String, usize> = BTreeMap::new();
        for premise in premises {
            for name in rename::variables(from_ref(premise)) {
                *stands.entry(name).or_default() += 1;
            }
        }
        let operands = |name: &str| {
            let takes = |(_, cells): &&(usize, Parameters)| {
                [OF, BY].iter().any(|cell| named(cells, cell) == Some(name))
                    && named(cells, IS) != Some(name)
            };
            quotients.iter().filter(takes).count()
        };
        for (at, premise) in premises.iter().enumerate() {
            if let Some((name, read)) = read_as_float(premise)
                && !said.contains(name)
                && operands(name) > 0
                && stands.get(name) == Some(&(operands(name) + 1))
            {
                divided.reads.insert(name.to_string(), read.clone());
                divided.beside.insert(at);
            }
        }
        for (at, premise) in premises.iter().enumerate() {
            if let Premise::Assert(Proposition::Constraint(Constraint::Equality(held))) = premise
                && let (Some(is), Some(made)) = (held.this.as_term(), held.is.as_term())
                && let Some(name) = made.name()
                && results.contains(name)
                && !said.contains(name)
                && is.name().is_some_and(|is| is != name)
                && stands.get(name) == Some(&2)
            {
                divided.reads.insert(name.to_string(), is.clone());
                divided.beside.insert(at);
            }
        }
        let divisors: Vec<Term<Any>> = quotients
            .iter()
            .filter(|(at, _)| matches!(premises[*at], Premise::Assert(_)))
            .filter_map(|(_, cells)| divided.reads.get(named(cells, BY)?).cloned())
            .collect();
        for (at, cells) in &quotients {
            let refuses_zero = matches!(premises[*at], Premise::Assert(_))
                && cells.get(OF).and_then(Term::as_constant) == Some(&Value::UnsignedInt(1))
                && named(cells, IS)
                    .is_some_and(|name| !said.contains(name) && stands.get(name) == Some(&1))
                && cells
                    .get(BY)
                    .is_some_and(|by| divisors.iter().any(|divisor| same(divisor, by)));
            if refuses_zero {
                divided.beside.insert(*at);
                continue;
            }
            // Nothing is a quotient by a zero that is written out, so what it
            // divides says nothing either.
            let by_zero = cells.get(BY).is_some_and(is_zero);
            let whole = |cell| {
                cells
                    .get(cell)
                    .is_some_and(|term| divided.divides_whole(term))
            };
            let read =
                |cell| named(cells, cell).is_some_and(|name| divided.reads.contains_key(name));
            if !by_zero && (whole(OF) || whole(BY)) {
                if !read(OF) && !read(BY) {
                    divided.whole.insert(*at);
                    continue;
                }
                return Err(BuildError::Premise {
                    premise: premises[*at].to_string(),
                    why: Unsayable::WholeQuotient,
                });
            }
        }
        Ok(divided)
    }

    /// Whether the quotient at `at` divides whole numbers as whole ones.
    pub(super) fn is_whole(&self, at: usize) -> bool {
        self.whole.contains(&at)
    }

    /// Whether the premise at `at` is left out.
    pub(super) fn leaves_out(&self, at: usize) -> bool {
        self.beside.contains(&at)
    }

    /// What the variable `name` reads, where it reads an operand as a float,
    /// or is compared with, where it takes a result.
    pub(super) fn read(&self, name: &str) -> Option<&Term<Any>> {
        self.reads.get(name)
    }

    /// Whether `operand` may be a whole number that is divided as one.
    fn divides_whole(&self, operand: &Term<Any>) -> bool {
        match operand {
            Term::Constant(value) => {
                matches!(value, Value::UnsignedInt(_) | Value::SignedInt(_))
            }
            Term::Variable { name: None, .. } => false,
            Term::Variable {
                name: Some(name), ..
            } => {
                let whole = Primitive::NUMERIC.without(Primitive::FRACTIONAL);
                !self.reads.contains_key(&**name)
                    && operand.kind().is_none_or(|kind| {
                        kind.primitive_part().without(whole) != kind.primitive_part()
                    })
            }
        }
    }
}

/// The cells of `premise`, where it is a quotient that holds or must not.
fn quotient(premise: &Premise) -> Option<Parameters> {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    match proposition {
        Proposition::Formula(query) if query.name() == QUOTIENT => Some(query.parameters()),
        _ => None,
    }
}

fn named<'a>(cells: &'a Parameters, cell: &str) -> Option<&'a str> {
    cells.get(cell).and_then(Term::name)
}

/// The variable of `premise` that takes the value of another term and reads a
/// number as a float, and that term.
fn read_as_float(premise: &Premise) -> Option<(&str, &Term<Any>)> {
    let Premise::Assert(Proposition::Constraint(Constraint::Equality(held))) = premise else {
        return None;
    };
    let reads = held.this.as_term()?;
    (reads.kind() == Some(Kind::Primitive(Primitive::FRACTIONAL)))
        .then_some((reads.name()?, held.is.as_term()?))
}

/// Whether the two are one divisor: any two zeros written out are.
fn same(one: &Term<Any>, other: &Term<Any>) -> bool {
    match (one, other) {
        (Term::Variable { .. }, Term::Variable { .. }) => {
            one.name().is_some() && one.name() == other.name()
        }
        _ => one == other || (is_zero(one) && is_zero(other)),
    }
}

fn is_zero(term: &Term<Any>) -> bool {
    term.as_constant()
        .is_some_and(|value| value.same_number(&Value::UnsignedInt(0)))
}
