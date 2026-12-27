//! The bounds an author states in the type of a variable, `?n` an integer
//! at least 5, held of the value the variable reads.
//!
//! A type's interval filters nothing where a premise reads by it: the
//! planner states one there for every comparison it proves, and a read asks
//! a value whether it is of the type before it elects one, so a bound asked
//! there would let an older 7 stand for a newest 3. An author's bound is
//! checked of the value elected instead, as the type reads it. A premise
//! holding one runs as two, as one holding a pattern does
//! ([`lower`](crate::pattern::lower)): the read, without the bound, and a
//! type predicate ([`TypeOf`]) with it. The rule keeps the premise as it is
//! written for its identity and its body.

use std::cell::{Cell, RefCell};

use crate::constraint::{Constraint, TypeOf};
use crate::error::TypeError;
use crate::negation::Negation;
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::Writes;
use crate::rule::deductive::rename::change_terms;
use crate::term::Term;
use crate::type_system::{Interval, Type as Kind};
use crate::types::{Any, Typed};

/// The interval `term`, a variable or a blank, states in its type.
pub(crate) fn interval<T: Typed>(term: &Term<T>) -> Option<Kind> {
    if term.is_constant() {
        return None;
    }
    let bounded = |kind: &Kind| -> bool {
        let interval: Option<&Interval> = kind
            .refinement()
            .and_then(|refinement| refinement.interval.as_deref());
        interval.is_some()
    };
    term.kind().filter(bounded)
}

fn first(proposition: &Proposition) -> Option<Kind> {
    let parameters = proposition.parameters();
    if parameters.has_shapes() {
        return parameters.leaves().into_iter().find_map(interval);
    }
    parameters.iter().find_map(|(_, term)| interval(term))
}

/// Whether `premise` states a bound in the type of a term it holds. The type
/// a type predicate asks for is its own, which it checks itself.
pub(crate) fn states(premise: &Premise) -> bool {
    let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) = premise;
    first(proposition).is_some()
}

/// `premises` with each bound a term states taken off it, and a type
/// predicate holding it after the premise. A blank is given a name, which
/// `number` tells apart from every other, so that its value can be asked.
/// A negated premise stating one is refused: it asks whether any fact
/// matches, and gives no value to ask.
pub(crate) fn lower(premises: Vec<Premise>, number: &mut u64) -> Result<Vec<Premise>, TypeError> {
    if !premises.iter().any(states) {
        return Ok(premises);
    }
    let mut lowered = Vec::with_capacity(premises.len() + 1);
    for premise in premises {
        match &premise {
            Premise::Unless(Negation(proposition)) => {
                if let Some(kind) = first(proposition) {
                    return Err(TypeError::UncheckedBound {
                        place: format!("{premise}, under `unless`,"),
                        bounds: kind.to_string(),
                        instead: "conclude the values within the bound with a rule of its own, \
                                  which reads the value and asks its `type`, and deny that",
                    });
                }
                lowered.push(premise);
            }
            Premise::Assert(proposition) => {
                let held = Held::after(*number);
                let read = change_terms(proposition, &held)?;
                *number = held.number.get();
                lowered.push(Premise::Assert(read));
                lowered.extend(held.premises());
            }
        }
    }
    Ok(lowered)
}

/// The writes of a head with each bound a term states taken off it, and the
/// type predicates holding them, which the body then asks; `None` where they
/// state none. A match whose value lies outside one makes none of the
/// rule's writes, as where the body states it. Refused where the body need
/// not give the value: a blank, and a value a match may lack.
pub(crate) fn lower_writes(writes: &Writes) -> Result<Option<(Writes, Vec<Premise>)>, TypeError> {
    let mut found = false;
    for (_, write) in writes.iter() {
        let terms = [Some(&write.of), write.key.as_ref()];
        let terms = terms.into_iter().flatten().chain(write.value_terms());
        for term in terms {
            let Some(kind) = interval(term) else {
                continue;
            };
            found = true;
            if term.is_blank() || write.optional || write.fold.is_some() {
                return Err(TypeError::UncheckedBound {
                    place: format!("The write of {}", write.the()),
                    bounds: kind.to_string(),
                    instead: "read the value in the body and ask its `type` there",
                });
            }
        }
    }
    if !found {
        return Ok(None);
    }
    let held = Held::default();
    let bare = writes.map_terms(|term| held.take(term));
    Ok(Some((bare, held.premises())))
}

/// The bounds the terms of a query asked by itself state: the terms without
/// them, and the predicates its rows are asked. `None` where they state none.
pub(crate) fn asked(terms: &Parameters) -> Option<(Parameters, Vec<TypeOf>)> {
    let states = match terms.has_shapes() {
        true => terms
            .leaves()
            .into_iter()
            .any(|term| interval(term).is_some()),
        false => terms.iter().any(|(_, term)| interval(term).is_some()),
    };
    if !states {
        return None;
    }
    let held = Held::default();
    let bare = terms.map_terms(|term| held.take(term));
    Some((bare, held.asked.into_inner()))
}

/// The bounds taken off the terms of one premise.
#[derive(Default)]
pub(crate) struct Held {
    /// How many blanks have been named, those of the premises before counted.
    number: Cell<u64>,
    asked: RefCell<Vec<TypeOf>>,
}

impl Held {
    fn after(number: u64) -> Self {
        Self {
            number: Cell::new(number),
            ..Self::default()
        }
    }

    /// `term` without the bound it states, which is kept to be asked.
    pub(crate) fn take<T>(&self, term: &Term<T>) -> Term<T>
    where
        T: Typed,
        Term<T>: Clone,
    {
        let Some(kind) = interval(term) else {
            return term.clone();
        };
        let name = match term.name() {
            Some(name) => name.to_string(),
            None => {
                self.number.set(self.number.get() + 1);
                format!("type#{}", self.number.get())
            }
        };
        let bare = Term::<T>::var(name.clone()).with_kind(kind.without_interval());
        let predicate = TypeOf::new(Term::<Any>::var(name), kind);
        let mut asked = self.asked.borrow_mut();
        if !asked.contains(&predicate) {
            asked.push(predicate);
        }
        bare
    }

    fn premises(self) -> Vec<Premise> {
        self.asked
            .into_inner()
            .into_iter()
            .map(|predicate| {
                Premise::Assert(Proposition::Constraint(Constraint::TypeOf(predicate)))
            })
            .collect()
    }
}
