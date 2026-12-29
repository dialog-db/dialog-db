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
//!
//! A negated premise stays one premise, as it is written: it denies a row for
//! which a fact matches, and one whose value lies outside the bound does not
//! match ([`denied`]).

use std::cell::{Cell, RefCell};
use std::future::ready;
use std::pin::Pin;

use dialog_common::ConditionalSend;
use futures_util::TryStreamExt as _;
use futures_util::future::Either;

use crate::Claim;
use crate::constraint::{Constraint, TypeOf};
use crate::corpus::Value;
use crate::error::{EvaluationError, TypeError};
use crate::parameters::Parameters;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::query::{Application, Output, realized_where};
use crate::rule::Writes;
use crate::rule::deductive::rename::change_terms;
use crate::selection::Selection;
use crate::term::Term;
use crate::type_system::{Bounds, Interval, Primitive, Type as Kind};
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

/// Whether `premise` runs as two for a bound stated in the type of a term it
/// holds. The type a type predicate asks for is its own, which it checks
/// itself, and a negated premise runs as one.
pub(crate) fn states(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(proposition) => first(proposition).is_some(),
        Premise::Unless(_) => false,
    }
}

/// `premises` with each bound a term states taken off it, and a type
/// predicate holding it after the premise. A blank is given a name, which
/// `number` tells apart from every other, so that its value can be asked.
pub(crate) fn lower(premises: Vec<Premise>, number: &mut u64) -> Result<Vec<Premise>, TypeError> {
    if !premises.iter().any(states) {
        return Ok(premises);
    }
    let mut lowered = Vec::with_capacity(premises.len() + 1);
    for premise in premises {
        match &premise {
            Premise::Unless(_) => lowered.push(premise),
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
/// state none. A match whose value lies outside one makes none of the rule's
/// writes and gives its folds nothing, as where the body states it; a match
/// that lacks the value of an optional write makes the others. Refused of a
/// retraction of whatever a cell holds: its value is of no match.
pub(crate) fn lower_writes(writes: &Writes) -> Result<Option<(Writes, Vec<Premise>)>, TypeError> {
    let mut found = false;
    let mut lacked: Vec<&str> = Vec::new();
    for (_, write) in writes.iter() {
        let by = write.fold.as_ref().and_then(|fold| fold.by.as_ref());
        let placed = [Some(&write.of), write.key.as_ref(), by];
        let terms = placed.into_iter().flatten().chain(write.value_terms());
        for term in terms {
            let Some(kind) = interval(term) else {
                continue;
            };
            found = true;
            if term.is_blank() {
                return Err(TypeError::UncheckedBound {
                    place: format!("The retraction of {}", write.the()),
                    bounds: kind.to_string(),
                    instead: "read the value in the body, bounded there, and retract that",
                });
            }
        }
        if write.optional {
            lacked.extend(write.value_terms().filter_map(Term::name));
        }
    }
    if !found {
        return Ok(None);
    }
    let held = Held::default();
    let bare = writes.map_terms(|term| held.take(term));
    let mut premises = held.asked.into_inner();
    for predicate in &mut premises {
        if predicate
            .of
            .name()
            .is_some_and(|name| lacked.contains(&name))
        {
            predicate.is = predicate.is.clone().optional();
        }
    }
    Ok(Some((bare, premises.into_iter().map(asking).collect())))
}

/// The premise asking `predicate`.
fn asking(predicate: TypeOf) -> Premise {
    Premise::Assert(Proposition::Constraint(Constraint::TypeOf(predicate)))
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

/// Takes note of the bound `term`, one of an attribute query asked by itself,
/// states: its rows are then asked it ([`holding`]), a blank under the name
/// `blank`. The bound stays on the term where `scans`, as the range a scan
/// that elects nothing reads; a read that elects one claim of a cell reads
/// without it, or an older 7 would stand for a newest 3.
pub(crate) fn watch<T: Typed>(
    term: &mut Term<T>,
    blank: &str,
    scans: bool,
    bounds: &mut Vec<TypeOf>,
) {
    let Some(kind) = interval(term) else {
        return;
    };
    // Nothing is changed in the common read, a scan whose value is named.
    if let (true, Some(name)) = (scans, term.name()) {
        bounds.push(TypeOf::new(Term::<Any>::var(name), kind));
        return;
    }
    let name = term.name().unwrap_or(blank).to_string();
    let read = match scans {
        true => kind.clone(),
        false => kind.without_interval(),
    };
    *term = Term::<T>::var(name.as_str()).with_kind(read);
    bounds.push(TypeOf::new(Term::<Any>::var(name), kind));
}

/// The rows of a query asked by itself that hold every one of `bounds`. A
/// query that states none, as nearly every one, passes its rows on.
pub(crate) fn holding<'a>(rows: impl Selection + 'a, bounds: Vec<TypeOf>) -> impl Selection + 'a {
    if bounds.is_empty() {
        return Either::Left(rows);
    }
    Either::Right(rows.try_filter_map(move |row| {
        let holds = bounds.iter().try_fold(true, |held, bound| {
            Ok::<_, EvaluationError>(held && bound.holds(&row)?)
        });
        ready(holds.map(|held| held.then_some(row)))
    }))
}

/// [`holding`], of rows boxed already: those of a query that states no bound
/// are passed on as they are.
pub(crate) fn holding_boxed<'a>(
    rows: Pin<Box<dyn Selection + 'a>>,
    bounds: Vec<TypeOf>,
) -> Pin<Box<dyn Selection + 'a>> {
    match bounds.is_empty() {
        true => rows,
        false => Box::pin(holding(rows, bounds)),
    }
}

/// The claims of an attribute query asked by itself whose value, the term
/// `is`, holds the bound it states. A claim is asked rather than the row it is
/// of, which would have its value read twice.
pub(crate) fn claims<'a, Q, Env, S>(
    query: Q,
    env: &'a Env,
    is: fn(&Q) -> &Term<Any>,
    run: impl Fn(Q, &'a Env) -> S + ConditionalSend + 'a,
) -> impl Output<Claim> + 'a
where
    Q: Application<Conclusion = Claim>,
    Env: crate::Scope<'a>,
    S: Selection + Unpin + 'a,
{
    let stated = stated_kind(is(&query)).and_then(Stated::of);
    realized_where(query, env, run, move |_, claim| match &stated {
        Some(stated) => stated.holds(claim.is()),
        None => true,
    })
}

/// The bound the type of a value states, read once to be asked of each claim.
struct Stated {
    kind: Kind,
    bounds: Bounds,
    /// The types whose values `kind` reads as they are.
    as_is: Primitive,
}

impl Stated {
    fn of(kind: &Kind) -> Option<Self> {
        let interval = kind.refinement()?.interval.as_ref()?;
        Some(Self {
            bounds: interval.bounds(kind.reads_floats()),
            as_is: kind.read_as_is(),
            kind: kind.clone(),
        })
    }

    /// Whether `value`, a stored one, is read within the bound.
    fn holds(&self, value: &Value) -> bool {
        if self.as_is.contains(value.data_type()) {
            return self.bounds.hold(value);
        }
        self.kind
            .view(value.clone())
            .is_some_and(|read| self.bounds.hold(&read))
    }
}

/// The kind of `term` where it is a variable or a blank.
fn stated_kind(term: &Term<Any>) -> Option<&Kind> {
    match term {
        Term::Variable { descriptor, .. } => descriptor.as_kind(),
        Term::Constant(_) => None,
    }
}

/// The bounds the terms of `proposition`, a denied one, state: the
/// proposition without them, a blank given a name so that its value can be
/// asked, and the predicates whose bounds ([`TypeOf::bounds`]) a row that
/// denies meets. `None` where it states none.
pub(crate) fn denied(
    proposition: &Proposition,
) -> Result<Option<(Proposition, Vec<TypeOf>)>, TypeError> {
    if first(proposition).is_none() {
        return Ok(None);
    }
    let held = Held {
        named: "unless",
        ..Held::default()
    };
    let bare = change_terms(proposition, &held)?;
    Ok(Some((bare, held.asked.into_inner())))
}

/// The bounds taken off the terms of one premise.
pub(crate) struct Held {
    /// What a blank is named by, before its number: apart for a denied
    /// premise, whose rows are matched to rows that name others.
    named: &'static str,
    /// How many blanks have been named, those of the premises before counted.
    number: Cell<u64>,
    asked: RefCell<Vec<TypeOf>>,
}

impl Default for Held {
    fn default() -> Self {
        Self {
            named: "type",
            number: Cell::default(),
            asked: RefCell::default(),
        }
    }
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
                format!("{}#{}", self.named, self.number.get())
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
        self.asked.into_inner().into_iter().map(asking).collect()
    }
}
