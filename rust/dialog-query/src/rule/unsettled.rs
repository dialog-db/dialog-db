//! What a variable two optional reads share may be.
//!
//! An optional read keeps the entity it finds nothing of. Where it names the
//! layer it reads by a variable, or the cause of what it finds, or whether
//! that was deduced, the variable is of a fact there may not be. Two reads
//! that share it, each in one of these places, say of two facts that they
//! have it alike, and there is nothing it is where one of them is missing:
//! whichever ran first would say what the other is held to.
//!
//! So another premise has to bind it, and the reads wait for that one. A rule
//! in which none does is refused when its writer compiles it, and one a peer
//! stored is set aside as any that does not compile
//! ([`TypeError::Unsettled`](crate::error::TypeError::Unsettled)).
//!
//! A variable tied to another by an equality is the same one.

use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref;

use thiserror::Error;

use crate::Environment;
use crate::attribute::Relation;
use crate::concept::descriptor::ConceptFieldDescriptor;
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::pattern::Pattern;
use crate::planner::categorize;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::proposition::shaped::{Selected, Shaped};
use crate::rule::deductive::rename;
use crate::term::Term;
use crate::types::Typed;

/// What a variable of an optional read says of the fact it finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Place {
    /// The layer the fact is in.
    Layer,
    /// The cause of the fact.
    Cause,
    /// Whether the fact was deduced.
    Deduced,
}

/// Two optional reads share a variable that no other premise binds. See the
/// [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "{} is {} of what is read of {first} and of {second}, which both may be missing, and no other \
     premise binds it: where one is missing, nothing says what it is. Bind it by a premise, or \
     use two variables",
    self.variables(),
    self.place()
)]
pub struct UnsettledError {
    /// The variable, or those an equality ties, in order.
    pub names: Vec<String>,
    /// What it is of what is found.
    pub place: Place,
    /// The relation one of the two reads.
    pub first: String,
    /// The relation the other reads.
    pub second: String,
}

impl UnsettledError {
    /// The variables as they are written, `?layer`.
    pub fn variables(&self) -> String {
        let named: Vec<_> = self.names.iter().map(|name| format!("?{name}")).collect();
        named.join(" = ")
    }

    /// What it is of what is found, in words.
    pub fn place(&self) -> &'static str {
        match self.place {
            Place::Layer => "the layer",
            Place::Cause => "the cause",
            Place::Deduced => "whether it was deduced",
        }
    }
}

/// A variable of an optional read that is of the fact it finds.
pub(crate) struct Asked<'a> {
    /// Its name.
    pub(crate) name: &'a str,
    place: Place,
    /// The relation read.
    the: String,
}

/// The variables of `premise` that are of what its optional reads find.
pub(crate) fn asked(premise: &Premise) -> Vec<Asked<'_>> {
    let Premise::Assert(proposition) = premise else {
        return Vec::new();
    };
    match proposition {
        Proposition::OptionalAttribute(optional) => {
            let query = optional.query();
            let the = || relation(query.the());
            places(query.layer(), query.cause(), query.deduced(), the)
        }
        Proposition::Shaped(shaped) => match &**shaped {
            Shaped::Read(read) if read.optional => {
                let the = || match &read.the {
                    Selected::Relation(the) => relation(the),
                    Selected::Collection(the) => the.to_string(),
                };
                places(&read.layer, &read.cause, &read.deduced, the)
            }
            _ => Vec::new(),
        },
        Proposition::Concept(query) => layers(query),
        _ => Vec::new(),
    }
}

/// The relation `the` names, or the variable that is one.
fn relation(the: &Term<Relation>) -> String {
    match (the.as_constant(), the.name()) {
        (Some(Value::Symbol(the)), _) => the.to_string(),
        (_, Some(name)) => format!("?{name}"),
        _ => "_".to_string(),
    }
}

fn places<'a, L, C, D>(
    layer: &'a Term<L>,
    cause: &'a Term<C>,
    deduced: &'a Term<D>,
    the: impl Fn() -> String,
) -> Vec<Asked<'a>>
where
    L: Typed,
    C: Typed,
    D: Typed,
{
    [
        (Place::Layer, layer.name()),
        (Place::Cause, cause.name()),
        (Place::Deduced, deduced.name()),
    ]
    .into_iter()
    .filter_map(|(place, name)| {
        Some(Asked {
            name: name?,
            place,
            the: the(),
        })
    })
    .collect()
}

/// The variables that are the layers of the fields `query` reads where they
/// may be missing, but of one a field that is always there is read in too.
fn layers(query: &ConceptQuery) -> Vec<Asked<'_>> {
    let widens = query.widens();
    let fields = query.predicate.with();
    // The layer first: most fields name none, and are not asked more.
    let slot = |field: &ConceptFieldDescriptor| {
        let layer = field.descriptor().layer().and_then(Term::name);
        layer.map(str::to_string)
    };
    let settled: BTreeSet<String> = fields
        .iter()
        .filter(|(_, field)| !widens && !field.is_optional())
        .filter_map(|(_, field)| slot(field))
        .collect();
    fields
        .iter()
        .filter_map(|(_, field)| {
            let slot = slot(field)?;
            Some(Asked {
                name: query.terms.get(&slot)?.name()?,
                place: Place::Layer,
                the: field.the().to_string(),
            })
            .filter(|_| !settled.contains(&slot))
        })
        .collect()
}

/// Refuses two optional reads among `premises` that share a variable no other
/// premise binds.
pub(crate) fn check(premises: &[Premise]) -> Result<(), UnsettledError> {
    let asked: Vec<Vec<Asked<'_>>> = premises.iter().map(asked).collect();
    if asked.iter().map(Vec::len).sum::<usize>() < 2 {
        return Ok(());
    }
    let ties = Ties::of(premises);
    let mut bound: BTreeSet<String> = BTreeSet::new();
    for (premise, asked) in premises.iter().zip(&asked) {
        bound.extend(binds(premise, asked));
    }
    ties.spread(&mut bound);
    // Each variable nothing binds, by one of those it is tied to, with the
    // reads that name it.
    let mut shared: BTreeMap<&str, Vec<&Asked<'_>>> = BTreeMap::new();
    for asked in asked.iter().flatten() {
        if !bound.contains(asked.name) {
            shared.entry(ties.one(asked.name)).or_default().push(asked);
        }
    }
    let refused = shared.into_values().filter(|reads| reads.len() > 1);
    let refused = refused.map(|mut reads| {
        reads.sort_by(|a, b| (&a.the, a.place, a.name).cmp(&(&b.the, b.place, b.name)));
        let names: BTreeSet<&str> = reads[..2].iter().map(|read| read.name).collect();
        UnsettledError {
            names: names.into_iter().map(String::from).collect(),
            place: reads[0].place,
            first: reads[0].the.clone(),
            second: reads[1].the.clone(),
        }
    });
    // Of several, the one that is first by what it reads, however the
    // premises are ordered.
    let first = refused.min_by(|a, b| {
        let by = |error: &UnsettledError| (error.first.clone(), error.second.clone(), error.place);
        by(a).cmp(&by(b)).then_with(|| a.names.cmp(&b.names))
    });
    first.map_or(Ok(()), Err)
}

/// The variables `premise` binds, but for those `asked` of what an optional
/// read of it finds, and for an equality's, which are only of each other.
fn binds(premise: &Premise, asked: &[Asked<'_>]) -> BTreeSet<String> {
    let Premise::Assert(proposition) = premise else {
        return BTreeSet::new();
    };
    match proposition {
        Proposition::Constraint(Constraint::Equality(_)) => BTreeSet::new(),
        Proposition::Attribute(_)
        | Proposition::OptionalAttribute(_)
        | Proposition::Concept(_)
        | Proposition::Shaped(_) => {
            let mut bound = rename::variables(from_ref(premise));
            for asked in asked {
                bound.remove(asked.name);
            }
            bound
        }
        Proposition::Constraint(_) | Proposition::Formula(_) | Proposition::Resolver(_) => {
            let (binds, _) = categorize(
                &premise.schema(),
                &premise.parameters(),
                false,
                &Environment::new(),
            );
            rename::variables(from_ref(premise))
                .into_iter()
                .filter(|name| binds.contains(name))
                .collect()
        }
    }
}

/// The equalities of a rule, each by the variables of its two sides.
struct Ties(Vec<[Side; 2]>);

/// The variables of a side, whether it is one alone, and whether part of it
/// is blank.
struct Side {
    names: Vec<String>,
    alone: bool,
    /// Whether a part of it is blank, so that its variables do not say it.
    open: bool,
}

impl Ties {
    fn of(premises: &[Premise]) -> Self {
        let side = |pattern: &Pattern| Side {
            names: pattern.variables().into_iter().map(String::from).collect(),
            alone: pattern.name().is_some(),
            open: pattern.has_blank(),
        };
        Ties(
            premises
                .iter()
                .filter_map(|premise| match premise {
                    Premise::Assert(Proposition::Constraint(Constraint::Equality(held))) => {
                        Some([side(&held.this), side(&held.is)])
                    }
                    _ => None,
                })
                .collect(),
        )
    }

    /// Adds to `bound` what is equal to what is bound, or to a constant.
    fn spread(&self, bound: &mut BTreeSet<String>) {
        loop {
            let before = bound.len();
            for [one, other] in &self.0 {
                for (from, to) in [(one, other), (other, one)] {
                    if !from.open && from.names.iter().all(|name| bound.contains(name)) {
                        bound.extend(to.names.iter().cloned());
                    }
                }
            }
            if bound.len() == before {
                return;
            }
        }
    }

    /// The first by name of the variables `name` is tied to, itself among
    /// them.
    fn one<'a>(&'a self, name: &'a str) -> &'a str {
        let mut tied = BTreeSet::from([name]);
        loop {
            let before = tied.len();
            for [one, other] in self
                .0
                .iter()
                .filter(|sides| sides.iter().all(|it| it.alone))
            {
                for (from, to) in [(one, other), (other, one)] {
                    if from.names.iter().any(|name| tied.contains(name.as_str())) {
                        tied.extend(to.names.iter().map(String::as_str));
                    }
                }
            }
            if tied.len() == before {
                return tied.first().expect("the variable itself");
            }
        }
    }
}

#[cfg(test)]
mod tests;
