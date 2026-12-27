//! What the layer two optional reads share may be.
//!
//! An optional read keeps the entity it finds nothing of. Where it names the
//! layer it reads by a variable and runs before anything binds the variable,
//! it reads every layer, and binds the variable to the one it found a fact
//! in, or to none. So of two such reads of one variable, the first says what
//! layer the second is read in: a person with a nickname and no email has the
//! one where the nickname is read first, and neither where the email is.
//!
//! Another premise has to bind the variable then, and the reads wait for that
//! one ([`Planner`](crate::planner::Planner)). A rule in which only optional
//! reads bind it is refused when its writer compiles it, and one a peer
//! stored is set aside as any that does not compile
//! ([`TypeError::Unsettled`](crate::error::TypeError::Unsettled)).
//!
//! A read is optional as the plan runs it: one whose value another premise
//! takes only where it is there is a plain read, and binds what it names. The
//! cause of a fact, and whether it was deduced, are compared and not read by,
//! so two reads that share a variable for either join on it in every order.

use std::collections::BTreeSet;
use std::ptr;
use std::rc::Rc;

use thiserror::Error;

use crate::Environment;
use crate::attribute::Relation;
use crate::concept::descriptor::ConceptFieldDescriptor;
use crate::concept::query::ConceptQuery;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::error::TypeError;
use crate::planner::{Needs, apply_types};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::canonical::distinct;
use crate::rule::types::TypeEnv;
use crate::term::Term;

/// Which layer a variable is goes by which of two optional reads runs first.
/// See the [module](self).
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error(
    "{} is the layer of a fact that may be missing, and only the reads of {first} and of {second}, \
     which both may find none, say which: it would go by which is read first. Bind it by another \
     premise, or use two variables",
    self.variables()
)]
pub struct UnsettledError {
    /// The variable, or those an equality ties, in order.
    pub names: Vec<String>,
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
}

/// The layer of an optional read, where a variable names it.
pub(crate) struct Asked<'a> {
    /// Its name.
    pub(crate) name: &'a str,
    /// The relation read.
    the: String,
}

/// The variables that name the layers of the optional reads of `premise`.
pub(crate) fn asked(premise: &Premise) -> Vec<Asked<'_>> {
    let Premise::Assert(proposition) = premise else {
        return Vec::new();
    };
    match proposition {
        Proposition::OptionalAttribute(optional) => {
            let query = optional.query();
            let asked = query.layer().name().map(|name| Asked {
                name,
                the: relation(query.the()),
            });
            asked.into_iter().collect()
        }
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
            let slot = slot(field).filter(|slot| !settled.contains(slot))?;
            Some(Asked {
                name: query.terms.get(&slot)?.name()?,
                the: field.the().to_string(),
            })
        })
        .collect()
}

/// Refuses `premises`, lowered and typed by `types`, where an answer goes by
/// which of two optional reads runs first.
///
/// It takes the premises as the planner does, each once it can run, and an
/// optional read last where another premise names what it asks for. Where only
/// such reads are left, one is refused beside another whose run would bind
/// what it asks for.
pub(crate) fn check(premises: &[Premise], types: &TypeEnv) -> Result<(), TypeError> {
    if premises.iter().map(|it| asked(it).len()).sum::<usize>() < 2 {
        return Ok(());
    }
    // A premise written twice is the premise once.
    let premises = premises.iter().cloned();
    let premises = distinct(premises.map(|it| apply_types(it, types)).collect())?;
    let mut left: Vec<Left<'_>> = premises.iter().map(Left::of).collect();
    let mut bound = Environment::new();
    loop {
        run(&mut left, &mut bound);
        let waiting: Vec<usize> = (0..left.len())
            .filter(|at| left[*at].needs.feasible(&bound).is_ok())
            .collect();
        if waiting.is_empty() {
            return Ok(());
        }
        if let Some(error) = undecided(&left, &waiting, &bound) {
            return Err(error.into());
        }
        // None of them decides what another finds, so they run in any order.
        for at in waiting.into_iter().rev() {
            let read = left.remove(at);
            if let Ok(binds) = read.needs.feasible(&bound) {
                bound.absorb(&binds);
            }
        }
    }
}

/// A premise that has not run.
#[derive(Clone)]
struct Left<'a> {
    premise: &'a Premise,
    needs: Rc<Needs>,
    asked: Rc<Vec<Asked<'a>>>,
}

impl<'a> Left<'a> {
    fn of(premise: &'a Premise) -> Self {
        Left {
            premise,
            needs: Rc::new(Needs::of(premise)),
            asked: Rc::new(asked(premise)),
        }
    }

    /// What it asks for that `bound` does not hold.
    fn open(&self, bound: &Environment) -> impl Iterator<Item = &Asked<'a>> {
        self.asked.iter().filter(|it| !bound.contains(it.name))
    }

    /// Whether it waits for one of `left`, itself at `at` among them, that
    /// names what it asks for. A negation runs once that is bound, and a read
    /// that asks for one thing twice waits for itself.
    fn waits(&self, at: usize, left: &[Left<'_>], bound: &Environment) -> bool {
        self.open(bound).any(|asked| {
            self.asked.iter().filter(|it| it.name == asked.name).count() > 1
                || left.iter().enumerate().any(|(index, other)| {
                    index != at
                        && !matches!(other.premise, Premise::Unless(_))
                        && other.needs.names().any(|name| name == asked.name)
                })
        })
    }
}

/// Runs each of `left` that can run and waits for no other, and adds what it
/// binds to `bound`.
fn run(left: &mut Vec<Left<'_>>, bound: &mut Environment) {
    while let Some((at, binds)) = left.iter().enumerate().find_map(|(at, it)| {
        let binds = it.needs.feasible(bound).ok()?;
        (!it.waits(at, left, bound)).then_some((at, binds))
    }) {
        left.remove(at);
        bound.absorb(&binds);
    }
}

/// What is bound once those of `left` at `first` have run, in that order, and
/// all that can run after them without those at `held`.
fn after(left: &[Left<'_>], first: &[usize], held: &[usize], bound: &Environment) -> Environment {
    let mut bound = bound.clone();
    for at in first {
        if let Ok(binds) = left[*at].needs.feasible(&bound) {
            bound.absorb(&binds);
        }
    }
    let kept = |at: &usize| !first.contains(at) && !held.contains(at);
    let mut rest: Vec<_> = (0..left.len())
        .filter(kept)
        .map(|at| left[at].clone())
        .collect();
    run(&mut rest, &mut bound);
    bound
}

/// Two of `left`, one of them of `waiting`, the reads that can run, of which
/// the one would bind what the other asks for, and the other can run without
/// it: the first such two by what they read, however the premises are ordered.
fn undecided(left: &[Left<'_>], waiting: &[usize], bound: &Environment) -> Option<UnsettledError> {
    let mut found: Vec<UnsettledError> = Vec::new();
    for one in waiting {
        let settled = after(left, &[*one], &[], bound);
        let others: Vec<usize> = waiting.iter().copied().filter(|at| at != one).collect();
        for (at, other) in left.iter().enumerate() {
            let twice = |asked: &Asked<'_>| {
                let same = |it: &&Asked<'_>| it.name == asked.name;
                other.asked.iter().filter(same).count() > 1
            };
            for asked in other.open(bound) {
                let decided = match at == *one {
                    true => twice(asked),
                    false => {
                        let without = after(left, &others, &[*one, at], bound);
                        settled.contains(asked.name) && other.needs.feasible(&without).is_ok()
                    }
                };
                if decided {
                    found.push(unsettled(left, &left[*one], asked, bound));
                }
            }
        }
    }
    found.into_iter().min_by(|a, b| {
        let by = |error: &UnsettledError| (error.first.clone(), error.second.clone());
        by(a).cmp(&by(b)).then_with(|| a.names.cmp(&b.names))
    })
}

/// The refusal of a read that asks for `asked`, which `one` would bind.
fn unsettled(
    left: &[Left<'_>],
    one: &Left<'_>,
    asked: &Asked<'_>,
    bound: &Environment,
) -> UnsettledError {
    // An equality ties a variable of the one to that of the other.
    let mut tied = bound.clone();
    tied.add(asked.name);
    let mut equalities: Vec<_> = left
        .iter()
        .filter(|it| {
            matches!(
                it.premise,
                Premise::Assert(Proposition::Constraint(Constraint::Equality(_)))
            )
        })
        .cloned()
        .collect();
    run(&mut equalities, &mut tied);
    let theirs = one.open(bound).filter(|it| tied.contains(it.name));
    let mut names: BTreeSet<&str> = theirs.map(|it| it.name).collect();
    names.insert(asked.name);
    // What the one reads: for a read that asks twice, the other of the two.
    let same = one
        .asked
        .iter()
        .find(|it| !ptr::eq(*it, asked) && tied.contains(it.name) && !bound.contains(it.name));
    let reads = same.or(one.asked.first());
    let mut the = [
        asked.the.clone(),
        reads.map(|it| it.the.clone()).unwrap_or_default(),
    ];
    the.sort();
    let [first, second] = the;
    UnsettledError {
        names: names.into_iter().map(String::from).collect(),
        first,
        second,
    }
}

#[cfg(test)]
mod tests;
