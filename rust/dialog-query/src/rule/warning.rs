//! What a rule says that its author all but certainly did not mean.
//!
//! An `unless` of a read that holds no such value leaves nothing out, and a
//! `coalesce` that falls back to its own source has nothing to fall back to.
//! Such a rule means something and runs, so a replica holding one says so
//! (`dialog.rule/warning`) and sets nothing aside.

use super::analyzer::AnalyzedRule;
use crate::attribute::The;
use crate::constraint::Constraint;
use crate::corpus::Value;
use crate::negation::Negation;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::{Term, Type};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Display, Error as FmtError, Formatter, Result as FmtResult};

/// A read under `unless` of a value the body ties down: a constant written
/// into it, or a variable an equality ties to one.
#[derive(Clone, Debug, PartialEq)]
pub struct NegatedConstant {
    /// The relation read.
    pub the: The,
    /// The value it is read with.
    pub value: Value,
    /// The type it is read as; `None` where it is read as any.
    pub kind: Option<Type>,
    /// Whether the value stands where the entity read does.
    pub subject: bool,
}

impl NegatedConstant {
    /// Whether a read as `kind` can hold the value: a number the type has,
    /// whichever way it is written (`4.0` of an integer), and any number of
    /// a float, which reads each as the nearest it has.
    pub fn fits(&self, kind: Type) -> bool {
        let own = self.value.data_type();
        if own.is_number() && kind.is_number() {
            return kind == Type::Float
                || kind == Type::Number
                || self
                    .value
                    .clone()
                    .viewed_as(kind)
                    .is_some_and(|viewed| viewed.same_number(&self.value));
        }
        self.value.clone().conform(kind).data_type() == kind.storage()
    }

    /// Why the `unless` never matches, where the relation is read as the
    /// rule reads it; `None` where it can.
    pub fn misread(&self) -> Option<Unmatched> {
        self.never(self.kind?)
    }

    /// Why the `unless` never matches, the relation declared as `declared`
    /// says, one type for each declaration, `None` in it one of any value;
    /// `None` where some declaration can hold the value, or there is none.
    pub fn undeclared(&self, declared: &[Option<Type>]) -> Option<Unmatched> {
        if self.subject || declared.is_empty() {
            return None;
        }
        let mut why = None;
        for kind in declared {
            let never = self.never((*kind)?)?;
            why.get_or_insert(never);
        }
        why
    }

    fn never(&self, kind: Type) -> Option<Unmatched> {
        (!self.fits(kind)).then(|| Unmatched {
            read: self.clone(),
            kind,
        })
    }
}

/// An `unless` that never matches: the read it negates, and the type that
/// holds no such value.
#[derive(Clone, Debug, PartialEq)]
pub struct Unmatched {
    /// The read under `unless`.
    pub read: NegatedConstant,
    /// The type the value is none of.
    pub kind: Type,
}

impl Display for Unmatched {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        let Unmatched { read, kind } = self;
        let place = if read.subject { "of" } else { "with" };
        write!(
            f,
            "unmatched: `unless` asks for {} {place} {}, which is no {}, so it leaves nothing out",
            read.the,
            serde_json::to_string(&read.value).map_err(|_| FmtError)?,
            kind.uri().trim_end_matches(':'),
        )
    }
}

/// A `coalesce` with no value to fall back to, which leaves out each row whose
/// source has none.
#[derive(Clone, Debug, PartialEq)]
pub struct EmptyFallback {
    /// The relation the source is read from, where a premise reads it.
    pub of: Option<String>,
    /// Whether the fallback is the source itself; a blank otherwise.
    pub own: bool,
}

impl Display for EmptyFallback {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        f.write_str("no-fallback: `coalesce`")?;
        if let Some(the) = &self.of {
            write!(f, " of {the}")?;
        }
        let fallback = if self.own {
            "its own source"
        } else {
            "a blank"
        };
        write!(
            f,
            " falls back to {fallback}, so it leaves out each row whose source has no value"
        )
    }
}

/// What a rule says that its author all but certainly did not mean, though
/// the rule runs: a row of `dialog.rule/warning`.
#[derive(Clone, Debug, PartialEq)]
pub enum Warning {
    /// An `unless` that never matches.
    Unmatched(Unmatched),
    /// A `coalesce` with no value to fall back to.
    EmptyFallback(EmptyFallback),
}

impl Display for Warning {
    fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
        match self {
            Warning::Unmatched(why) => Display::fmt(why, f),
            Warning::EmptyFallback(why) => Display::fmt(why, f),
        }
    }
}

impl AnalyzedRule {
    /// Each read of a value the body ties down that this rule makes under
    /// `unless`, in the order of its premises. A field that may be missing is
    /// not among them: it holds where nothing is read. Nor is a listing a
    /// read declares its values among, which narrows no read.
    pub fn negated_constants(&self) -> Vec<NegatedConstant> {
        let tied = self.tied_constants();
        let mut found = Vec::new();
        for premise in self.premises() {
            let Premise::Unless(Negation(Proposition::Concept(query))) = premise else {
                continue;
            };
            let values = |name: &str| match query.terms.get(name) {
                Some(Term::Constant(value)) => vec![value.clone()],
                Some(term) => term
                    .name()
                    .and_then(|name| tied.get(name).cloned())
                    .unwrap_or_default(),
                None => Vec::new(),
            };
            for (at, (name, field)) in query.predicate.with().iter().enumerate() {
                if field.is_optional() {
                    continue;
                }
                let of = |value, kind, subject| NegatedConstant {
                    the: field.descriptor().the().clone(),
                    value,
                    kind,
                    subject,
                };
                if at == 0 {
                    let subjects = values("this").into_iter();
                    found.extend(subjects.map(|value| of(value, Some(Type::Entity), true)));
                }
                let kind = field.descriptor().content_type();
                found.extend(values(name).into_iter().map(|value| of(value, kind, false)));
            }
        }
        found
    }

    /// Each `coalesce` of this rule that has no value to fall back to, in the
    /// order of its premises: its fallback is its own source, the variable
    /// itself or one the body's equalities tie to it, or a blank.
    pub fn empty_fallbacks(&self) -> Vec<EmptyFallback> {
        let classes = self.tied_variables();
        let mut found = Vec::new();
        for premise in self.premises() {
            let Premise::Assert(Proposition::Constraint(Constraint::Coalesce(coalesce))) = premise
            else {
                continue;
            };
            let Some(source) = coalesce.source.name() else {
                continue;
            };
            let same = classes
                .iter()
                .map(|(names, _)| names)
                .find(|names| names.contains(source));
            let is_source =
                |name: &str| name == source || same.is_some_and(|same| same.contains(name));
            let own = match (&coalesce.fallback, coalesce.fallback.name()) {
                (Term::Constant(_), _) => continue,
                (_, None) => false,
                (_, Some(name)) if is_source(name) => true,
                _ => continue,
            };
            found.push(EmptyFallback {
                of: self.premises().find_map(|read| reads(read, source)),
                own,
            });
        }
        found
    }

    /// The constants the body's equalities tie each variable to, directly or
    /// through other variables.
    fn tied_constants(&self) -> BTreeMap<String, Vec<Value>> {
        self.tied_variables()
            .into_iter()
            .flat_map(|(names, values)| names.into_iter().map(move |name| (name, values.clone())))
            .collect()
    }

    /// The variables the body's equalities tie to each other, directly or
    /// through others, with the constants they are tied to.
    fn tied_variables(&self) -> Vec<(BTreeSet<String>, Vec<Value>)> {
        let mut classes: Vec<(BTreeSet<String>, Vec<Value>)> = Vec::new();
        for premise in self.premises() {
            let Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) = premise
            else {
                continue;
            };
            let (Pattern::Term(this), Pattern::Term(is)) = (&equality.this, &equality.is) else {
                continue;
            };
            let mut class = (BTreeSet::new(), Vec::new());
            for side in [this, is] {
                match side {
                    Term::Constant(value) => class.1.push(value.clone()),
                    side => class.0.extend(side.name().map(str::to_string)),
                }
            }
            let (joined, apart): (Vec<_>, Vec<_>) = classes
                .into_iter()
                .partition(|(names, _)| !names.is_disjoint(&class.0));
            for (names, values) in joined {
                class.0.extend(names);
                class.1.extend(values);
            }
            classes = apart;
            classes.push(class);
        }
        classes
    }
}

/// The relation `premise` reads the values of `variable` from, if it reads it.
fn reads(premise: &Premise, variable: &str) -> Option<String> {
    match premise {
        Premise::Assert(Proposition::Concept(query)) => {
            query.predicate.with().iter().find_map(|(name, field)| {
                let term = query.terms.get(name)?;
                (term.name() == Some(variable)).then(|| field.descriptor().the().to_string())
            })
        }
        Premise::Assert(Proposition::OptionalAttribute(read)) => {
            let Term::Constant(Value::Symbol(the)) = read.query().the() else {
                return None;
            };
            (read.is().name() == Some(variable)).then(|| the.to_string())
        }
        _ => None,
    }
}
