//! The reads a rule makes under `unless` of a value the body ties down:
//! what tells whether the `unless` can ever match.
//!
//! An `unless` of a read that holds no such value leaves nothing out. The
//! rule means something and runs, but its author all but certainly meant
//! another, so a replica holding one says so (`dialog.rule/warning`).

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
            kind.uri(),
        )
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

    /// The constants the body's equalities tie each variable to, directly or
    /// through other variables.
    fn tied_constants(&self) -> BTreeMap<String, Vec<Value>> {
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
            .into_iter()
            .flat_map(|(names, values)| names.into_iter().map(move |name| (name, values.clone())))
            .collect()
    }
}
