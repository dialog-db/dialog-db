//! Which variables of a plan may hold a value the slot they stand in does
//! not take, and the check of a row that holds one.
//!
//! A slot such as an entity or a layer takes values of one type (see
//! [`slots`](crate::proposition::slots)). A variable bound by such a slot
//! holds a value of its type, and so does one bound by a read whose field
//! is of exactly that type. A variable bound any other way, by a
//! `coalesce`, a member of a map, an optional field, an untyped read or
//! the caller, may hold anything. The planner knows which it is, so it
//! puts a [`Check`] on the steps that need one and on no other. A row that
//! fails a check matches nothing.

use super::Plan;
use crate::attribute::query::all::CAUSE;
use crate::concept::query::ConceptQuery;
use crate::corpus::Type as ValueType;
use crate::proposition::slots::Slot;
use crate::selection::{Match, Selection};
use crate::type_system::Type as Kind;
use crate::types::Any;
use crate::{Premise, Proposition, Term};
use core::future::ready;
use core::pin::Pin;
use dialog_corpus::ValueView;
use futures_util::TryStreamExt as _;
use std::collections::HashMap;
use std::sync::Arc;

/// A variable that stands in a slot taking values of one type and may hold
/// another.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    /// The variable.
    variable: String,
    /// The type of the values the slot takes.
    needs: ValueType,
    /// Whether the slot is the entity read or written about, which has to
    /// be there. What an absent value in any other slot reads is up to
    /// the read.
    subject: bool,
}

impl Check {
    /// The check of `variable` as the entity a rule concludes about.
    pub(crate) fn subject(variable: &str) -> Self {
        Check {
            variable: variable.to_string(),
            needs: ValueType::Entity,
            subject: true,
        }
    }

    /// The check of the variable `slot` holds, if it holds one.
    pub(crate) fn of(slot: &Slot<'_>) -> Option<Self> {
        Some(Check {
            variable: slot.variable?.to_string(),
            needs: slot.needs,
            subject: matches!(slot.name, "of" | "this"),
        })
    }

    /// Whether `row` holds a value the slot takes, or none yet.
    pub(crate) fn admits(&self, row: &Match) -> bool {
        match row.view(&self.variable) {
            None => true,
            Some(None) => !self.subject,
            // Bytes are taken by a cause alone, and every claim's is the
            // same.
            Some(Some(ValueView::Bytes(held))) => self.needs == ValueType::Bytes && *held == CAUSE,
            Some(Some(held)) => held.data_type() == self.needs,
        }
    }
}

/// The checks of a step or of a body, `None` for the most that need none.
///
/// Held by every step, and most hold none, so it is one pointer wide.
pub type Checks = Option<Arc<Vec<Check>>>;

/// The rows of `selection` that every one of `checks` admits.
pub(crate) fn fitting<'a>(
    selection: Pin<Box<dyn Selection + 'a>>,
    checks: Checks,
) -> Pin<Box<dyn Selection + 'a>> {
    match checks {
        None => selection,
        Some(checks) => Box::pin(
            selection.try_filter(move |row| ready(checks.iter().all(|check| check.admits(row)))),
        ),
    }
}

/// The checks of every step of `steps`.
pub(crate) fn all(steps: &[Plan]) -> Checks {
    shared(
        steps
            .iter()
            .filter_map(|step| step.header().checks.as_deref())
            .flatten()
            .cloned()
            .collect(),
    )
}

/// `checks`, shared by every evaluation of the plan.
fn shared(checks: Vec<Check>) -> Checks {
    (!checks.is_empty()).then(|| Arc::new(checks))
}

/// The checks of the variables in the slots of a body, where nothing in the
/// body can bind one to a value its slot does not take: only what the
/// caller binds is left to check.
///
/// Worked out once for a body, with its types, as a plan is made for every
/// scope a rule is asked from. It is `None` unless every premise is of a
/// kind known to bind its variables by type: a body that holds any other,
/// or a form this does not know, is checked step by step ([`Fit`]).
pub(crate) type Typed = Option<Vec<Check>>;

/// The slots of `premises` that hold values of their type whatever the body
/// binds, where `types` are the types the body gives its variables.
pub(crate) fn typed(premises: &[Premise], types: &HashMap<String, Kind>) -> Typed {
    let mut slots: Vec<Check> = Vec::new();
    for proposition in premises.iter().filter_map(positive) {
        if !matches!(
            proposition,
            Proposition::Attribute(_) | Proposition::Concept(_)
        ) {
            return None;
        }
        for slot in proposition.slots() {
            let Some(check) = Check::of(&slot) else {
                continue;
            };
            if !proven(proposition, &slot) {
                return None;
            }
            match slots
                .iter_mut()
                .find(|known| known.variable == check.variable)
            {
                Some(known) if known.needs != check.needs => return None,
                Some(known) => known.subject |= check.subject,
                None => slots.push(check),
            }
        }
    }
    // Whether a variable bound to a value of `one` type, or of any, is no
    // slot's, or that of a slot which takes the type.
    let fits = |name: &str, one: Option<ValueType>| {
        slots
            .iter()
            .all(|slot| slot.variable != name || one == Some(slot.needs))
    };
    for proposition in premises.iter().filter_map(positive) {
        let fit = match proposition {
            Proposition::Attribute(query) => query
                .is()
                .name()
                .is_none_or(|name| fits(name, value_type(query.is(), types.get(name).cloned()))),
            Proposition::Concept(query) => {
                !query.terms.has_shapes()
                    && query.terms.iter().all(|(parameter, term)| {
                        parameter == "this"
                            || term
                                .name()
                                .is_none_or(|name| fits(name, field_type(query, parameter, term)))
                    })
            }
            _ => false,
        };
        if !fit {
            return None;
        }
    }
    Some(slots)
}

/// Whether `row` holds in every one of the `typed` slots a value it takes.
/// True where they are not known: a plan then checks each for itself.
pub(crate) fn fits(typed: &Typed, row: &Match) -> bool {
    typed
        .iter()
        .flatten()
        .all(|check: &Check| check.admits(row))
}

/// The `typed` slots that `occurrence`, read from a table, may bind to a
/// value they do not take. Every row of a table is about an entity, and
/// its other columns hold what the rules concluded.
pub(crate) fn unsure(typed: &Typed, occurrence: &ConceptQuery) -> Vec<Check> {
    let entity = occurrence.terms.get("this").and_then(Term::name);
    typed
        .iter()
        .flatten()
        .filter(|check| {
            let name = Some(check.variable.as_str());
            (name != entity || check.needs != ValueType::Entity)
                && occurrence.terms.iter().any(|(_, term)| term.name() == name)
        })
        .cloned()
        .collect()
}

/// What a caller of a plan binds its variables to.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Given<'a> {
    /// These variables to entities, where it binds them, and any other to
    /// any value.
    Entities(&'a [&'a str]),
    /// Every variable to a value that [`fits`].
    Fitting,
}

/// Tells which steps of a plan check what, step by step.
#[derive(Debug)]
pub(crate) enum Fit {
    /// Every slot holds a value of its type: no step checks anything.
    /// Holds whether the body leaves open that `this` is an entity.
    Typed { open: bool },
    /// The variables the steps so far, and the caller, are known to have
    /// bound to values of one type.
    Stepwise(HashMap<String, ValueType>),
}

impl Fit {
    /// The start of a plan of premises whose slots are `typed`, in a scope
    /// that binds what `bound` tells, to values as `given`.
    pub(crate) fn of(typed: &Typed, bound: impl Fn(&str) -> bool, given: Given<'_>) -> Self {
        let (subjects, fitting) = match given {
            Given::Entities(subjects) => (subjects, false),
            Given::Fitting => (&[][..], true),
        };
        let entity = |name: &str| subjects.contains(&name) && bound(name);
        if let Some(slots) = typed
            && slots.iter().all(|slot| {
                let name = &slot.variable;
                fitting || !bound(name) || (slot.needs == ValueType::Entity && entity(name))
            })
        {
            let known = slots
                .iter()
                .any(|slot| slot.variable == "this" && slot.needs == ValueType::Entity);
            return Fit::Typed {
                open: !known && !entity("this"),
            };
        }
        Fit::Stepwise(
            subjects
                .iter()
                .filter(|name| bound(name))
                .map(|name| (name.to_string(), ValueType::Entity))
                .collect(),
        )
    }

    /// The checks `premise` needs where the variables `bound` tells are
    /// bound.
    pub(crate) fn step(&mut self, premise: &Premise, bound: impl Fn(&str) -> bool) -> Checks {
        let Fit::Stepwise(known) = self else {
            return None;
        };
        // A premise under `unless` checks each slot for itself, and binds
        // nothing.
        let proposition = positive(premise)?;
        let slots = proposition.slots();
        let mut checks = Vec::new();
        for slot in &slots {
            if let Some(name) = slot.variable
                && bound(name)
                && known.get(name) != Some(&slot.needs)
            {
                checks.extend(Check::of(slot));
            }
        }
        for slot in &slots {
            if let Some(name) = slot.variable
                && proven(proposition, slot)
            {
                known.insert(name.to_string(), slot.needs);
            }
        }
        let mut value = |term: &Term<Any>, one: Option<ValueType>| {
            if let Some(name) = term.name()
                && let Some(one) = one
            {
                known.entry(name.to_string()).or_insert(one);
            }
        };
        match proposition {
            Proposition::Attribute(query) => {
                value(query.is(), value_type(query.is(), query.is().kind()));
            }
            Proposition::Concept(query) => {
                for (name, term) in query.terms.iter() {
                    value(term, field_type(query, name, term));
                }
            }
            _ => {}
        }
        shared(checks)
    }

    /// The check of the entity the whole body concludes about.
    pub(crate) fn conclusion(self) -> Checks {
        let open = match self {
            Fit::Typed { open } => open,
            Fit::Stepwise(known) => known.get("this") != Some(&ValueType::Entity),
        };
        open.then(|| Arc::new(vec![Check::subject("this")]))
    }
}

/// What `premise` states, unless it is under `unless`.
fn positive(premise: &Premise) -> Option<&Proposition> {
    match premise {
        Premise::Assert(proposition) => Some(proposition),
        Premise::Unless(_) => None,
    }
}

/// Whether a row `proposition` yields holds a value of its type in `slot`.
/// An attribute read binds every slot. An optional read, and a concept with
/// an optional field, may leave any but the entity absent.
fn proven(proposition: &Proposition, slot: &Slot<'_>) -> bool {
    matches!(proposition, Proposition::Attribute(_)) || matches!(slot.name, "of" | "this")
}

/// The one type of the values `query` binds `term` to under `parameter`,
/// where that is a field every row holds and the field is of one type.
fn field_type(query: &ConceptQuery, parameter: &str, term: &Term<Any>) -> Option<ValueType> {
    let (_, field) = query
        .predicate
        .with()
        .iter()
        .find(|(name, _)| *name == parameter)?;
    value_type(term, field.content_type().map(Kind::from)).filter(|_| !field.is_optional())
}

/// The one type of the values `term` is bound to where they are read as
/// `kind`, if they are of one and never absent. Bytes are left out: not
/// every byte string is a cause.
fn value_type(term: &Term<Any>, kind: Option<Kind>) -> Option<ValueType> {
    let kind = kind.filter(|kind| !kind.is_optional() && !term.is_optional())?;
    kind.primitive_part()
        .as_singleton()
        .filter(|one| *one != ValueType::Bytes)
}

#[cfg(test)]
mod tests {
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::{Check, Checks, all};
    use crate::corpus::Type as ValueType;
    use crate::rule::DeduceDescriptor;
    use crate::{DeductiveRule, Environment};
    use anyhow::Result;
    use serde_json::{Value as Json, json};

    fn var(name: &str) -> Json {
        json!({ "?": { "name": name } })
    }

    fn read(the: &str, of: &str, is: Json) -> Json {
        json!({
            "assert": { "the": { "symbol:": the }, "cardinality": "many" },
            "where": { "of": var(of), "is": is }
        })
    }

    /// A read of `about`'s field `the`, declared to be an entity.
    fn declared(the: &str, about: &str, is: Json) -> Json {
        json!({
            "assert": { "with": { "y": { "the": the, "as": "entity:" } } },
            "where": { "this": var(about), "y": is }
        })
    }

    /// The variables the steps of the rule concluding `app/out` of `?of`
    /// check, and those its conclusion does, once `scope` is bound.
    fn checked(of: &str, when: Vec<Json>, scope: &[&str]) -> Result<(Vec<String>, Vec<String>)> {
        let rule: DeductiveRule = serde_json::from_value::<DeduceDescriptor>(json!({
            "deduce": [{ "attribute": { "the": "app/out" }, "of": var(of), "is": var("out") }],
            "when": when
        }))?
        .compile()?;
        let mut bound = Environment::new();
        for name in scope {
            bound.add(*name);
        }
        let plan = rule.plan(&bound);
        let names = |checks: Checks| {
            checks
                .iter()
                .flat_map(|checks| checks.iter())
                .map(|check| check.variable.clone())
                .collect()
        };
        Ok((names(all(&plan.steps)), names(plan.checks)))
    }

    /// A join through a field declared to be an entity checks nothing, with
    /// its entity free or bound by the caller: no step can bind another
    /// value there.
    #[dialog_common::test]
    fn it_checks_nothing_of_a_typed_join() -> Result<()> {
        for scope in [&[][..], &["this"]] {
            assert_eq!(
                checked(
                    "this",
                    vec![
                        declared("app/to", "this", var("next")),
                        declared("app/to", "next", var("last")),
                        read("app/name", "last", var("out")),
                    ],
                    scope,
                )?,
                (vec![], vec![]),
                "{scope:?}"
            );
        }
        Ok(())
    }

    /// A variable a `coalesce` binds is checked by the first read that
    /// takes an entity there, and by no later one.
    #[dialog_common::test]
    fn it_checks_a_fallback_once() -> Result<()> {
        let mut optional = read("app/to", "this", var("maybe"));
        optional["assert"]["optional"] = json!(true);
        let coalesce = json!({
            "assert": "coalesce",
            "where": { "source": var("maybe"), "fallback": 5, "is": var("next") }
        });
        let (steps, concludes) = checked(
            "this",
            vec![
                read("app/kind", "this", json!({ "?": {} })),
                optional,
                coalesce,
                read("app/name", "next", var("out")),
                read("app/size", "next", json!({ "?": {} })),
            ],
            &[],
        )?;
        assert_eq!((steps.len(), concludes.len()), (1, 0), "{steps:?}");
        Ok(())
    }

    /// A member of a map is of any type, so a read by one is checked,
    /// whatever type the read gives the variable.
    #[dialog_common::test]
    fn it_checks_a_member_of_a_map() -> Result<()> {
        let whole = json!({
            "assert": { "with": { "y": { "the": "app/map" } } },
            "where": {
                "this": var("this"),
                "y": { "match": { "map": [[{ "text:": "a" }, var("next")]] } }
            }
        });
        let (steps, concludes) = checked(
            "this",
            vec![whole, read("app/name", "next", var("out"))],
            &[],
        )?;
        assert_eq!((steps.len(), concludes.len()), (1, 0), "{steps:?}");
        Ok(())
    }

    /// A rule about what an untyped read binds checks what it concludes
    /// about.
    #[dialog_common::test]
    fn it_checks_an_untyped_subject_as_it_concludes() -> Result<()> {
        assert_eq!(
            checked("this", vec![read("app/of", "out", var("this"))], &[])?,
            (vec![], vec!["this".to_string()])
        );
        Ok(())
    }

    /// Bytes fit a cause where they are every claim's.
    #[dialog_common::test]
    fn it_admits_the_one_cause_alone() -> Result<()> {
        use crate::{Match, Term, Value};
        let check = Check {
            variable: "cause".to_string(),
            needs: ValueType::Bytes,
            subject: false,
        };
        for (held, fits) in [
            (Value::Bytes(vec![0; 32]), true),
            (Value::Bytes(vec![0; 40]), false),
            (Value::Bytes(Vec::new()), false),
            (Value::Bytes(vec![1, 2]), false),
            (Value::UnsignedInt(5), false),
        ] {
            let mut row = Match::new();
            row.bind(&Term::var("cause"), held.clone())?;
            assert_eq!(check.admits(&row), fits, "{held:?}");
        }
        assert!(check.admits(&Match::new()), "not bound yet");
        Ok(())
    }
}
