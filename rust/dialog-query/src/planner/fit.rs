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

use crate::attribute::query::all::CAUSE;
use crate::concept::query::ConceptQuery;
use crate::corpus::Type as ValueType;
use crate::proposition::slots::Slot;
use crate::rule::deductive::rename::Rename;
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
    variable: Arc<str>,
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
            variable: variable.into(),
            needs: ValueType::Entity,
            subject: true,
        }
    }

    /// The check of the variable `slot` holds, if it holds one.
    pub(crate) fn of(slot: &Slot<'_>) -> Option<Self> {
        Some(Check {
            variable: slot.variable?.clone(),
            needs: slot.needs,
            subject: subject(slot),
        })
    }

    /// This check of the slots of a body whose variables were renamed as
    /// `names` says.
    pub(crate) fn renamed(&self, names: &Rename) -> Self {
        let name = names.get(&*self.variable);
        Check {
            variable: name.map_or_else(|| self.variable.clone(), |name| name.as_str().into()),
            ..self.clone()
        }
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

/// The checks of one step, `None` for the most that need none.
type Checks = Option<Arc<Vec<Check>>>;

/// What a plan checks of the values its slots hold.
///
/// Held once by a plan, and by none that checks nothing, rather than by
/// each of its steps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanChecks {
    /// The checks of each step, in the order of the steps.
    steps: Vec<Checks>,
    /// The checks of every step together.
    all: Checks,
    /// Of the body of a rule, that of the entity it concludes about where
    /// the body may bind it to what is none: no fact is about such a value,
    /// so the row concludes nothing.
    conclusion: Checks,
}

impl PlanChecks {
    /// The checks of the step at `index`.
    pub(crate) fn step(&self, index: usize) -> Checks {
        self.steps.get(index).cloned().flatten()
    }

    /// The checks of the steps at `indexes` alone, as those of a plan of
    /// these steps. `None` where none of them needs one.
    pub(crate) fn of_steps(&self, indexes: &[usize]) -> Option<Arc<Self>> {
        let steps: Vec<Checks> = indexes.iter().map(|index| self.step(*index)).collect();
        steps.iter().any(Option::is_some).then(|| {
            Arc::new(PlanChecks {
                steps,
                all: None,
                conclusion: None,
            })
        })
    }

    /// The checks of every step together.
    pub(crate) fn all(&self) -> Checks {
        self.all.clone()
    }

    /// The check of the entity the whole body concludes about.
    pub(crate) fn conclusion(&self) -> Checks {
        self.conclusion.clone()
    }
}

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
    let mut slots = Slots::default();
    for proposition in premises.iter().filter_map(positive) {
        if !matches!(
            proposition,
            Proposition::Attribute(_) | Proposition::Concept(_)
        ) {
            return None;
        }
        let mut agree = true;
        proposition.each_slot(&mut |slot| {
            let Some(name) = slot.variable else {
                return;
            };
            agree &= proven(proposition, &slot);
            match slots.get_mut(name) {
                Some(known) => {
                    agree &= known.needs == slot.needs;
                    known.subject |= subject(&slot);
                }
                None => Check::of(&slot).into_iter().for_each(|it| slots.add(it)),
            }
        });
        if !agree {
            return None;
        }
    }
    // Whether a variable bound to a value of `one` type, or of any, is no
    // slot's, or that of a slot which takes the type.
    let fits = |name: &str, one: &dyn Fn() -> Option<ValueType>| {
        slots.get(name).is_none_or(|slot| one() == Some(slot.needs))
    };
    for proposition in premises.iter().filter_map(positive) {
        let fit = match proposition {
            Proposition::Attribute(query) => query.is().name().is_none_or(|name| {
                fits(name, &|| value_type(query.is(), types.get(name).cloned()))
            }),
            Proposition::Concept(query) => {
                !query.terms.has_shapes()
                    && query.terms.iter().all(|(parameter, term)| {
                        parameter == "this"
                            || term.name().is_none_or(|name| {
                                fits(name, &|| field_type(query, parameter, term))
                            })
                    })
            }
            _ => false,
        };
        if !fit {
            return None;
        }
    }
    Some(slots.checks)
}

/// The slots [`typed`] has found so far, one for each variable.
#[derive(Default)]
struct Slots {
    checks: Vec<Check>,
    /// Where the check of each variable is, once there are more than
    /// [`FEW`]: fewer are looked through.
    places: HashMap<Arc<str>, usize>,
}

/// How many variables are looked through for one: more than all but few
/// rules have.
const FEW: usize = 32;

impl Slots {
    fn place(&self, name: &str) -> Option<usize> {
        match self.checks.len() > FEW {
            true => self.places.get(name).copied(),
            false => (self.checks.iter()).position(|check| *check.variable == *name),
        }
    }

    fn get(&self, name: &str) -> Option<&Check> {
        self.place(name).map(|at| &self.checks[at])
    }

    fn get_mut(&mut self, name: &str) -> Option<&mut Check> {
        self.place(name).map(|at| &mut self.checks[at])
    }

    /// Add `check`, of a variable that has none.
    fn add(&mut self, check: Check) {
        self.checks.push(check);
        if self.checks.len() > FEW {
            let known = self.places.len();
            for (at, check) in self.checks.iter().enumerate().skip(known) {
                self.places.insert(check.variable.clone(), at);
            }
        }
    }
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
            let name = Some(&*check.variable);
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
    /// Every slot holds a value of its type, unless the caller binds it to
    /// another: `given` are the checks of what the caller binds, made once
    /// before the first step. Holds whether the body leaves `open` that
    /// `this` is an entity.
    Typed { open: bool, given: Vec<Check> },
    /// The variables the steps so far, and the caller, are known to have
    /// bound to values of one type.
    Stepwise {
        known: HashMap<Arc<str>, ValueType>,
        /// The checks of each step so far.
        steps: Vec<Vec<Check>>,
    },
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
        if let Some(slots) = typed {
            let known = slots
                .iter()
                .any(|slot| &*slot.variable == "this" && slot.needs == ValueType::Entity);
            let unsure = |slot: &&Check| {
                let name = &slot.variable;
                !fitting && bound(name) && !(slot.needs == ValueType::Entity && entity(name))
            };
            return Fit::Typed {
                open: !known && !entity("this"),
                given: slots.iter().filter(unsure).cloned().collect(),
            };
        }
        Fit::Stepwise {
            known: subjects
                .iter()
                .filter(|name| bound(name))
                .map(|name| (Arc::from(*name), ValueType::Entity))
                .collect(),
            steps: Vec::new(),
        }
    }

    /// Take `premise` as the next step, where the variables `bound` tells
    /// are bound.
    pub(crate) fn step(&mut self, premise: &Premise, bound: impl Fn(&str) -> bool) {
        let Fit::Stepwise { known, steps } = self else {
            return;
        };
        steps.push(Self::checks(known, premise, bound));
    }

    /// The checks `premise` needs after steps that leave `known`, which it
    /// adds what it proves to.
    fn checks(
        known: &mut HashMap<Arc<str>, ValueType>,
        premise: &Premise,
        bound: impl Fn(&str) -> bool,
    ) -> Vec<Check> {
        // A premise under `unless` checks each slot for itself, and binds
        // nothing.
        let Some(proposition) = positive(premise) else {
            return Vec::new();
        };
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
                known.insert(name.clone(), slot.needs);
            }
        }
        let mut value = |term: &Term<Any>, one: Option<ValueType>| {
            if let Term::Variable {
                name: Some(name), ..
            } = term
                && let Some(one) = one
            {
                known.entry(name.clone()).or_insert(one);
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
        checks
    }

    /// What the plan of the steps taken checks, `None` for nothing. With
    /// `concludes`, that includes the entity a rule concludes about.
    pub(crate) fn finish(self, concludes: bool) -> Option<Arc<PlanChecks>> {
        let (open, steps) = match self {
            Fit::Typed { open, given } if given.is_empty() => (open, Vec::new()),
            Fit::Typed { open, given } => (open, vec![given]),
            Fit::Stepwise { known, steps } => {
                (known.get("this") != Some(&ValueType::Entity), steps)
            }
        };
        let conclusion = match concludes && open {
            true => shared(vec![Check::subject("this")]),
            false => None,
        };
        let all = shared(steps.iter().flatten().cloned().collect());
        (conclusion.is_some() || all.is_some()).then(|| {
            Arc::new(PlanChecks {
                steps: steps.into_iter().map(shared).collect(),
                all,
                conclusion,
            })
        })
    }
}

/// What `premise` states, unless it is under `unless`.
fn positive(premise: &Premise) -> Option<&Proposition> {
    match premise {
        Premise::Assert(proposition) => Some(proposition),
        Premise::Unless(_) => None,
    }
}

/// Whether `slot` is the entity a premise reads about.
fn subject(slot: &Slot<'_>) -> bool {
    matches!(slot.name, "of" | "this")
}

/// Whether a row `proposition` yields holds a value of its type in `slot`.
/// An attribute read binds every slot. An optional read, and a concept with
/// an optional field, may leave any but the entity absent.
fn proven(proposition: &Proposition, slot: &Slot<'_>) -> bool {
    matches!(proposition, Proposition::Attribute(_)) || subject(slot)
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

    use super::{Check, Checks, Fit, Given};
    use crate::corpus::Type as ValueType;
    use crate::rule::DeduceDescriptor;
    use crate::{DeductiveRule, Environment, Match, Term, Value};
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
        .compile_unstored()?;
        let mut bound = Environment::new();
        for name in scope {
            bound.add(*name);
        }
        let plan = rule.plan(&bound);
        let names = |checks: Checks| {
            checks
                .iter()
                .flat_map(|checks| checks.iter())
                .map(|check| check.variable.to_string())
                .collect()
        };
        let checks = plan.checks.as_deref();
        Ok((
            names(checks.and_then(|checks| checks.all())),
            names(checks.and_then(|checks| checks.conclusion())),
        ))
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

    /// What a caller binds is checked once, before the first step, where the
    /// body gives every slot its type. That refuses the rows that checking
    /// step by step does, whatever each variable holds.
    #[dialog_common::test]
    fn it_refuses_at_the_start_what_the_steps_refuse() -> Result<()> {
        let layered = |the: &str, of: &str, is: Json, layer: &str| {
            let mut premise = read(the, of, is);
            premise["where"]["in"] = var(layer);
            premise
        };
        let mut caused = read("app/name", "next", var("out"));
        caused["where"]["cause"] = var("last");
        let bodies = [
            vec![
                declared("app/to", "this", var("next")),
                declared("app/to", "next", var("last")),
                read("app/name", "last", var("out")),
            ],
            vec![
                declared("app/to", "this", var("next")),
                layered("app/name", "next", var("out"), "last"),
            ],
            vec![declared("app/to", "this", var("next")), caused],
        ];
        let values = [
            Value::Entity("id:a".parse()?),
            Value::String("a".into()),
            Value::Boolean(true),
            Value::Bytes(vec![0; 32]),
            Value::Bytes(vec![1]),
        ];
        let (mut refused, mut admitted) = (0, 0);
        for when in bodies {
            let rule: DeductiveRule = serde_json::from_value::<DeduceDescriptor>(json!({
                "deduce": [{ "attribute": { "the": "app/out" }, "of": var("this"), "is": var("out") }],
                "when": when
            }))?
            .compile_unstored()?;
            let typed = rule.analysis().types.typed_slots();
            assert!(typed.is_some(), "the body types every slot");
            for scope in [
                &["this"][..],
                &["next"],
                &["last"],
                &["next", "last"],
                &["this", "next", "last"],
            ] {
                let mut bound = Environment::new();
                for name in scope {
                    bound.add(*name);
                }
                let plan = rule.plan(&bound);
                for given in [Given::Entities(&[]), Given::Entities(&["this"])] {
                    let holds = |name: &str| bound.contains(name);
                    let once = Fit::of(typed, holds, given).finish(false);
                    let mut steps = Fit::of(&None, holds, given);
                    for step in &plan.steps {
                        steps.step(&step.as_premise(), |name| step.env().contains(name));
                    }
                    let steps = steps.finish(false);
                    let admits = |checks: Option<Checks>, row: &Match| {
                        checks
                            .flatten()
                            .is_none_or(|checks| checks.iter().all(|check| check.admits(row)))
                    };
                    for choice in 0..values.len().pow(scope.len() as u32) {
                        let mut row = Match::new();
                        let mut choice = choice;
                        for name in scope {
                            let value = values[choice % values.len()].clone();
                            row.bind(&Term::var(*name), value)?;
                            choice /= values.len();
                        }
                        let first = admits(once.as_deref().map(|checks| checks.step(0)), &row);
                        let each = admits(steps.as_deref().map(|checks| checks.all()), &row);
                        assert_eq!(first, each, "{scope:?} {given:?} {row:?}");
                        if first {
                            admitted += 1;
                        } else {
                            refused += 1;
                        }
                    }
                }
            }
        }
        assert!(refused > 0 && admitted > 0, "{refused} {admitted}");
        Ok(())
    }

    /// Bytes fit a cause where they are every claim's.
    #[dialog_common::test]
    fn it_admits_the_one_cause_alone() -> Result<()> {
        let check = Check {
            variable: "cause".into(),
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
