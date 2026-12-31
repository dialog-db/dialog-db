//! What an evaluation left out because no value could be made of it.
//!
//! A value is no larger than one text or composite may be, and nests no
//! deeper than a composite may. What a rule or a query would make past
//! either limit is no value, so the row that would hold it is no row, and
//! the rows beside it are answered as they are. That is a missing row a
//! reader cannot tell from one nothing derives, so the evaluation says it:
//! to the environment ([`LeavesOut`]), with whose premise made the value
//! ([`Maker`]) and which limit it met ([`ValueLimit`]).
//!
//! A plan mostly makes a value before it asks the premises that follow, and
//! a row one of those does not take is no missing row. So what the
//! environment is told is a row that may be one ([`LeftOut`]), and it is one
//! where every other premise of the body takes it: [`LeftOut::question`] is
//! the read that finds out.

use dialog_common::{Arrange as _, Gather as _};
use std::collections::BTreeSet;
use std::fmt::{self, Debug, Display, Formatter};
use std::mem::discriminant;
use std::sync::Arc;

use dialog_corpus::{Entity, MAX_DEPTH, Value};

use crate::concept::query::growth::MAX_WEIGHT_OF_ONE;
use crate::constraint::Constraint;
use crate::pattern::Pattern;
use crate::planner::{Conjunction, Given, Planner};
use crate::rule::analyzer::AnalyzedRule;
use crate::rule::types::TypeEnv;
use crate::selection::{Binding, Match};
use crate::term::Term;
use crate::types::Any;
use crate::{Environment, Premise, Proposition};

/// The limits one value is held to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueLimit {
    /// How large a text or a composite may be.
    Size,
    /// How deeply composites may nest in one another ([`MAX_DEPTH`]).
    Depth,
}

/// What a value past the limit is: "larger than ..." or "nested deeper
/// than ...".
impl Display for ValueLimit {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ValueLimit::Size => write!(f, "larger than {} MiB", MAX_WEIGHT_OF_ONE >> 20),
            ValueLimit::Depth => write!(f, "nested deeper than {MAX_DEPTH} composites"),
        }
    }
}

/// The limits an evaluation in memory met, each once: a row that would
/// hold a value past one of them was left out.
pub type LimitsMet = BTreeSet<ValueLimit>;

/// Whose premise a step of a plan evaluates, and beside which others.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Maker {
    /// The rule's, by the identities it is held under, and the query's own
    /// where there is none.
    rules: Arc<[Entity]>,
    /// The body the premise is one of, where it is known.
    body: Option<Arc<Body>>,
    /// The variable that binds the thing each row is about, where the
    /// premises say.
    head: Option<Arc<str>>,
}

/// The premises a row has to meet together, and what its variables are.
#[derive(Debug, PartialEq)]
struct Body {
    premises: Vec<Premise>,
    types: Arc<TypeEnv>,
}

impl Maker {
    /// The maker of `premises`, the body of the rule held as `rules`, and the
    /// query itself where it is held as none.
    pub fn new(
        rules: impl Into<Arc<[Entity]>>,
        premises: Vec<Premise>,
        types: Arc<TypeEnv>,
    ) -> Self {
        Self {
            rules: rules.into(),
            body: Some(Arc::new(Body { premises, types })),
            head: None,
        }
    }

    /// This maker, each row of which is about the thing `head` binds.
    pub fn about(mut self, head: &str) -> Self {
        self.head = Some(head.into());
        self
    }

    /// The rules the premises are of, by the identities they are held under;
    /// none where they are the query's own.
    pub fn rules(&self) -> &[Entity] {
        &self.rules
    }

    /// The maker of the premises of the rule analyzed as `rule`, held as
    /// `rules`.
    pub fn held_as(rules: impl Into<Arc<[Entity]>>, rule: &AnalyzedRule) -> Self {
        Self::new(rules, rule.premises.clone(), rule.types.clone())
    }
}

/// A row that would hold a value past a limit.
#[derive(Clone, Debug)]
pub struct LeftOut {
    /// The rule that would have made the value, by the identities it is held
    /// under, and the query itself where there is none.
    rules: Arc<[Entity]>,
    /// The limit it met.
    limit: ValueLimit,
    /// The thing the row is about, where it held it when the value was made.
    thing: Option<Entity>,
    /// The variable that binds that thing.
    head: Option<Arc<str>>,
    /// What says whether the row is one but for the value. `None` where it
    /// is known to be.
    row: Option<Arc<Row>>,
}

/// What a row held when the value was made of it.
struct Row {
    body: Arc<Body>,
    /// The premise that would have made the value.
    premise: Premise,
    held: Vec<(String, Binding)>,
}

/// Says which premise, and not what the row held.
impl Debug for Row {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Row")
            .field("premise", &self.premise)
            .finish_non_exhaustive()
    }
}

/// Whether a row that was left out is a missing one.
#[derive(Debug)]
pub enum Question {
    /// It is.
    Missing,
    /// It is not: a premise takes no value past the limit.
    Refused,
    /// It is if this plan answers a row for what the row held.
    Asked(Box<Conjunction>),
}

impl LeftOut {
    /// The rule that would have made the value, by the identities it is held
    /// under, and none where it is the query itself.
    pub fn rules(&self) -> &Arc<[Entity]> {
        &self.rules
    }

    /// The limit it met.
    pub fn limit(&self) -> ValueLimit {
        self.limit
    }

    /// The thing the row is about, where it held it when the value was made.
    pub fn thing(&self) -> Option<&Entity> {
        self.thing.as_ref()
    }

    /// A row, or a group, that nothing but the limit leaves out.
    fn missing(maker: &Maker, limit: ValueLimit) -> Self {
        Self {
            rules: maker.rules.clone(),
            limit,
            thing: None,
            head: maker.head.clone(),
            row: None,
        }
    }

    /// `row`, of which `premise`, one of `maker`'s, makes no value.
    fn of(maker: &Maker, limit: ValueLimit, premise: Premise, row: &Match) -> Self {
        let held = maker.body.clone().map(|body| {
            let mut names = BTreeSet::new();
            for premise in &body.premises {
                names.extend(variables(premise));
                names.extend(premise.layers());
            }
            names.extend(maker.head.as_deref().map(str::to_string));
            let held = names.into_iter().filter_map(|name| {
                let binding = row.lookup(&Term::var(name.as_str())).ok()?;
                Some((name, binding))
            });
            let held = held.collect();
            Arc::new(Row {
                body,
                premise,
                held,
            })
        });
        let mut left_out = Self {
            rules: maker.rules.clone(),
            limit,
            thing: None,
            head: maker.head.clone(),
            row: held,
        };
        left_out.thing = left_out.about(row);
        left_out
    }

    /// Whether `other` was left out as this row was: by the same premise,
    /// with the same variables bound before it. One [`question`](Self::question)
    /// is then asked of both.
    pub fn alike(&self, other: &Self) -> bool {
        let shaped = match (&self.row, &other.row) {
            (Some(this), Some(that)) => {
                let names = this.held.iter().map(|(name, _)| name);
                Arc::ptr_eq(&this.body, &that.body)
                    && this.premise == that.premise
                    && names.eq(that.held.iter().map(|(name, _)| name))
            }
            (None, None) => true,
            _ => false,
        };
        shaped && self.rules == other.rules && self.limit == other.limit
    }

    /// The thing `row`, one that the [`question`](Self::question) of this one
    /// found, is about, where it holds it.
    pub fn about(&self, row: &Match) -> Option<Entity> {
        match row.lookup(&Term::<Any>::var(self.head.as_deref()?)) {
            Ok(Binding::Present(Value::Entity(thing))) => Some(thing),
            _ => None,
        }
    }

    /// What the row held when the value was made of it.
    pub fn held(&self) -> Match {
        let mut held = Match::new();
        for (name, binding) in self.row.iter().flat_map(|row| &row.held) {
            let term = Term::<Any>::var(name.as_str());
            let bound = match binding {
                Binding::Present(value) => held.bind(&term, value.clone()),
                Binding::Absent => held.bind_absent(&term),
            };
            debug_assert!(bound.is_ok(), "each variable is bound once: {bound:?}");
        }
        held
    }

    /// Whether this is a missing row: one every premise takes but the one
    /// that would have made the value.
    ///
    /// The value equals none that is stored or derived, as each of those is
    /// within the limit. So a premise that has to find it is not met, and a
    /// negated one that must not is. What is computed of it is not known, so
    /// such a premise is counted as met.
    pub fn question(&self) -> Question {
        let Some(row) = &self.row else {
            return Question::Missing;
        };
        let held = |name: &str| row.held.iter().any(|(known, _)| known == name);
        let mut rest = row.body.premises.clone();
        let Some(at) = rest.iter().position(|it| same(it, &row.premise)) else {
            // Not a premise as the body spells it, so there is no telling
            // the others from it.
            return Question::Missing;
        };
        let made = rest.remove(at);
        // The variables that would have held the value, or one around it.
        let mut unmade: BTreeSet<String> = variables(&made).filter(|name| !held(name)).gather();
        loop {
            let reads = |premise: &Premise| variables(premise).any(|name| unmade.contains(&name));
            let Some(at) = rest.iter().position(reads) else {
                break;
            };
            match rest.remove(at) {
                Premise::Unless(_) => {}
                Premise::Assert(Proposition::Constraint(constraint)) => {
                    let equal = match &constraint {
                        Constraint::Equality(equality) => {
                            Some((equality.this.clone(), equality.is.clone()))
                        }
                        Constraint::Coalesce(coalesce) => {
                            let of = |term: &Term<Any>| {
                                term.name().is_some_and(|name| unmade.contains(name))
                            };
                            of(&coalesce.source).then(|| {
                                let of = Pattern::Term(coalesce.source.clone());
                                (of, Pattern::Term(coalesce.is.clone()))
                            })
                        }
                        _ => None,
                    };
                    let Some((this, is)) = equal else {
                        continue;
                    };
                    let past = |side: &Pattern| {
                        let mut names = side.terms().into_iter().filter_map(Term::name);
                        names.any(|name| unmade.contains(name))
                    };
                    let other = match (past(&this), past(&is)) {
                        (true, false) => is,
                        (false, true) => this,
                        _ => continue,
                    };
                    match &other {
                        Pattern::Term(Term::Constant(_)) => return Question::Refused,
                        Pattern::Term(term) => match term.name() {
                            Some(name) if held(name) => return Question::Refused,
                            Some(name) => {
                                unmade.insert(name.to_string());
                            }
                            None => {}
                        },
                        // Taken apart, it would give what it is made of.
                        _ => {}
                    }
                }
                Premise::Assert(Proposition::Formula(formula)) => {
                    let schema = formula.schema();
                    let terms = formula.parameters();
                    let reads = terms.iter().any(|(cell, term)| {
                        let past = term.name().is_some_and(|name| unmade.contains(name));
                        past && schema
                            .get(cell)
                            .is_none_or(|field| field.requirement.is_required())
                    });
                    if !reads {
                        return Question::Refused;
                    }
                }
                Premise::Assert(_) => return Question::Refused,
            }
        }
        if rest.is_empty() {
            return Question::Missing;
        }
        let mut scope = Environment::new();
        for (name, _) in &row.held {
            scope.add(name.clone());
        }
        let planner = Planner::with_types(rest, row.body.types.clone());
        match planner.plan_about(&scope, Given::Fitting, false) {
            Ok(plan) => Question::Asked(Box::new(plan)),
            // What is left reads what is computed of the value.
            Err(_) => Question::Missing,
        }
    }
}

/// The variables of `premise`, those inside a map or a list too.
fn variables(premise: &Premise) -> impl Iterator<Item = String> {
    let names: Vec<String> = premise
        .parameters()
        .leaves()
        .filter_map(|term| term.name().map(str::to_string))
        .collect();
    names.into_iter()
}

/// Whether two premises that make a value are one: a plan may type the
/// variables of the body's.
fn same(left: &Premise, right: &Premise) -> bool {
    let (Premise::Assert(this), Premise::Assert(that)) = (left, right) else {
        return false;
    };
    let kind = match (this, that) {
        (Proposition::Formula(this), Proposition::Formula(that)) => {
            discriminant(this) == discriminant(that)
        }
        _ => discriminant(this) == discriminant(that),
    };
    let spelled = |premise: &Premise| -> Vec<(String, Option<String>, Option<_>)> {
        let parameters = premise.parameters();
        let leaves = parameters.addressed().into_iter();
        let mut leaves: Vec<_> = leaves
            .map(|(at, term)| {
                let constant = match term {
                    Term::Constant(value) => Some(value.clone()),
                    Term::Variable { .. } => None,
                };
                (at, term.name().map(str::to_string), constant)
            })
            .collect();
        leaves.arrange_by(|(left, ..), (right, ..)| left.cmp(right));
        leaves
    };
    kind && spelled(left) == spelled(right)
}

/// An environment told of the rows an evaluation leaves out because a
/// value they would hold is past a limit.
pub trait LeavesOut {
    /// A row was left out, which may be a missing one
    /// ([`LeftOut::question`]). Told once for each such row, so what keeps
    /// it keeps it once.
    fn leave_out(&self, row: LeftOut);

    /// A row, or a group, that nothing but `limit` leaves out, of a fold
    /// `maker` holds.
    fn leave_out_of(&self, maker: &Maker, limit: ValueLimit) {
        self.leave_out(LeftOut::missing(maker, limit));
    }

    /// `row`, of which `premise`, one of `maker`'s, makes no value for
    /// `limit`.
    fn leave_out_row(&self, maker: &Maker, premise: Premise, limit: ValueLimit, row: &Match) {
        self.leave_out(LeftOut::of(maker, limit, premise, row));
    }
}
