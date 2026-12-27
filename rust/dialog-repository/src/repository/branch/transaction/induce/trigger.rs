//! Triggers: an effect fires on the relation in its head and on no other
//! premise.
//!
//! An effect is an inductive rule written with a trigger
//! (`dialog.rule/trigger`). Its other premises are its circumstance: they
//! are read when the trigger fires it, and none of them fires it. The
//! index a commit finds a rule by, `dialog.rule/on`, names every relation
//! the rule reads, an effect's too, and a peer may have written it. So
//! the trigger is read here from the rule's body, which its identity
//! hashes, once the index has given the rule.
//!
//! Waking an effect on its trigger alone is half of it. An evaluation in
//! full finds every match that holds, and one whose trigger row is old
//! holds as well as one whose row is new. So a match is written only
//! where its trigger row is one the round touched:
//!
//! - a row the round asserted, in the layer the premise reads; asserted
//!   again while it holds, it fires again;
//! - a derived row that holds now and did not before the round
//!   ([`before`], [`arrivals_undone`]). What a derived row is derived
//!   from says nothing of which rows moved, so the premise is read over
//!   both states and the rows compared. A concept is one record, so a
//!   field of it changing is a new row, named by the effect or not.
//!
//! A retracted row fires nothing. A retraction can fire an effect whose
//! trigger is derived, where a row comes to hold for it: of a fact a rule
//! reads under `unless`, of the largest value under `max`, or of a rule.
//!
//! The trigger is kept as a relation and not as a premise, so an effect
//! reading its head's relation twice fires on either.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use dialog_corpus::{Change, Changes, Entity, Fact, Instruction, Relation, Update as _, Value};
use dialog_query::rule::statement::Reach;
use dialog_query::selection::Standing;
use dialog_query::type_system::Type as Kind;
use dialog_query::{
    Any, Environment, EvaluationError, InductiveRule, Match, Planner, Premise, Proposition, Term,
};
use futures_util::TryStreamExt as _;
use futures_util::future::join;

use super::{Emits, SOURCE, emit_matches, evaluation, planning};
use crate::placement::{channel_layer, memory_layer};
use crate::repository::branch::session::{Composite, QueryEnv};
use crate::rules::Earlier;
use crate::{CommitError, Staged};

/// What a round reacts to: the instructions of the round before it, or of
/// the commit, each run of them with the layer it was written into.
#[derive(Clone, Default)]
pub(super) struct Stimulus {
    /// The instructions, those that can install a rule first.
    pub(super) rows: Vec<Instruction>,
    /// How many of `rows` can install a rule: what a channel carries,
    /// after them, is its data and runs none.
    pub(super) installable: usize,
    /// Where each run of `rows` begins, and the layer it is of.
    runs: Vec<(usize, Entity)>,
}

impl Stimulus {
    /// Whether nothing is to be reacted to.
    pub(super) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// `rows`, which land in the primary.
    pub(super) fn land(&mut self, rows: Vec<Instruction>) {
        self.land_in(memory_layer(), rows);
    }

    /// `rows`, which stand in `layer`.
    pub(super) fn land_in(&mut self, layer: Entity, rows: Vec<Instruction>) {
        self.run(layer, rows);
        self.installable = self.rows.len();
    }

    /// The rows at `range`, each with the layer it is of.
    pub(super) fn placed(
        &self,
        range: &Range<usize>,
    ) -> impl Iterator<Item = (&Entity, &Instruction)> + Clone {
        let range = range.clone();
        self.runs().flat_map(move |(layer, start, rows)| {
            let range = range.clone();
            rows.iter()
                .enumerate()
                .filter(move |(at, _)| range.contains(&(start + at)))
                .map(move |(_, row)| (layer, row))
        })
    }

    /// Each run of rows, with its layer and where it begins.
    fn runs(&self) -> impl Iterator<Item = (&Entity, usize, &[Instruction])> + Clone {
        self.runs.iter().enumerate().map(|(at, (start, layer))| {
            let end = self
                .runs
                .get(at + 1)
                .map_or(self.rows.len(), |(next, _)| *next);
            (layer, *start, &self.rows[*start..end])
        })
    }

    /// The writes into layers among `changes`, which land there.
    pub(super) fn land_layered(&mut self, changes: &Changes) {
        self.layered(changes);
        self.installable = self.rows.len();
    }

    /// The transients `changes` holds: rows of the loopback, then of the
    /// layers its shares name.
    pub(super) fn dispatch(&mut self, changes: &Changes) {
        self.run(channel_layer(), changes.clone().into_instructions());
        self.layered(changes);
    }

    fn run(&mut self, layer: Entity, rows: Vec<Instruction>) {
        if rows.is_empty() {
            return;
        }
        self.runs.push((self.rows.len(), layer));
        match self.rows.is_empty() {
            true => self.rows = rows,
            false => self.rows.extend(rows),
        }
    }

    /// The writes into layers among `changes`.
    fn layered(&mut self, changes: &Changes) {
        for (layer, of, the, change) in changes.iter_in() {
            if self.runs.last().is_none_or(|(_, last)| last != layer) {
                self.runs.push((self.rows.len(), layer.clone()));
            }
            let fact = |is: &Value| Fact {
                the: the.clone(),
                of: of.clone(),
                is: is.clone(),
            };
            self.rows.push(match change {
                Change::Assert(is, cardinality) => Instruction::Assert(fact(is), *cardinality),
                Change::AssertThrough(is, lens) => Instruction::AssertThrough(fact(is), *lens),
                Change::Retract(is) | Change::RetractThrough(is, _) => {
                    Instruction::Retract(fact(is))
                }
            });
        }
    }

    /// The facts of `the` asserted, each with the layer it was written
    /// into.
    fn asserted<'s>(&'s self, the: &'s Relation) -> impl Iterator<Item = (&'s Entity, &'s Fact)> {
        self.runs()
            .flat_map(|(layer, _, rows)| rows.iter().map(move |row| (layer, row)))
            .filter_map(move |(layer, row)| match row.asserted() {
                Some(fact) if fact.the == *the => Some((layer, fact)),
                _ => None,
            })
    }
}

/// The state before a round that follows another: what that one read,
/// `view`, without its transients, `landing` of whose staged layers after
/// the first two are writes that land.
pub(super) fn before<'a>(view: &QueryEnv<'a>, landing: usize) -> QueryEnv<'a> {
    let staged = view.staged();
    let layers = staged
        .iter()
        .take(1)
        .chain(staged.iter().skip(2).take(landing))
        .cloned()
        .collect();
    view.restaged(layers)
}

/// The state before the first round: the layers `composite` holds, none
/// of the commit's writes, and `arrived`, what entered each since the last
/// induction, undone in it. It is undone in memory over the trees `view`
/// reads, so a replica holding part of the branch is asked for nothing of
/// the trees the arrivals replaced. A retraction staged over a tree leaves
/// the tree's rule answering, so a rule that arrived is left out by name,
/// and one that left is put back at the install it had (`dated`), which
/// decides what is set aside.
pub(super) fn arrivals_undone<'a, 's>(
    view: &QueryEnv<'a>,
    composite: &Composite,
    arrived: impl Iterator<Item = (&'s Entity, &'s Instruction)> + Clone,
    dated: &[(Entity, Entity, Entity, Standing)],
) -> QueryEnv<'a> {
    let mut undone: Vec<(&Entity, Changes)> = Vec::new();
    // What arrived is retracted first, so a fact retracted and asserted
    // in it stands as it did.
    for retracting in [true, false] {
        for (layer, row) in arrived.clone() {
            let at = match undone.iter().position(|(held, _)| *held == layer) {
                Some(at) => at,
                None => {
                    undone.push((layer, Changes::new()));
                    undone.len() - 1
                }
            };
            let changes = &mut undone[at].1;
            match row {
                Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _)
                    if retracting =>
                {
                    changes.dissociate(fact.the.clone(), fact.of.clone(), fact.is.clone());
                }
                Instruction::Retract(fact) if !retracting => changes.associate(
                    fact.the.clone(),
                    fact.of.clone(),
                    fact.is.clone(),
                    dialog_corpus::Cardinality::Many,
                ),
                _ => {}
            }
        }
    }
    let layers = undone
        .into_iter()
        .map(|(layer, changes)| match *layer == memory_layer() {
            true => Staged::from(changes),
            false => Staged::from(changes).in_layer(layer.clone()),
        })
        .collect();
    let mut composite = composite.clone();
    let without: Vec<(Entity, Entity)> = arrived
        .filter_map(|(layer, row)| match row {
            Instruction::Assert(fact, _) if fact.the == *SOURCE => {
                Some((layer.clone(), fact.of.clone()))
            }
            _ => None,
        })
        .collect();
    let dated = dated.to_vec();
    composite.earlier =
        (!without.is_empty() || !dated.is_empty()).then(|| Arc::new(Earlier { without, dated }));
    view.recomposed(composite, layers)
}

/// An effect's trigger, and where its body reads it.
pub(super) struct Trigger {
    /// The relation the effect fires on.
    relation: Relation,
    /// The rule's premises, each that reads the trigger naming the entity
    /// and the value it reads.
    premises: Vec<Premise>,
    /// The premises reading the trigger.
    reads: Vec<Read>,
}

/// One premise reading the trigger: where it is among the premises, and
/// the terms a match says its row by.
struct Read {
    at: usize,
    of: Term<Any>,
    is: Term<Any>,
    /// The layer the premise reads; blank for every one.
    layer: Term<Any>,
    /// The types the premise reads a stored value through, one after the
    /// other: the field's, and the variable's own. None for a constant, which
    /// is met by the number stored.
    through: Vec<Kind>,
}

/// The types a read of the field of type `field` into `is` reads a stored
/// value through, in the order it does.
fn through(rule: &InductiveRule, field: Option<Kind>, is: &Term<Any>) -> Vec<Kind> {
    if is.is_constant() {
        return Vec::new();
    }
    let inferred = is
        .name()
        .and_then(|name| rule.analysis().type_of(name).cloned());
    field.into_iter().chain(is.kind()).chain(inferred).collect()
}

/// A row of the trigger: its entity, its value, and its layer where the
/// premise says one.
type Row = (Entity, Value, Option<Value>);

impl Read {
    /// Whether the premise reads what is written into `layer`.
    fn reads(&self, layer: &Entity) -> bool {
        match &self.layer {
            Term::Constant(Value::Entity(read)) => read == layer,
            _ => true,
        }
    }

    /// Whether the premise reads the stored `value` as `is`: one number,
    /// whatever type holds either, once read through the premise's types.
    fn reads_as(&self, value: &Value, is: &Value) -> bool {
        if !value.data_type().is_number() || self.through.is_empty() {
            return value.reads_as(is);
        }
        self.through
            .iter()
            .try_fold(value.clone(), |value, kind| kind.view(value))
            .is_some_and(|read| read.same_number(is))
    }

    /// The row of the trigger `matched` holds; `None` where an optional
    /// read found none.
    fn row(&self, matched: &Match) -> Option<Row> {
        let value = |term: &Term<Any>| matched.lookup(term).ok()?.content().ok();
        let of = Entity::try_from(value(&self.of)?).ok()?;
        Some((of, value(&self.is)?, value(&self.layer)))
    }
}

/// `term`, or a variable of its type called `name` where it is blank. The
/// name begins as no written variable's does.
fn named<T: dialog_query::Typed + Clone>(term: &Term<T>, name: String) -> Term<T>
where
    T::Descriptor: Clone,
{
    match term {
        Term::Variable {
            name: None,
            descriptor,
        } => Term::Variable {
            name: Some(name.into()),
            descriptor: descriptor.clone(),
        },
        named => named.clone(),
    }
}

impl Trigger {
    /// The trigger of `rule`, `None` for a rule written with none, which
    /// fires on every premise.
    pub(super) fn of(rule: &InductiveRule) -> Option<Self> {
        let relation: Relation = rule.label().trigger.as_ref()?.parse().ok()?;
        let mut premises = rule.analysis().premises.clone();
        let mut reads = Vec::new();
        for at in rule.trigger_premises() {
            let Premise::Assert(premise) = &mut premises[at] else {
                continue;
            };
            let (of, is) = (format!("~of#{at}"), format!("~is#{at}"));
            match premise {
                Proposition::Attribute(query) => {
                    **query = query.reading(named(query.of(), of), named(query.is(), is));
                    reads.push(Read {
                        at,
                        of: Term::<Any>::from(query.of()),
                        is: query.is().clone(),
                        through: through(rule, None, query.is()),
                        layer: Term::<Any>::from(query.layer()),
                    });
                }
                Proposition::OptionalAttribute(query) => {
                    **query = query.reading(named(query.of(), of), named(query.is(), is));
                    reads.push(Read {
                        at,
                        of: Term::<Any>::from(query.of()),
                        is: query.is().clone(),
                        through: through(rule, None, query.is()),
                        layer: Term::<Any>::from(query.query().layer()),
                    });
                }
                Proposition::Concept(query) => {
                    let fields: Vec<_> = query
                        .predicate
                        .with()
                        .iter()
                        .filter(|(_, field)| Reach::of(field.descriptor().the()).covers(&relation))
                        .map(|(name, field)| {
                            let layer = field.descriptor().layer().map(Term::<Any>::from);
                            let declared = field.descriptor().content_type().map(Kind::from);
                            let layer = layer.unwrap_or_else(Term::blank);
                            (name.to_string(), layer, declared)
                        })
                        .collect();
                    let mut name = |operand: &str, variable: String| {
                        let term = named(
                            &query
                                .terms
                                .get(operand)
                                .cloned()
                                .unwrap_or_else(Term::blank),
                            variable,
                        );
                        query.terms.insert(operand.to_string(), term.clone());
                        term
                    };
                    let of = name("this", of);
                    for (field, layer, declared) in fields {
                        let is = name(&field, format!("{is}/{field}"));
                        reads.push(Read {
                            at,
                            of: of.clone(),
                            through: through(rule, declared, &is),
                            is,
                            layer,
                        });
                    }
                }
                _ => {}
            }
        }
        Some(Trigger {
            relation,
            premises,
            reads,
        })
    }

    /// Whether a round that asserted `asserted`, and in which `derived`
    /// changed derivedly, touched the trigger.
    pub(super) fn wakes(&self, asserted: &[Fact], derived: &BTreeSet<Reach>) -> bool {
        asserted.iter().any(|fact| fact.the == self.relation) || self.derived(derived)
    }

    /// Whether the trigger is among what changed derivedly.
    pub(super) fn derived(&self, derived: &BTreeSet<Reach>) -> bool {
        derived.iter().any(|reach| reach.covers(&self.relation))
    }

    /// Whether the effect is evaluated in full: no row seeds a trigger
    /// that changed derivedly, or that a premise reads directly. Nor does
    /// one seed a trigger read in one layer here and another there, as a
    /// seed binds a row into every premise that names its relation.
    pub(super) fn in_full(&self, direct: &BTreeSet<Reach>, derived: &BTreeSet<Reach>) -> bool {
        self.derived(derived)
            || direct.iter().any(|reach| reach.covers(&self.relation))
            || self
                .reads
                .windows(2)
                .any(|two| two[0].layer != two[1].layer)
    }

    /// The rows of the trigger `stimulus` asserts that seed the effect:
    /// those written into the layer its premises read it in.
    pub(super) fn rows(&self, stimulus: &Stimulus) -> Vec<Fact> {
        stimulus
            .asserted(&self.relation)
            .filter(|(written, _)| self.reads.iter().any(|read| read.reads(written)))
            .map(|(_, fact)| fact.clone())
            .collect()
    }

    /// The relations the premises read of the entity a row of the trigger is
    /// about.
    pub(super) fn beside(&self) -> BTreeSet<Relation> {
        let concepts = self.premises.iter().filter_map(|premise| match premise {
            Premise::Assert(Proposition::Concept(query)) => Some(query),
            _ => None,
        });
        concepts
            .filter(|query| {
                let this = query.terms.get("this");
                this.is_some_and(|this| self.reads.iter().any(|read| read.of == *this))
            })
            .flat_map(|query| query.predicate.with().iter())
            .filter_map(|(_, field)| match Reach::of(field.descriptor().the()) {
                Reach::Relation(the) => Some(the),
                _ => None,
            })
            .collect()
    }

    /// The rows of the trigger each premise reading it holds over `view`,
    /// in the order of `reads`.
    async fn held(
        &self,
        rule: &InductiveRule,
        view: &QueryEnv<'_>,
    ) -> Result<Vec<HashSet<Row>>, Unread> {
        let mut held = Vec::with_capacity(self.reads.len());
        for read in &self.reads {
            // Read alone, an optional read has no entity to be missing
            // for: its rows are the facts.
            let premise = match &self.premises[read.at] {
                Premise::Assert(Proposition::OptionalAttribute(query)) => {
                    Premise::from((**query).clone().into_query())
                }
                premise => premise.clone(),
            };
            let plan = Planner::with_types(vec![premise], Arc::clone(&rule.analysis().types))
                .plan(&Environment::new())
                .map_err(|error| Unread::Planning(error.to_string()))?;
            let rows: Vec<Match> = view
                .setting_aside(|| {
                    plan.clone()
                        .evaluate(Match::new().seed(), view)
                        .try_collect()
                })
                .await
                .map_err(Unread::Evaluation)?;
            held.push(rows.iter().filter_map(|row| read.row(row)).collect());
        }
        Ok(held)
    }
}

/// Why the trigger's rows before a round were not read.
enum Unread {
    /// The premise did not plan alone.
    Planning(String),
    /// Its evaluation raised an error.
    Evaluation(EvaluationError),
}

/// Evaluate an effect's body in full over `view` and emit its head for
/// every match whose trigger row the round touched: one `stimulus`
/// asserts, or, where the trigger changed derivedly, one `before`, the
/// state before the round, does not hold. The two states are read
/// together, so the second makes no read of the first wait. An error in
/// either sets the firing aside whole, as [`fire`](super::fire) does.
pub(super) async fn fire_triggered<'a>(
    rule: &InductiveRule,
    trigger: &Trigger,
    transient_head: bool,
    stimulus: &Stimulus,
    view: &QueryEnv<'a>,
    before: Option<&QueryEnv<'a>>,
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    #[cfg(test)]
    super::oracle::fired_in_full();
    let matches = triggered_matches(rule, trigger, stimulus, view, before, emits.aside).await?;
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// The matches [`fire_triggered`] writes the heads of. Why the firing was set
/// aside joins `aside`, and it finds none.
pub(super) async fn triggered_matches<'a>(
    rule: &InductiveRule,
    trigger: &Trigger,
    stimulus: &Stimulus,
    view: &QueryEnv<'a>,
    before: Option<&QueryEnv<'a>>,
    aside: &mut Vec<String>,
) -> Result<Vec<Match>, CommitError> {
    let plan =
        match Planner::with_types(trigger.premises.clone(), Arc::clone(&rule.analysis().types))
            .plan(&Environment::new())
        {
            Ok(plan) => plan,
            Err(error) => {
                aside.push(planning(rule, "its firing", error));
                return Ok(Vec::new());
            }
        };
    let matches = view.setting_aside(|| {
        plan.clone()
            .evaluate(Match::new().seed(), view)
            .try_collect::<Vec<Match>>()
    });
    let held = async {
        match before {
            Some(before) => trigger.held(rule, before).await.map(Some),
            None => Ok(None),
        }
    };
    let (matches, held) = join(matches, held).await;
    let mut matches = match matches {
        Ok(matches) => matches,
        Err(error) => {
            aside.push(evaluation(rule, "its firing in full", error)?);
            return Ok(Vec::new());
        }
    };
    let held = match held {
        Ok(held) => held,
        Err(unread) => {
            let what = "its trigger's rows before the round";
            aside.push(match unread {
                Unread::Planning(error) => planning(rule, what, error),
                Unread::Evaluation(error) => evaluation(rule, what, error)?,
            });
            return Ok(Vec::new());
        }
    };
    let mut asserted: HashMap<&Entity, Vec<(&Entity, &Value)>> = HashMap::new();
    for (layer, fact) in stimulus.asserted(&trigger.relation) {
        asserted
            .entry(&fact.of)
            .or_default()
            .push((layer, &fact.is));
    }
    let touched = |at: usize, row: &Row| {
        let (of, is, layer) = row;
        asserted
            .get(of)
            .into_iter()
            .flatten()
            .any(|(written, value)| {
                trigger.reads[at].reads_as(value, is)
                    && layer.as_ref().is_none_or(
                        |layer| matches!(layer, Value::Entity(read) if read == *written),
                    )
            })
            || held.as_ref().is_some_and(|held| !held[at].contains(row))
    };
    matches.retain(|matched| {
        trigger
            .reads
            .iter()
            .enumerate()
            .any(|(at, read)| read.row(matched).is_some_and(|row| touched(at, &row)))
    });
    Ok(matches)
}

#[cfg(test)]
mod tests;
