//! Triggers: an effect fires on the relations it is written with, whichever
//! of them completes the match, and on no other premise.
//!
//! An effect is an inductive rule written with a trigger
//! (`dialog.rule/trigger`), one relation or several: the command it reads, or
//! each relation it reads where it must hold. Its other premises are its circumstance: they
//! are read when the trigger fires it, and none of them fires it. The
//! index a commit finds a rule by, `dialog.rule/on`, names every relation
//! the rule reads, an effect's too, and a peer may have written it. So
//! its triggers are read here from the rule's body, which its identity
//! hashes, once the index has given the rule.
//!
//! Waking an effect on its triggers alone is half of it. An evaluation in
//! full finds every match that holds, and one whose trigger row is old
//! holds as well as one whose row is new. So a match is written only
//! where one of its trigger rows is one the round touched:
//!
//! - a row the round asserted, in the layer the premise reads; asserted
//!   again while it holds, it fires again;
//! - a derived row that holds now and did not before the round
//!   ([`before`], [`arrivals_undone`]). What a derived row is derived
//!   from does not say which rows moved, so the premise is read over both
//!   states and the rows compared. A concept is one record, so a field of
//!   it changing is a new row, named by the effect or not.
//!
//! What it does say is at which entities rows can have moved
//! ([`Trigger::moved`]): both states are read at those alone, so a firing
//! costs what the round changed and not what the relation holds. Where that
//! cannot be told the relation is read whole, which answers the same:
//!
//! - the round brings or takes a rule, or dates one anew;
//! - a rule on the way to the trigger reads itself, by a cycle;
//! - more than [`MOST`] entities changed or are reached, or more than
//!   [`JOINED`] through one changed fact;
//! - a fold lies beneath the trigger, in a rule another rule reads;
//! - the discovery bounds nothing
//!   ([`affected_by_premise`]), as for a rule that reads a layer it names
//!   by a variable nothing binds.
//!
//! An effect that fires on all it has to read fires, too, on what its guards
//! no longer find ([`fire_lifted`]): a fact it reads under `unless` that is
//! retracted or replaced, and any change of one it reads optionally. One that
//! names fewer relations than it reads fires on those alone.
//!
//! A retracted row of the trigger fires nothing. A retraction can fire an effect whose
//! trigger is derived, where a row comes to hold for it: of a fact a rule
//! reads under `unless`, of the largest value under `max`, or of a rule.
//!
//! A rule with no trigger has none of this to choose by: whatever it reads
//! wakes it. It writes for a match that came to hold in the round
//! ([`come_to_hold`]), and its body is read where the round moved a fact it
//! reads ([`moved_matches`]).
//!
//! A trigger is kept as a relation and not as a premise, so an effect
//! reading one relation twice fires on either.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;

use dialog_capability::Provider;
use dialog_corpus::{
    Cardinality, Change, Changes, Entity, Fact, Instruction, Relation, Select, Selector,
    Update as _, Value,
};
use dialog_query::concept::query::affected::{affected_by_premise, reads_of_premise};
use dialog_query::rule::statement::{Reach, direct_reach};
use dialog_query::selection::Standing;
use dialog_query::type_system::Type as Kind;
use dialog_query::unmade::Maker;
use dialog_query::{
    Any, Environment, EvaluationError, InductiveRule, Match, Negation, Planner, Premise,
    Proposition, Term,
};
use futures_util::future::{Either, join, select, try_join, try_join_all};
use futures_util::{StreamExt as _, TryStreamExt as _};

use super::{Emits, SOURCE, emit_matches, evaluation, planning};
use crate::placement::{channel_layer, memory_layer};
use crate::repository::branch::session::{Composite, QueryEnv};
use crate::rules::{Earlier, on_attr, source_attr};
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

    /// Whether a rule is saved or taken back among the rows, or a fact one is
    /// found by.
    pub(super) fn moves_rules(&self) -> bool {
        let moves = [source_attr(), on_attr()];
        self.rows.iter().any(|row| moves.contains(&row.fact().the))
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
                Change::Retract(is) | Change::RetractThrough(is, ..) => {
                    Instruction::Retract(fact(is))
                }
            });
        }
    }

    /// The facts asserted, each with the layer it was written into.
    fn asserted(&self) -> impl Iterator<Item = (&Entity, &Fact)> {
        self.runs()
            .flat_map(|(layer, _, rows)| rows.iter().map(move |row| (layer, row)))
            .filter_map(|(layer, row)| Some((layer, row.asserted()?)))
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
    /// The relations the effect fires on.
    relations: Vec<Relation>,
    /// The rule's premises, each that reads the trigger naming the entity
    /// and the value it reads.
    premises: Vec<Premise>,
    /// The premises reading the trigger.
    reads: Vec<Read>,
    /// The premises that can let a match hold, or change it, by what they no
    /// longer find or by what they need not find. None for an effect that
    /// does not fire on all it has to read: it fires on its trigger alone.
    guards: Vec<Guard>,
}

/// A premise under `unless`, or an optional one that is no trigger.
struct Guard {
    /// The relations it reads.
    reaches: Vec<Reach>,
    /// Whether a fact asserted can lift it: one is for an optional read, and
    /// for an `unless` that says a value, as it may replace that one. Any
    /// value meets an `unless` that says none.
    asserted: bool,
    read: Read,
}

/// One premise reading the trigger: where it is among the premises, and
/// the terms a match says its row by.
struct Read {
    at: usize,
    /// The relation it reads, or the half of a domain a collection is.
    the: Reach,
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
    /// Whether the two read one relation in different layers.
    fn parts(&self, other: &Read) -> bool {
        self.the.overlaps(&other.the) && self.layer != other.layer
    }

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

    /// `premise` with `entity` in the place of the variable this read binds
    /// the trigger's to, where it reads that one. A rule that folds, or picks
    /// one row, reads one group for an entity it is given by name, and every
    /// one for a variable, whatever that is bound to.
    fn named(&self, premise: &Premise, entity: &Entity) -> Premise {
        let mut premise = premise.clone();
        let Premise::Assert(proposition) = &mut premise else {
            return premise;
        };
        let of = Term::<Any>::Constant(Value::Entity(entity.clone()));
        match proposition {
            Proposition::Concept(query) if query.terms.get("this") == Some(&self.of) => {
                query.terms.insert("this".into(), of);
            }
            Proposition::Attribute(query) if Term::<Any>::from(query.of()) == self.of => {
                **query = query.reading(Term::from(entity.clone()), query.is().clone());
            }
            _ => {}
        }
        premise
    }

    /// The entity `matched` reads the trigger of.
    fn of(&self, matched: &Match) -> Option<Entity> {
        Entity::try_from(matched.lookup(&self.of).ok()?.content().ok()?).ok()
    }

    /// The row of the trigger `matched` holds; `None` where an optional
    /// read found none.
    fn row(&self, matched: &Match) -> Option<Row> {
        let value = |term: &Term<Any>| matched.lookup(term).ok()?.content().ok();
        Some((self.of(matched)?, value(&self.is)?, value(&self.layer)))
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

/// Which of `premises` read facts under no `unless`, by index.
fn fact_reads(premises: &[Premise]) -> impl Iterator<Item = usize> {
    let reads = premises.iter().enumerate().filter(|(_, premise)| {
        use Proposition::{Constraint, Formula};
        matches!(premise, Premise::Assert(read) if !matches!(read, Formula(_) | Constraint(_)))
    });
    reads.map(|(at, _)| at)
}

/// The premises of `rule`, each of those at `every` naming the entity and the
/// value it reads, and the reads they make of a relation that `fires`.
fn reading(
    rule: &InductiveRule,
    every: &[usize],
    fires: impl Fn(&Reach) -> bool,
) -> (Vec<Premise>, Vec<Read>) {
    let mut premises = rule.analysis().premises.clone();
    let mut reads = Vec::new();
    for &at in every {
        let Premise::Assert(premise) = &mut premises[at] else {
            continue;
        };
        let (of, is) = (format!("~of#{at}"), format!("~is#{at}"));
        let direct = direct_reach(premise);
        match premise {
            Proposition::Attribute(query) => {
                **query = query.reading(named(query.of(), of), named(query.is(), is));
                let Some(the) = direct else {
                    continue;
                };
                reads.push(Read {
                    at,
                    the,
                    of: Term::<Any>::from(query.of()),
                    is: query.is().clone(),
                    through: through(rule, None, query.is()),
                    layer: Term::<Any>::from(query.layer()),
                });
            }
            Proposition::OptionalAttribute(query) => {
                **query = query.reading(named(query.of(), of), named(query.is(), is));
                let Some(the) = direct else {
                    continue;
                };
                reads.push(Read {
                    at,
                    the,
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
                    .map(|(name, field)| (name, field, Reach::of(field.descriptor().the())))
                    .filter(|(.., reach)| fires(reach))
                    .map(|(name, field, reach)| {
                        let layer = field.descriptor().layer().map(Term::<Any>::from);
                        let declared = field.descriptor().content_type().map(Kind::from);
                        let layer = layer.unwrap_or_else(Term::blank);
                        (name.to_string(), layer, declared, reach)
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
                for (field, layer, declared, reach) in fields {
                    let is = name(&field, format!("{is}/{field}"));
                    reads.push(Read {
                        at,
                        the: reach,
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
    (premises, reads)
}

impl Trigger {
    /// The trigger of `rule`, `None` for a rule written with none, which
    /// fires on every premise.
    pub(super) fn of(rule: &InductiveRule) -> Option<Self> {
        let relations = rule.fires_on();
        if relations.is_empty() {
            return None;
        }
        let fires = |reach: &Reach| relations.iter().any(|the| reach.covers(the));
        let (premises, reads) = reading(rule, &rule.trigger_premises(), fires);
        let guards = guards(rule, &rule.trigger_premises(), fires);
        Some(Trigger {
            relations,
            premises,
            reads,
            guards,
        })
    }

    /// The trigger of `rule` as if it were written to fire on every fact it
    /// reads under no `unless`.
    pub(super) fn of_every_read(rule: &InductiveRule) -> Self {
        let every: Vec<usize> = fact_reads(&rule.analysis().premises).collect();
        let (premises, reads) = reading(rule, &every, |_| true);
        let guards = guards(rule, &every, |_| true);
        Trigger {
            relations: Vec::new(),
            premises,
            reads,
            guards,
        }
    }

    /// The reads of facts the body makes, under an `unless` or not, where
    /// each is of a relation it names and of an entity a match says.
    fn every_read(&self, rule: &InductiveRule) -> Option<Vec<&Read>> {
        let types = Arc::clone(&rule.analysis().types);
        let plan = Planner::with_types(self.premises.clone(), types).plan(&Environment::new());
        let binds = plan.ok()?.binds;
        let reads: Vec<&Read> = self
            .reads
            .iter()
            .chain(self.guards.iter().map(|it| &it.read))
            .collect();
        let named = |read: &&Read| match read.of.name() {
            Some(name) => binds.contains(name),
            None => read.of.is_constant(),
        };
        let denied = self.premises.iter().enumerate();
        let denied = denied.filter(|(_, premise)| matches!(premise, Premise::Unless(_)));
        let mut every = fact_reads(&self.premises).chain(denied.map(|(at, _)| at));
        let read = |at| reads.iter().any(|read| read.at == at);
        (every.all(read) && reads.iter().all(named)).then_some(reads)
    }

    /// Whether what a round `retracted`, `asserted`, or changed derivedly can
    /// let a match hold by a guard of the effect.
    pub(super) fn is_lifted(
        &self,
        retracted: &BTreeSet<Relation>,
        asserted: &[impl Borrow<Fact>],
        derived: &BTreeSet<Reach>,
    ) -> bool {
        self.guards
            .iter()
            .any(|guard| guard.is_lifted(retracted, asserted, derived))
    }

    /// The facts `matched` reads the trigger by, but for an entry of a
    /// collection, whose relation the match does not say.
    fn facts(&self, matched: &Match) -> Vec<Fact> {
        let mut facts = Vec::new();
        for read in &self.reads {
            if let Some((of, is, _)) = read.row(matched)
                && let Reach::Relation(the) = &read.the
            {
                let fact = Fact {
                    the: the.clone(),
                    of,
                    is,
                };
                if !facts.contains(&fact) {
                    facts.push(fact);
                }
            }
        }
        facts
    }

    /// Whether a round that asserted `asserted`, and in which `derived`
    /// changed derivedly, touched the trigger.
    pub(super) fn wakes<'a>(
        &self,
        asserted: impl IntoIterator<Item = &'a Fact>,
        derived: &BTreeSet<Reach>,
    ) -> bool {
        let mut asserted = asserted.into_iter();
        asserted.any(|fact| self.relations.contains(&fact.the)) || self.derived(derived)
    }

    /// Whether `reach` holds a relation the effect fires on.
    fn is_of(&self, reach: &Reach) -> bool {
        self.relations.iter().any(|the| reach.covers(the))
    }

    /// Whether the trigger is among what changed derivedly.
    pub(super) fn derived(&self, derived: &BTreeSet<Reach>) -> bool {
        derived.iter().any(|reach| self.is_of(reach))
    }

    /// Whether a rule that retracts what is `retracted` and asserts what is
    /// `asserted`, by which what is `derived` changes, can lift a guard of the
    /// effect: [`is_lifted`](Self::is_lifted), of what a rule may write.
    pub(super) fn may_lift(
        &self,
        retracted: &BTreeSet<Reach>,
        asserted: &BTreeSet<Reach>,
        derived: &BTreeSet<Reach>,
    ) -> bool {
        self.guards.iter().any(|guard| {
            let holds = |moved: &BTreeSet<Reach>| {
                let mut reads = guard.reaches.iter();
                reads.any(|read| moved.iter().any(|reach| read.overlaps(reach)))
            };
            holds(retracted) || guard.asserted && holds(asserted) || holds(derived)
        })
    }

    /// Whether a change of what `read` reaches can fire the effect: it is of
    /// the trigger, or a guard reads it.
    pub(super) fn minds(&self, read: &Reach) -> bool {
        let mut guarded = self.guards.iter().flat_map(|guard| &guard.reaches);
        self.is_of(read) || guarded.any(|guarded| guarded.overlaps(read))
    }

    /// Whether the effect is evaluated in full: no row seeds a trigger
    /// that changed derivedly, or that a premise reads directly. Nor does
    /// one seed a trigger read in one layer here and another there, as a
    /// seed binds a row into every premise that names its relation.
    pub(super) fn in_full(&self, direct: &BTreeSet<Reach>, derived: &BTreeSet<Reach>) -> bool {
        self.derived(derived)
            || direct.iter().any(|reach| self.is_of(reach))
            || self
                .reads
                .iter()
                .enumerate()
                .any(|(at, read)| self.reads[at..].iter().any(|other| read.parts(other)))
    }

    /// The rows of the trigger `stimulus` asserts that seed the effect:
    /// those written into the layer its premises read it in.
    pub(super) fn rows(&self, stimulus: &Stimulus) -> Vec<Fact> {
        stimulus
            .asserted()
            .filter(|(written, fact)| {
                let mut reads = self.reads.iter();
                reads.any(|read| read.the.covers(&fact.the) && read.reads(written))
            })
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

    /// The relations `rule` replaces the value of at the entity a row of the
    /// trigger is about.
    pub(super) fn replaces(&self, rule: &InductiveRule) -> BTreeSet<Relation> {
        let writes = rule.writes().assert.iter();
        let replaced = writes.filter(|write| {
            let of = write.of.name();
            write.attribute.cardinality() == Cardinality::One
                && of.is_some()
                && self.reads.iter().any(|read| read.of.name() == of)
        });
        replaced
            .filter_map(|write| write.the().attribute())
            .collect()
    }

    /// The cells `rule` is taken to read of the entities that wake it, among
    /// `rows`, all that arrived: what its premises read there, and where the
    /// trigger is derived what it replaces there too. No row says then which
    /// entity that is, so it is taken to be each that a row is about, but for
    /// the rows of a relation another premise reads. Such a row's own cell is
    /// read again.
    ///
    /// Each entity is paired with what the rule names alone, never with the
    /// relations of the other rows: a peer chooses how many those are.
    pub(super) fn cells(
        &self,
        rule: &InductiveRule,
        rows: &[Fact],
        stimulus: &Stimulus,
        derived: &BTreeSet<Reach>,
    ) -> HashSet<(Relation, Entity)> {
        let mut around = self.beside();
        let mut cells = HashSet::new();
        let woken: BTreeSet<Entity> = match self.derived(derived) {
            true => {
                let moved = rows.iter().filter(|row| !around.contains(&row.the));
                let moved: Vec<&Fact> = moved.collect();
                cells.extend(moved.iter().map(|row| (row.the.clone(), row.of.clone())));
                around.extend(self.replaces(rule));
                moved.into_iter().map(|row| row.of.clone()).collect()
            }
            false => self.rows(stimulus).into_iter().map(|row| row.of).collect(),
        };
        for of in woken {
            cells.extend(around.iter().map(|the| (the.clone(), of.clone())));
        }
        cells
    }

    /// Every variable the body binds.
    #[cfg(test)]
    fn names(&self, rule: &InductiveRule) -> Vec<String> {
        Planner::with_types(self.premises.clone(), Arc::clone(&rule.analysis().types))
            .plan(&Environment::new())
            .map(|plan| plan.binds.iter().map(str::to_string).collect())
            .unwrap_or_default()
    }

    /// The relation a read of the body begins with: what the effect fires on
    /// has moved, or it would not be read. None where that is no one relation.
    fn begins(&self) -> Option<&Relation> {
        self.reads.iter().find_map(|read| match &read.the {
            Reach::Relation(the) => Some(the),
            Reach::Domain { .. } => None,
        })
    }

    /// The premise `read` is of, alone. An optional read has no entity to be
    /// missing for then: its rows are the facts.
    fn alone(&self, read: &Read) -> Premise {
        let (Premise::Assert(proposition) | Premise::Unless(Negation(proposition))) =
            &self.premises[read.at];
        match proposition {
            Proposition::OptionalAttribute(query) => Premise::from((**query).clone().into_query()),
            proposition => Premise::Assert(proposition.clone()),
        }
    }

    /// The rows of the trigger each premise reading it holds over `view`,
    /// in the order of `reads`: every one, or those `within` the entities
    /// the premise can have moved at.
    async fn held(
        &self,
        rule: &InductiveRule,
        view: &QueryEnv<'_>,
        within: Option<&Moved>,
    ) -> Result<Vec<HashSet<Row>>, Unread> {
        let mut held = Vec::with_capacity(self.reads.len());
        for read in &self.reads {
            let premises = vec![self.alone(read)];
            let seeds = within.map(|moved| (read, &moved.0[&read.at]));
            let rows = matches_at(rule, self.begins(), premises, seeds, view).await?;
            held.push(rows.iter().filter_map(|row| read.row(row)).collect());
        }
        Ok(held)
    }

    /// The matches of the whole body over `view`: every one, or those whose
    /// trigger row is `within` the entities a premise reading it can have
    /// moved at. One that two premises find is answered once.
    async fn matches(
        &self,
        rule: &InductiveRule,
        view: &QueryEnv<'_>,
        within: Option<&Moved>,
    ) -> Result<Vec<Match>, Unread> {
        let Some(moved) = within else {
            return matches_at(rule, self.begins(), self.premises.clone(), None, view).await;
        };
        let mut matches = Vec::new();
        let mut found: Vec<(&Read, &BTreeSet<Entity>)> = Vec::new();
        for read in &self.reads {
            if found.iter().any(|(before, _)| before.at == read.at) {
                continue;
            }
            let at = &moved.0[&read.at];
            let mut rows = matches_at(
                rule,
                self.begins(),
                self.premises.clone(),
                Some((read, at)),
                view,
            )
            .await?;
            rows.retain(|row| {
                !found
                    .iter()
                    .any(|(before, at)| before.of(row).is_some_and(|of| at.contains(&of)))
            });
            matches.extend(rows);
            found.push((read, at));
        }
        Ok(matches)
    }

    /// The entities each premise reading the trigger can have moved at,
    /// going from `before` to `view` by `stimulus`; `None` where that cannot
    /// be told, or is told of too many, and the relation is read whole.
    ///
    /// It asks for nothing but what the firing reads at those entities: the
    /// rules the premise reaches, and, for a rule that reads other entities
    /// than its own, the cells the changed facts are of and what they join.
    async fn moved<'r>(
        &self,
        reads: impl Iterator<Item = &'r Read>,
        stimulus: &Stimulus,
        view: &QueryEnv<'_>,
        before: &QueryEnv<'_>,
    ) -> Result<Option<Moved>, EvaluationError> {
        // A rule that came or went, or that stood at another place among
        // the rules, moves rows no fact names.
        if before.earlier().is_some() {
            return Ok(None);
        }
        if stimulus
            .rows
            .iter()
            .any(|row| row.fact().the.to_string().starts_with("dialog."))
        {
            return Ok(None);
        }
        let mut moved = BTreeMap::new();
        for read in reads {
            if moved.contains_key(&read.at) {
                continue;
            }
            let premise = self.alone(read);
            let reads = reads_of_premise(&premise, view).await?;
            if !reads.is_by_entity() {
                return Ok(None);
            }
            let (mut asserted, mut retracted) = (Vec::new(), Vec::new());
            for row in &stimulus.rows {
                let (facts, fact) = match row {
                    Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _) => {
                        (&mut asserted, fact)
                    }
                    Instruction::Retract(fact) => (&mut retracted, fact),
                };
                if reads.includes(&fact.the) {
                    facts.push(fact.clone());
                }
            }
            let changed: BTreeSet<_> = asserted.iter().chain(&retracted).map(|f| &f.of).collect();
            if changed.len() > MOST {
                return Ok(None);
            }
            // A write says nothing of the value it replaces, and one claim
            // of a cell moving can change which of the others is read. The
            // entity's own rows are read again whatever its cells held; a
            // row of another is found through what they held.
            if reads.joins() {
                let cells: BTreeSet<(Entity, Relation)> = asserted
                    .iter()
                    .chain(&retracted)
                    .map(|fact| (fact.of.clone(), fact.the.clone()))
                    .collect();
                let cells: Vec<_> = cells.into_iter().collect();
                let (now, then) = try_join(claims(view, &cells), claims(before, &cells)).await?;
                asserted.extend(now);
                retracted.extend(then);
            }
            // Who links to a document takes a lookup for each that may. They
            // are asked for ahead of one another, so somebody has to drive
            // them: both states share what they ask for ahead.
            let reached =
                affected_by_premise(&premise, &asserted, &retracted, JOINED, view, || {
                    Some(before)
                });
            let at = view.drive(reached).await?;
            match at {
                Some(at) if at.len() <= MOST => moved.insert(read.at, at),
                _ => return Ok(None),
            };
        }
        Ok(Some(Moved(moved)))
    }
}

impl Guard {
    /// As [`Trigger::is_lifted`], for this one.
    fn is_lifted(
        &self,
        retracted: &BTreeSet<Relation>,
        asserted: &[impl Borrow<Fact>],
        derived: &BTreeSet<Reach>,
    ) -> bool {
        self.reaches.iter().any(|read| {
            retracted.iter().any(|the| read.covers(the))
                || self.asserted && asserted.iter().any(|fact| read.covers(&fact.borrow().the))
                || derived.iter().any(|reach| read.overlaps(reach))
        })
    }
}

/// The guards of `rule`, an effect that fires on what `fires` says, read by
/// the premises at `triggers`: none where it
/// has to read another relation too, or a row sent to it, which is gone when
/// a guard is lifted later.
fn guards(rule: &InductiveRule, triggers: &[usize], fires: impl Fn(&Reach) -> bool) -> Vec<Guard> {
    let reaches = |proposition: &Proposition| -> Vec<Reach> {
        match proposition {
            Proposition::Concept(query) => {
                let fields = query.predicate.with().iter();
                fields
                    .map(|(_, field)| Reach::of(field.descriptor().the()))
                    .collect()
            }
            read => direct_reach(read).into_iter().collect(),
        }
    };
    let mut guards = Vec::new();
    for (at, premise) in rule.analysis().premises.iter().enumerate() {
        let (proposition, negated) = match premise {
            Premise::Assert(proposition) => (proposition, false),
            Premise::Unless(Negation(proposition)) => (proposition, true),
        };
        let reaches = reaches(proposition);
        if reaches.is_empty() {
            continue;
        }
        let optional = matches!(proposition, Proposition::OptionalAttribute(_));
        if !negated && !optional {
            if !reaches.iter().all(&fires) {
                return Vec::new();
            }
            continue;
        }
        // The read a retraction of a whole cell makes is the engine's.
        let own = |term: &Term<Any>| term.name().is_some_and(|name| name.contains('#'));
        let (of, is) = match proposition {
            Proposition::Attribute(query) => (Term::<Any>::from(query.of()), query.is().clone()),
            Proposition::OptionalAttribute(query) => {
                (Term::<Any>::from(query.of()), query.is().clone())
            }
            Proposition::Concept(query) => {
                let this = query.terms.get("this").cloned();
                // A record says a value where any of its fields does, and one
                // is not told from the other here.
                (
                    this.unwrap_or_else(Term::blank),
                    Term::Constant(true.into()),
                )
            }
            _ => continue,
        };
        if triggers.contains(&at) || !negated && own(&is) {
            continue;
        }
        let said = is.is_constant() || is.name().is_some();
        guards.push(Guard {
            asserted: optional || said,
            read: Read {
                at,
                the: reaches[0].clone(),
                of,
                is,
                layer: Term::blank(),
                through: Vec::new(),
            },
            reaches,
        });
    }
    guards
}

/// Evaluate an effect's body where what the round took, or replaced, can have
/// lifted a guard of it, and emit its head for every match that holds there.
///
/// It is read at the entities the guard can have moved at, where the guard is
/// said of an entity the rest of the body binds, and whole where it is not.
pub(super) async fn fire_lifted<'a>(
    rule: &InductiveRule,
    trigger: &Trigger,
    transient_head: bool,
    stimulus: &Stimulus,
    (retracted, derived): (&BTreeSet<Relation>, &BTreeSet<Reach>),
    (view, before): (&QueryEnv<'a>, &QueryEnv<'a>),
    emits: &mut Emits<'_>,
) -> Result<(), CommitError> {
    let asserted: Vec<Fact> = stimulus.asserted().map(|(_, fact)| fact.clone()).collect();
    let lifted = trigger.guards.iter();
    let lifted = lifted.filter(|guard| guard.is_lifted(retracted, &asserted, derived));
    let reads: Vec<&Read> = lifted.map(|guard| &guard.read).collect();
    let binds = Planner::with_types(trigger.premises.clone(), Arc::clone(&rule.analysis().types))
        .plan(&Environment::new())
        .map(|plan| plan.binds)
        .unwrap_or_default();
    let named = |read: &&Read| match read.of.name() {
        Some(name) => binds.contains(name),
        None => read.of.is_constant(),
    };
    let moved = match reads.iter().all(named) {
        true => match trigger
            .moved(reads.iter().copied(), stimulus, view, before)
            .await
        {
            Ok(moved) => moved,
            Err(error) => {
                evaluation(rule, "what its guards moved with", error)?;
                None
            }
        },
        false => None,
    };
    let found = match &moved {
        None => {
            #[cfg(test)]
            super::oracle::fired_in_full();
            matches_at(rule, trigger.begins(), trigger.premises.clone(), None, view).await
        }
        Some(moved) => matches_moved(rule, trigger, reads, moved, view).await,
    };
    let matches = match found {
        Ok(matches) => matches,
        Err(unread) => {
            let what = "its firing where a guard was lifted";
            emits.aside.push(match unread {
                Unread::Planning(error) => planning(rule, what, error),
                Unread::Evaluation(error) => evaluation(rule, what, error)?,
            });
            return Ok(());
        }
    };
    if matches.is_empty() {
        return Ok(());
    }
    emit_matches(rule, transient_head, matches, view, emits).await
}

/// How many entities changed, and how many they reach, a derived trigger is
/// read at one by one. Past it the relation is read whole.
const MOST: usize = 256;

/// How many entities one changed fact may reach through what others hold.
/// They are found by a scan, which the whole read then comes after: it is cut
/// short before it costs more than it can save.
const JOINED: usize = 64;

/// The entities each premise reading the trigger can have moved at, by its
/// place among the premises.
struct Moved(BTreeMap<usize, BTreeSet<Entity>>);

/// The cells `rule` replaces the value of where it fires at the entities it
/// `moved` at: those its head names by the trigger's own entity.
fn replaced(rule: &InductiveRule, trigger: &Trigger, moved: &Moved) -> Vec<(Entity, Relation)> {
    let mut cells = BTreeSet::new();
    for write in &rule.writes().assert {
        let Some(the) = write.the().attribute() else {
            continue;
        };
        if write.attribute.cardinality() != Cardinality::One || write.of.name().is_none() {
            continue;
        }
        for read in &trigger.reads {
            if read.of.name() == write.of.name() {
                let of = moved.0[&read.at].iter();
                cells.extend(of.map(|of| (of.clone(), the.clone())));
            }
        }
    }
    cells.into_iter().collect()
}

/// Every claim `view` holds of `cells`, asked for together.
async fn claims(
    view: &QueryEnv<'_>,
    cells: &[(Entity, Relation)],
) -> Result<Vec<Fact>, EvaluationError> {
    // A layer that does not read is said by its own variant, for which the
    // effect waits.
    let read = cells.iter().map(async |(of, the)| {
        let selector = Selector::new().the(the.clone()).of(of.clone());
        let rows = Provider::<Select<'_>>::execute(view, selector)
            .await
            .map_err(EvaluationError::from)?;
        rows.map(|row| row.and_then(|row| row.to_owned()))
            .try_collect::<Vec<Fact>>()
            .await
            .map_err(EvaluationError::from)
    });
    Ok(try_join_all(read).await?.concat())
}

/// The matches of `premises`, under the types of `rule`, over `view`: every
/// one, or those that read a trigger row of `read` at one of the entities
/// beside it, all asked for together. Where nothing else says which premise to
/// read first, it is one that reads `begins`.
async fn matches_at(
    rule: &InductiveRule,
    begins: Option<&Relation>,
    premises: Vec<Premise>,
    within: Option<(&Read, &BTreeSet<Entity>)>,
    view: &QueryEnv<'_>,
) -> Result<Vec<Match>, Unread> {
    let mut scope = Environment::new();
    let mut asked = Vec::new();
    match within {
        None => asked.push((None, Match::new())),
        Some((read, entities)) => {
            if let Some(name) = read.of.name() {
                scope.add(name);
            }
            for entity in entities {
                let mut seed = Match::new();
                let of = Value::Entity(entity.clone());
                match read.of.as_constant() {
                    Some(constant) if *constant != of => continue,
                    Some(_) => {}
                    None if seed.bind(&read.of, of).is_err() => continue,
                    None => {}
                }
                asked.push((Some((read, entity)), seed));
            }
        }
    }
    let mut plans = Vec::with_capacity(asked.len());
    for (within, seed) in asked {
        let types = &rule.analysis().types;
        let body = || match within {
            Some((read, entity)) => {
                let premises = premises.iter().map(|premise| read.named(premise, entity));
                premises.collect()
            }
            None => premises.clone(),
        };
        let mut planner = Planner::with_types(body(), Arc::clone(types));
        if let Some(the) = begins {
            planner = planner.beginning_with(the.clone());
        }
        let plan = planner
            .plan(&scope)
            .map_err(|error| Unread::Planning(error.to_string()))?;
        // As the whole rule's plan does ([`InductiveRule::plan`]).
        let plan = plan.as_planned();
        let maker = || Maker::new([rule.this()], body(), Arc::clone(types));
        let plan = plan.made_by(|| match within.and_then(|(read, _)| read.of.name()) {
            Some(name) => maker().about(name),
            None => maker(),
        });
        plans.push((plan, seed));
    }
    if plans.is_empty() {
        return Ok(Vec::new());
    }
    #[cfg(test)]
    super::oracle::read_bodies(plans.len());
    let found = view
        .setting_aside(|| {
            let rows = plans
                .iter()
                .map(|(plan, seed)| view.collect(plan.clone().evaluate(seed.clone().seed(), view)));
            try_join_all(rows.collect::<Vec<_>>())
        })
        .await
        .map_err(Unread::Evaluation)?;
    let found: Vec<Vec<Match>> = found;
    Ok(found.into_iter().flatten().collect())
}

/// The matches of the whole body of `rule` over `view` that read one of
/// `reads` at an entity it can have `moved` at, all asked for together.
///
/// The body is read once for the reads of one variable, however many there
/// are: a rule of a thousand premises about `?x` is not read a thousand times.
async fn matches_moved(
    rule: &InductiveRule,
    trigger: &Trigger,
    reads: Vec<&Read>,
    moved: &Moved,
    view: &QueryEnv<'_>,
) -> Result<Vec<Match>, Unread> {
    let mut about: Vec<(&Read, BTreeSet<Entity>)> = Vec::new();
    for read in reads {
        let at = &moved.0[&read.at];
        match about.iter_mut().find(|(other, _)| other.of == read.of) {
            Some((_, entities)) => entities.extend(at.iter().cloned()),
            None => about.push((read, at.clone())),
        }
    }
    about.retain(|(_, entities)| !entities.is_empty());
    let found = about.iter().map(|(read, entities)| {
        let within = Some((*read, entities));
        matches_at(
            rule,
            trigger.begins(),
            trigger.premises.clone(),
            within,
            view,
        )
    });
    Ok(try_join_all(found).await?.concat())
}

/// Why the trigger's rows before a round were not read.
enum Unread {
    /// The premise did not plan alone.
    Planning(String),
    /// Its evaluation raised an error.
    Evaluation(EvaluationError),
}

/// What a match binds of the variables an effect names, by their names.
pub(super) type Bound = Vec<(String, Value)>;

/// The values `matched` has for each variable but those named by the engine,
/// for a blank a trigger reads (`~is#0`), for a row of a query (`~is`) or for
/// the cell a retraction reads (`app.x/y#0`): none is said in the effect.
pub(super) fn bound(matched: &Match) -> Bound {
    let variables = matched.environment();
    let mut bound: Vec<_> = variables
        .iter()
        .filter(|name| is_said(name))
        .filter_map(|name| Some((name.to_string(), matched.value_of(name)?.clone())))
        .collect();
    bound.sort_by(|one, other| one.0.cmp(&other.0));
    bound
}

/// Whether an effect names the variable `name` itself. A variable of a stored
/// rule is `#0`, and one of a rule being installed may be `~0`.
fn is_said(name: &str) -> bool {
    name.starts_with('#') || !(name.contains('#') || matches!(name, "~of" | "~is"))
}

/// The matches an effect acted on in a commit.
pub(super) struct Acted {
    pub(super) rule: InductiveRule,
    pub(super) trigger: Trigger,
    pub(super) matches: Vec<Match>,
}

/// What of an effect's matches holds once the commit has settled.
pub(super) enum Holding {
    /// None it acted on.
    Nothing,
    /// These it acted on, and the facts the first of them fires on.
    Matches(HashSet<Bound>, Vec<Fact>),
    /// It could not be read, for a reason of the rule's or its data.
    Unread(String),
}

/// The matches of `acted` that hold in `view`, the state the commit leaves,
/// with each of the effect's variables at the value it had.
///
/// The body is read at the entities the matches read the trigger at, and
/// nowhere else, so an effect woken by one fact costs what it cost to fire.
pub(super) async fn still_holds(
    acted: &Acted,
    view: &QueryEnv<'_>,
) -> Result<Holding, CommitError> {
    let Acted {
        rule,
        trigger,
        matches,
    } = acted;
    // Any one read whose entity the effect names says where to look: under a
    // blank, the same match may hold by another entity. An effect that names
    // none, or acted at too many to ask for one by one, is read whole.
    let named = |read: &&Read| read.of.is_constant() || read.of.name().is_some_and(is_said);
    let at = trigger.reads.iter().filter(named).find_map(|read| {
        let mut of = BTreeSet::new();
        for matched in matches {
            of.insert(read.of(matched)?);
            if of.len() > MOST {
                return None;
            }
        }
        Some((read, of))
    });
    let within = at.as_ref().map(|(read, of)| (*read, of));
    let now = match matches_at(
        rule,
        trigger.begins(),
        trigger.premises.clone(),
        within,
        view,
    )
    .await
    {
        Ok(now) => now,
        Err(Unread::Planning(error)) => {
            return Ok(Holding::Unread(planning(rule, SETTLED, error)));
        }
        Err(Unread::Evaluation(error)) => {
            return Ok(Holding::Unread(evaluation(rule, SETTLED, error)?));
        }
    };
    if now.is_empty() {
        return Ok(Holding::Nothing);
    }
    // Said by the match read now: it names what the effect reads as a blank.
    let acted: HashSet<_> = matches.iter().map(bound).collect();
    let holds = |matched: &&Match| acted.contains(&bound(matched));
    let mut held = now.iter().filter(holds).peekable();
    Ok(match held.peek().copied() {
        Some(first) => Holding::Matches(held.map(bound).collect(), trigger.facts(first)),
        None => Holding::Nothing,
    })
}

/// What reading an effect's matches again is, in a reason.
const SETTLED: &str = "the state its commit left";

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
    let matches = triggered_matches(
        rule,
        trigger,
        transient_head,
        stimulus,
        view,
        before,
        emits.aside,
    )
    .await?;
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
    transient_head: bool,
    stimulus: &Stimulus,
    view: &QueryEnv<'a>,
    before: Option<&QueryEnv<'a>>,
    aside: &mut Vec<String>,
) -> Result<Vec<Match>, CommitError> {
    // Where the round can have moved the trigger's rows, both states are
    // read there alone. Finding it raises nothing of the rule's own that
    // reading the relation whole would not say.
    let moved = match before {
        Some(before) => match trigger
            .moved(trigger.reads.iter(), stimulus, view, before)
            .await
        {
            Ok(moved) => moved,
            Err(error) => {
                evaluation(rule, "what its trigger's rows moved with", error)?;
                None
            }
        },
        None => None,
    };
    #[cfg(test)]
    if moved.is_none() {
        super::oracle::fired_in_full();
    }
    let within = moved.as_ref();
    // The commit asks for the value a match replaces once the effect has
    // fired. The relation read whole often held it. Read at a few entities
    // it does not, so the cells are asked for beside, and nothing waits for
    // them: an answer late, or an error, is the commit's to meet.
    let cells = match within {
        Some(moved) if !transient_head => replaced(rule, trigger, moved),
        _ => Vec::new(),
    };
    let found = pin!(touched_matches(
        rule, trigger, stimulus, view, before, within
    ));
    let beside = pin!(claims(view, &cells));
    let found = match select(found, beside).await {
        Either::Left((found, _)) => found,
        Either::Right((_, found)) => found.await,
    };
    let matches = match found {
        Ok(matches) => matches,
        Err((what, unread)) => {
            aside.push(match unread {
                Unread::Planning(error) => planning(rule, what, error),
                Unread::Evaluation(error) => evaluation(rule, what, error)?,
            });
            return Ok(Vec::new());
        }
    };
    #[cfg(test)]
    if within.is_some() {
        let read = super::oracle::rows_read();
        let view = &view.isolated();
        let whole = touched_matches(rule, trigger, stimulus, view, before, None).await;
        super::oracle::forget_rows(super::oracle::rows_read() - read);
        if let Ok(whole) = whole {
            let names = trigger.names(rule);
            let sorted = |matches: &[Match]| {
                let bound = matches.iter().map(|matched| {
                    let of = |name: &String| format!("{name}: {:?}", matched.value_of(name));
                    names.iter().map(of).collect::<Vec<_>>()
                });
                let mut bound: Vec<_> = bound.collect();
                bound.sort();
                bound
            };
            assert_eq!(
                sorted(&matches),
                sorted(&whole),
                "read where it moved, a trigger must fire as read whole"
            );
        }
    }
    Ok(matches)
}

/// The matches of the body over `view` whose trigger row the round touched,
/// `within` where the trigger can have moved or over everything it holds.
/// An error says which of the reads raised it.
async fn touched_matches(
    rule: &InductiveRule,
    trigger: &Trigger,
    stimulus: &Stimulus,
    view: &QueryEnv<'_>,
    before: Option<&QueryEnv<'_>>,
    within: Option<&Moved>,
) -> Result<Vec<Match>, (&'static str, Unread)> {
    let held = async {
        match before {
            Some(before) => trigger.held(rule, before, within).await.map(Some),
            None => Ok(None),
        }
    };
    let (matches, held) = join(trigger.matches(rule, view, within), held).await;
    let mut matches = matches.map_err(|unread| ("its firing in full", unread))?;
    let held = held.map_err(|unread| ("its trigger's rows before the round", unread))?;
    let mut asserted: HashMap<&Entity, Vec<(&Entity, &Fact)>> = HashMap::new();
    for (layer, fact) in stimulus.asserted() {
        if trigger.relations.contains(&fact.the) {
            asserted.entry(&fact.of).or_default().push((layer, fact));
        }
    }
    let touched = |at: usize, row: &Row| {
        let (of, is, layer) = row;
        asserted
            .get(of)
            .into_iter()
            .flatten()
            .any(|(written, fact)| {
                let read = &trigger.reads[at];
                read.the.covers(&fact.the)
                    && read.reads_as(&fact.is, is)
                    && layer.as_ref().is_none_or(
                        |layer| matches!(layer, Value::Entity(read) if read == *written),
                    )
            })
            || held.as_ref().is_some_and(|held| {
                // A row of an entity the premise cannot have moved at was
                // not looked for before the round: it stands as it stood.
                let looked = |moved: &Moved| moved.0[&trigger.reads[at].at].contains(of);
                within.is_none_or(looked) && !held[at].contains(row)
            })
    };
    let fired = |matched: &Match| {
        let mut reads = trigger.reads.iter().enumerate();
        reads.any(|(at, read)| read.row(matched).is_some_and(|row| touched(at, &row)))
    };
    matches.retain(fired);
    view.settle_left_out_of(rule, fired).await;
    Ok(matches)
}

/// The matches of `rule`, which has no trigger, that `stimulus` can have let
/// hold or changed, going from `before` to `view`: those that read a fact, or
/// find none, at an entity it moved. `None` where that cannot be told, and the
/// body is to be read whole. Why the firing was set aside joins `aside`, and it
/// finds none.
pub(super) async fn moved_matches(
    rule: &InductiveRule,
    stimulus: &Stimulus,
    view: &QueryEnv<'_>,
    before: &QueryEnv<'_>,
    aside: &mut Vec<String>,
) -> Result<Option<Vec<Match>>, CommitError> {
    let trigger = Trigger::of_every_read(rule);
    let Some(reads) = trigger.every_read(rule) else {
        return Ok(None);
    };
    let moved = trigger.moved(reads.iter().copied(), stimulus, view, before);
    let moved = match moved.await {
        Ok(Some(moved)) => moved,
        Ok(None) => return Ok(None),
        Err(error) => {
            evaluation(rule, "what its facts moved with", error)?;
            return Ok(None);
        }
    };
    match matches_moved(rule, &trigger, reads, &moved, view).await {
        Ok(found) => Ok(Some(found)),
        Err(unread) => {
            let what = "its firing where a fact moved";
            aside.push(match unread {
                Unread::Planning(error) => planning(rule, what, error),
                Unread::Evaluation(error) => evaluation(rule, what, error)?,
            });
            Ok(Some(Vec::new()))
        }
    }
}

/// Those of `matches` that `before` does not hold with the same values; or why
/// the firing is set aside, where that state does not read.
pub(super) async fn come_to_hold(
    rule: &InductiveRule,
    matches: Vec<Match>,
    before: &QueryEnv<'_>,
) -> Result<Result<Vec<Match>, String>, CommitError> {
    let mut found = Acted {
        rule: rule.clone(),
        trigger: Trigger::of_every_read(rule),
        matches,
    };
    match still_holds(&found, before).await? {
        Holding::Nothing => {}
        Holding::Matches(held, _) => {
            let new = |matched: &Match| !held.contains(&bound(matched));
            found.matches.retain(new);
        }
        Holding::Unread(reason) => return Ok(Err(reason)),
    }
    Ok(Ok(found.matches))
}

#[cfg(test)]
mod tests;
