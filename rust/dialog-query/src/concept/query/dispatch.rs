//! Finding the rules that can derive a relation for one entity without
//! evaluating the ones that cannot.
//!
//! Many rules often conclude one relation, each for entities of its own
//! kind: a rule about orders, one about invoices, one a word of a
//! notation. Each says which entities it is about by a premise of the
//! shape `(the rule's entity, a fixed attribute, a constant)`, its
//! *guard*. A read of the relation with its entity bound evaluated every
//! one of those rules, though all but a few fail at their guard.
//!
//! [`Guards`] is an index of the rules deriving one relation by guard,
//! built once for a rule set. A read with its entity bound reads each
//! guard attribute of the entity once, and evaluates the rules whose
//! constant is among the values read, and the rules with no guard. A read
//! with its entity free evaluates every rule, as it did.
//!
//! # Why no answer changes
//!
//! A rule is left out only where its guard premise yields no row for the
//! entity, and a rule whose body holds a premise yielding no row derives
//! nothing. That the guard yields no row is decided by the scan the
//! premise itself would make:
//!
//! - A guard is a positive attribute premise naming its relation, read of
//!   the head's entity, with a constant value that is no number. Evaluated
//!   with the entity bound it scans the facts written under the relation
//!   for that entity in the layer it reads, and keeps the ones holding the
//!   constant (a read under cardinality one elects among the same facts
//!   first). The index reads those facts by the same selector, in the
//!   same layer, with the value free and nothing elected: every fact the
//!   premise could yield is among them.
//! - A number is no guard: a typed read takes one number for another (a
//!   natural for an integer, a peer's 64-bit float for a `float:32`), so
//!   two numbers that are not equal can be one to a premise. Any other
//!   value is read as it is or not at all, so a fact holds the constant
//!   where it equals it.
//! - A relation some rule derives is no relation of written facts alone:
//!   where the environment says a rule may derive the guard's relation
//!   ([`DerivesRelation`]), every rule guarded by it is evaluated.
//! - A premise naming its layer by a variable other than the one a rule
//!   rewritten within a layer binds first is no guard, nor is one under
//!   `unless`, an optional one, or one of a rule that folds.
//!
//! The rules are indexed as they are evaluated: a read `:in` a layer
//! indexes the rules rewritten within it, whose guards read that layer.

use std::collections::{HashMap, HashSet};
#[cfg(test)]
use std::env;

use dialog_capability::Provider;
use futures_util::TryStreamExt;

use crate::attribute::Relation;
use crate::attribute::query::all::AttributeQueryAll;
use crate::constraint::Constraint;
use crate::corpus::{CorpusRelation, Entity, Value};
use crate::error::EvaluationError;
use crate::parameters::Parameters;
use crate::pattern::Pattern;
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::rule::deductive::DeductiveRule;
use crate::rule::deductive::within::LAYER;
use crate::rule::statement::Reach;
use crate::selection::Match;
use crate::source::DerivesRelation;
use crate::term::Term;
use crate::types::Any;

/// The fewest rules one guard read must choose among for the rules to be
/// indexed by it. Below it the rules are evaluated as they were: the read
/// of the guard attribute costs what one rule's own guard costs, so it is
/// repaid only when it spares more than one.
const WORTHWHILE: usize = 3;

/// [`WORTHWHILE`], or under test what `DIALOG_DISPATCH_WORTHWHILE` says
/// in its place: run with it set to `1`, every test of this crate that
/// reads a relation through a guarded rule dispatches by the guard, and
/// is checked to leave out no rule that derives something.
fn worthwhile() -> usize {
    #[cfg(test)]
    if let Some(fewest) = env::var("DIALOG_DISPATCH_WORTHWHILE")
        .ok()
        .and_then(|fewest| fewest.parse().ok())
    {
        return fewest;
    }
    WORTHWHILE
}

/// The variable a guard read binds each value under. No rule can spell
/// it: a variable's name begins with a letter.
const VALUE: &str = "~guard";

/// One read of a guard attribute: the relation, and the layer its guards
/// read it in (a blank for guards naming none).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Read {
    the: CorpusRelation,
    layer: Term<Entity>,
}

/// The guard of one rule: what it reads and the constant it asks for.
#[derive(Debug)]
struct Guard {
    read: Read,
    constant: Value,
}

/// The rules deriving one relation, by guard (see the module).
///
/// A rule is named by its place among the rules a plan holds a
/// conjunction for ([`ConceptRules::planned`](super::ConceptRules)).
#[derive(Debug)]
pub(crate) struct Guards {
    /// Each guard read with the rules guarded by it, by constant, each
    /// list ascending.
    reads: Vec<(Read, HashMap<Value, Vec<usize>>)>,
    /// The rules evaluated for every entity, ascending: those with no
    /// guard, and those whose guard too few rules share.
    open: Vec<usize>,
    /// Where each rule lies among the installed rules of its rule set.
    installed: Vec<usize>,
}

/// What a read learned of the guard reads so far, kept for its other
/// input rows: whether some rule may derive each read's relation.
#[derive(Debug, Default)]
pub(crate) struct Derived(Vec<Option<bool>>);

impl Guards {
    /// The index of `planned`, the rules a plan holds a conjunction for
    /// in the plan's order, each with where it lies among the installed
    /// rules; `None` where no guard is shared by enough of them to
    /// dispatch by.
    pub(crate) fn of<'r>(
        planned: impl Iterator<Item = (usize, &'r DeductiveRule)>,
    ) -> Option<Self> {
        let mut reads: Vec<(Read, HashMap<Value, Vec<usize>>)> = Vec::new();
        let mut open = Vec::new();
        let mut installed = Vec::new();
        for (index, (place, rule)) in planned.enumerate() {
            installed.push(place);
            let Some(guard) = guard_of(rule) else {
                open.push(index);
                continue;
            };
            let at = match reads.iter().position(|(read, _)| *read == guard.read) {
                Some(at) => at,
                None => {
                    reads.push((guard.read, HashMap::new()));
                    reads.len() - 1
                }
            };
            reads[at].1.entry(guard.constant).or_default().push(index);
        }
        // A read too few rules share chooses among too few to repay it.
        reads.retain_mut(|(_, by)| {
            let guarded: usize = by.values().map(Vec::len).sum();
            if guarded >= worthwhile() {
                return true;
            }
            open.extend(by.drain().flat_map(|(_, rules)| rules));
            false
        });
        if reads.is_empty() {
            return None;
        }
        open.sort_unstable();
        Some(Self {
            reads,
            open,
            installed,
        })
    }

    /// Where the rule at `place` among the planned rules lies among the
    /// installed ones.
    pub(crate) fn installed_at(&self, place: usize) -> Option<usize> {
        self.installed.get(place).copied()
    }

    /// The rules that can derive something for `entity`, ascending:
    /// every rule with no guard, and each guarded rule whose constant the
    /// entity holds under its guard attribute. `None` where every rule
    /// can, or `entity` is no entity.
    pub(crate) async fn admitted<'a, Env>(
        &self,
        entity: &Value,
        env: &'a Env,
        derived: &mut Derived,
    ) -> Result<Option<Vec<usize>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let Value::Entity(entity) = entity else {
            return Ok(None);
        };
        derived.0.resize(self.reads.len(), None);
        let mut admitted = self.open.clone();
        for (at, (read, by)) in self.reads.iter().enumerate() {
            let derives = match derived.0[at] {
                Some(derives) => derives,
                None => {
                    let reach = Reach::Relation(read.the.clone());
                    let derives = Provider::<DerivesRelation>::execute(env, reach).await?;
                    derived.0[at] = Some(derives);
                    derives
                }
            };
            if derives {
                admitted.extend(by.values().flatten());
                continue;
            }
            #[cfg(test)]
            tally::read();
            for value in read.values(entity, env).await? {
                if let Some(rules) = by.get(&value) {
                    admitted.extend(rules);
                }
            }
        }
        if admitted.len() == self.installed.len() {
            return Ok(None);
        }
        admitted.sort_unstable();
        Ok(Some(admitted))
    }
}

impl Read {
    /// Every value written under this read's relation for `entity` in
    /// its layer, with nothing elected among them.
    async fn values<'a, Env>(
        &self,
        entity: &Entity,
        env: &'a Env,
    ) -> Result<HashSet<Value>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let scan = AttributeQueryAll::new(
            Term::<Relation>::Constant(Value::Symbol(self.the.clone())),
            Term::<Entity>::Constant(Value::Entity(entity.clone())),
            Term::<Any>::var(VALUE),
            Term::blank(),
        )
        .with_layer(self.layer.clone());
        let rows: Vec<Match> = scan
            .evaluate(env, Match::new().seed())
            .try_collect()
            .await?;
        Ok(rows
            .iter()
            .filter_map(|row| row.value_of(VALUE).cloned())
            .collect())
    }
}

/// Whether a fact holds `constant` exactly where it equals it: so for
/// every value but a number, which a typed read takes for another.
fn indexable(constant: &Value) -> bool {
    matches!(
        constant,
        Value::String(_) | Value::Symbol(_) | Value::Entity(_) | Value::Boolean(_)
    )
}

/// The guard of `rule`: the first premise of its body of the shape (see
/// the module), if any.
fn guard_of(rule: &DeductiveRule) -> Option<Guard> {
    if !rule.reduce().is_empty() {
        return None;
    }
    // A head split from a source rule is derived by the source's body,
    // for the body variable the head's entity is; any other rule by its
    // own, for `this`.
    let (body, entity) = match rule.origin() {
        Some(origin) => (&origin.rule, origin.entity.name()?),
        None => (rule, "this"),
    };
    let premises = &body.analysis().premises;
    // The layer a rule rewritten within one layer binds before any
    // premise runs.
    let within = premises.iter().find_map(|premise| match premise {
        Premise::Assert(Proposition::Constraint(Constraint::Equality(equality))) => {
            match (&equality.this, &equality.is) {
                (Pattern::Term(variable), Pattern::Term(Term::Constant(Value::Entity(layer))))
                    if variable.name() == Some(LAYER) =>
                {
                    Some(layer.clone())
                }
                _ => None,
            }
        }
        _ => None,
    });
    premises.iter().find_map(|premise| match premise {
        Premise::Assert(Proposition::Attribute(query)) => {
            let Term::Constant(Value::Symbol(the)) = query.the() else {
                return None;
            };
            if query.of().name() != Some(entity) {
                return None;
            }
            let Term::Constant(constant) = query.is() else {
                return None;
            };
            Guard::new(
                the,
                layer_of(Some(query.layer()), None, within.as_ref())?,
                constant,
            )
        }
        // A concept premise scans each of its required fields no rule
        // derives as the attribute premise above scans its relation,
        // under the field's type, cardinality and layer.
        Premise::Assert(Proposition::Concept(query)) => {
            if query.terms.get("this")?.name() != Some(entity) {
                return None;
            }
            // A constant is looked up as the field's type holds it.
            let query = query.clone().conformed();
            query.predicate.with().iter().find_map(|(name, field)| {
                if field.is_optional() {
                    return None;
                }
                let Term::Constant(constant) = query.terms.get(name)? else {
                    return None;
                };
                let the = field.the().attribute()?;
                let layer = layer_of(
                    field.descriptor().layer(),
                    Some(&query.terms),
                    within.as_ref(),
                )?;
                Guard::new(&the, layer, constant)
            })
        }
        _ => None,
    })
}

impl Guard {
    /// The guard asking for `constant` under `the` in `layer`, or `None`
    /// where a fact can hold the constant without equalling it.
    fn new(the: &CorpusRelation, layer: Term<Entity>, constant: &Value) -> Option<Self> {
        indexable(constant).then(|| Self {
            read: Read {
                the: the.clone(),
                layer,
            },
            constant: constant.clone(),
        })
    }
}

/// The layer a guard written with `layer` reads: a blank for one naming
/// none, the layer it names by a constant, or `within`, the layer a rule
/// rewritten within one binds [`LAYER`] to, for one reading by it. A
/// field of a concept premise names its layer by a slot of `terms`.
/// `None` for a layer only a row can tell.
fn layer_of(
    layer: Option<&Term<Entity>>,
    terms: Option<&Parameters>,
    within: Option<&Entity>,
) -> Option<Term<Entity>> {
    let named = |name: &str| -> Option<Term<Entity>> {
        match (name == LAYER, within) {
            (true, Some(layer)) => Some(Term::Constant(Value::Entity(layer.clone()))),
            _ => None,
        }
    };
    match layer {
        None | Some(Term::Variable { name: None, .. }) => Some(Term::blank()),
        Some(Term::Constant(layer)) => Some(Term::Constant(layer.clone())),
        Some(Term::Variable {
            name: Some(name), ..
        }) => match terms.and_then(|terms| terms.get(name)) {
            // The slot of a concept's field, which the premise's terms fill.
            Some(Term::Constant(layer)) => Some(Term::Constant(layer.clone())),
            Some(Term::Variable {
                name: Some(slot), ..
            }) => named(slot),
            Some(Term::Variable { name: None, .. }) => Some(Term::blank()),
            None => named(name),
        },
    }
}

/// What dispatching did on this thread: how many guard attributes were
/// read, and how many rule bodies a read of a derived relation evaluated
/// and left out. Tests read it to pin which rules a read evaluates.
#[cfg(test)]
pub(crate) mod tally {
    use std::cell::Cell;

    /// The counts since the last [`take`].
    #[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
    pub(crate) struct Tally {
        /// Guard attributes read.
        pub reads: usize,
        /// Rule bodies evaluated.
        pub evaluated: usize,
        /// Rule bodies left out.
        pub skipped: usize,
    }

    thread_local! {
        static TALLY: Cell<Tally> = const { Cell::new(Tally { reads: 0, evaluated: 0, skipped: 0 }) };
        static CHECKING: Cell<bool> = const { Cell::new(true) };
    }

    fn update(change: impl FnOnce(&mut Tally)) {
        TALLY.with(|tally| {
            let mut now = tally.get();
            change(&mut now);
            tally.set(now);
        });
    }

    /// Note one read of a guard attribute.
    pub(crate) fn read() {
        update(|tally| tally.reads += 1);
    }

    /// Note one rule body evaluated.
    pub(crate) fn evaluated() {
        update(|tally| tally.evaluated += 1);
    }

    /// Note `rules` rule bodies left out.
    pub(crate) fn skipped(rules: usize) {
        update(|tally| tally.skipped += rules);
    }

    /// The counts since the last take.
    pub(crate) fn take() -> Tally {
        TALLY.with(Cell::take)
    }

    /// Whether a read on this thread evaluates the rules it leaves out
    /// as well, to check that each derives nothing: it does unless a test
    /// counting evaluations turned it off.
    pub(crate) fn checking() -> bool {
        CHECKING.with(Cell::get)
    }

    /// Turn the check of left-out rules on or off on this thread.
    pub(crate) fn check(on: bool) {
        CHECKING.with(|checking| checking.set(on));
    }
}

#[cfg(test)]
mod tests;
