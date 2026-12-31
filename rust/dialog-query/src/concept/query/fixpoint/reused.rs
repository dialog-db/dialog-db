//! What a stage of a rule reads the same for every row, read once.
//!
//! A stage is planned once and run for each row a round found. Where its plan
//! begins with a read that holds nothing of the row, as `?z :g/kind "open"`
//! does where the row binds `?y` and `?y :g/up ?z` ties the two, that read
//! finds the same for each of them. Run anew it makes the work of a recursion
//! the rows times what the read finds.
//!
//! So the stage counts that work as it goes ([`Reused`]), and once it is more
//! than a little it keeps what is the same. It keeps it so that the blocks it
//! reads are those the plan would read:
//!
//! - Where the plan goes from the things the first read finds to what ties
//!   each to the row, both are joined once, for every row, and kept by the
//!   entity that ties them ([`Way::Tied`]). A row takes its own out of that,
//!   and only what the plan reads after them is read for it.
//! - Where the plan merges its reads, it finds what is tied to the row by the
//!   row. What the first read finds is kept alone, and what the others find is
//!   looked for in it ([`Way::Among`]).
//!
//! The first may find more than the rows ask for: a thing of the kind may link
//! to thousands, and one row asks for one. So it may find no more than the work
//! the stage has done by then, and is tried again once that has doubled. And
//! all that one evaluation keeps has one [`Room`]. A stage that finds none left
//! goes on as it is planned: that takes longer, and no other read.

use super::super::growth::Limit;
use super::super::nesting::Descent;
use super::{SplitRule, evaluate_stage, plan_stage};
use crate::planner::{Conjunction, Needs};
use crate::premise::Premise;
use crate::proposition::Proposition;
use crate::selection::{Binding, Match};
use crate::term::Term;
use crate::types::Any;
use crate::{Entity, Environment, EvaluationError, Value};
use futures_util::TryStreamExt;
use std::collections::HashMap;
use std::pin::pin;
use std::sync::{Arc, Mutex};

/// How many rows a stage joins as it is planned before it asks how many the
/// read that is the same for each finds: the first has read those blocks.
const ASKED: usize = 1;

/// How much a stage does again, in rows times what that read finds, before it
/// keeps any of it. It is some milliseconds.
const AGAIN: usize = 512;

/// What the stages of one evaluation may keep between them: rows, and bytes of
/// text and composites. A peer writes the rules, and there may be many.
#[derive(Clone)]
pub(super) struct Room(Arc<Mutex<Left>>);

#[derive(Clone, Copy)]
struct Left {
    rows: usize,
    weight: usize,
}

impl Default for Room {
    fn default() -> Self {
        let Limit { joined, weight, .. } = Limit::kept();
        Room(Arc::new(Mutex::new(Left {
            rows: joined,
            weight,
        })))
    }
}

impl Room {
    fn left(&self) -> Left {
        *self.0.lock().expect("the room of an evaluation")
    }

    fn take(&self, rows: usize, weight: usize) {
        let mut left = self.0.lock().expect("the room of an evaluation");
        left.rows = left.rows.saturating_sub(rows);
        left.weight = left.weight.saturating_sub(weight);
    }
}

/// The reads of a stage that are the same for each row, and how it goes about
/// them.
pub(super) struct Reused {
    /// The premises of the stage. Those up to and with `tie` are the ones that
    /// are joined once, in the order they are planned in.
    premises: Vec<Premise>,
    tie: usize,
    /// What a row binds before the stage.
    scope: Environment,
    /// The variable of the row that the premise at `tie` holds.
    by: Term<Any>,
    /// How many rows were joined as the stage is planned.
    asked: usize,
    /// How many the first read finds, once it was counted.
    finds: Option<usize>,
    /// The work to do again before it is tried to keep it.
    again: usize,
    way: Way,
}

/// How a stage joins its next row.
enum Way {
    /// As it is planned, for now.
    Planned,
    /// As it is planned, to the end: a rule derives what would be kept, and
    /// read for no row in particular that may have no end, or it would be
    /// begun with another read, or is of things that are no entities, or there
    /// is no room for it.
    AsPlanned,
    /// Out of the kept rows of the entity the row holds, and through the plan
    /// of the premises that are left, if any are.
    Tied(Rows, Option<Conjunction>),
    /// By the first plan, then out of the kept rows of the entity it finds for
    /// the variable.
    Among(Conjunction, Term<Any>, Rows),
}

/// Rows by an entity each holds.
type Rows = HashMap<Entity, Vec<Match>>;

/// `partial` with each of the rows of `kept` for the entity it holds for `by`.
/// `None` where that is no entity.
fn combined(partial: &Match, by: &Term<Any>, kept: &Rows) -> Option<Vec<Match>> {
    let Ok(Binding::Present(Value::Entity(entity))) = partial.lookup(by) else {
        return None;
    };
    let rows = kept.get(&entity).into_iter().flatten();
    let rows = rows.filter_map(|row| partial.clone().combine(row));
    Some(rows.collect())
}

/// Whether `premise` reads a relation or a concept and finds nothing for what
/// is not there: a field that may be absent is found so for one row and not
/// for another, by what the row holds.
fn finds_what_holds(premise: &Premise) -> bool {
    match premise {
        Premise::Assert(Proposition::Attribute(_)) => true,
        Premise::Assert(Proposition::Concept(query)) => {
            let mut fields = query.predicate.with().iter();
            !query.widens() && !fields.any(|(_, field)| field.is_optional())
        }
        _ => false,
    }
}

/// What came of the attempt to keep the rows of a stage.
enum Found {
    Rows(Rows, Environment),
    /// More than the stage has done again so far.
    MoreThanDone,
}

impl Reused {
    /// What the stage planned as `plan` reads the same for each row that binds
    /// `scope`: `None` where it begins with what the row holds, or where
    /// nothing in it is tied to the row by one variable.
    pub(super) fn of(plan: &Conjunction, scope: &Environment) -> Option<Self> {
        if crate::concept::query::ZB_OFF.load(std::sync::atomic::Ordering::SeqCst) || std::env::var_os("ZOFF").is_some() { return None; }
        let mut left = plan.steps.iter().map(|step| step.as_premise());
        // The reads that are the same for each row, and those of the row alone
        // among them. Each of the first shares a variable with one before it:
        // two that share none are found every way they pair, and more is kept
        // than was read.
        let (mut premises, mut own): (Vec<Premise>, Vec<Premise>) = Default::default();
        let mut joined = Environment::new();
        let by = loop {
            let premise = left.next()?;
            if !finds_what_holds(&premise) {
                return None;
            }
            let needs = Needs::of(&premise);
            let mut held = needs.held().filter(|name| scope.contains(name));
            let holds = held.next();
            let first = premises.is_empty();
            if first && holds.is_some() {
                return None;
            }
            if !first && !needs.joins().any(|name| joined.contains(name)) {
                holds?;
                own.push(premise);
                continue;
            }
            if let Some(name) = holds {
                // By one variable, and that one an entity: a number is found
                // by what it equals, and not by what it is stored as. And not
                // by the layer it is read in, which holds one of few values.
                let one = held.all(|other| other == name);
                let one = one && needs.joins().any(|joins| joins == name);
                let by = one.then(|| Term::var(name))?;
                premises.push(premise);
                break by;
            }
            for name in needs.joins() {
                joined.add(name);
            }
            premises.push(premise);
        };
        let tie = premises.len() - 1;
        premises.extend(own);
        premises.extend(left);
        Some(Reused {
            premises,
            tie,
            scope: scope.clone(),
            by,
            asked: 0,
            finds: None,
            again: if std::env::var_os("ZFORCE").is_some() { 0 } else { AGAIN },
            way: Way::Planned,
        })
    }

    /// Every row the stage yields from each of `partials`, `plan` being how it
    /// is planned.
    pub(super) async fn join<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        partials: Vec<Match>,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Vec<Match>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let mut next = Vec::new();
        for partial in partials {
            if matches!(self.way, Way::Planned) {
                Box::pin(self.choose(split, plan, &partial, room, env, descent)).await?;
            }
            // Each is on the heap: a stage may read a recursion that reads another,
            // and what is polled for one is on the stack under the next.
            let run = |plan, partials| Box::pin(evaluate_stage(plan, partials, env, descent));
            let rows = match &self.way {
                Way::Tied(kept, rest) => match (combined(&partial, &self.by, kept), rest) {
                    (Some(joined), Some(rest)) => run(rest, joined).await?,
                    (Some(joined), None) => joined,
                    (None, _) => run(plan, vec![partial]).await?,
                },
                Way::Among(first, by, kept) => {
                    let found = run(first, vec![partial]).await?;
                    // Each that is kept holds an entity, and goes with no other.
                    let joined = found.iter().filter_map(|row| combined(row, by, kept));
                    joined.flatten().collect()
                }
                Way::Planned | Way::AsPlanned => {
                    self.asked += 1;
                    run(plan, vec![partial]).await?
                }
            };
            next.extend(rows);
        }
        Ok(next)
    }

    /// Settles how the rows from `partial` on are joined, once the stage has
    /// done enough again to tell.
    async fn choose<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        partial: &Match,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        if self.asked < ASKED && std::env::var_os("ZFORCE").is_none() {
            return Ok(());
        }
        let finds = match self.finds {
            Some(finds) => finds,
            None => {
                let finds = self.count(split, room, env, descent).await?;
                *self.finds.insert(finds)
            }
        };
        let done = self.asked.saturating_mul(finds);
        if done < self.again {
            return Ok(());
        }
        let nothing = Environment::new();
        if let Some(variable) = plan.merges(partial, env).await {
            // The others merge as they did, without the first.
            let (same, others) = self.premises.split_at(self.tie);
            let first = plan_stage(split, others.to_vec(), &self.scope)?;
            let same = plan_stage(split, same.to_vec(), &nothing)?;
            let by = Term::var(variable);
            let found = self.keep(&same, &by, None, room, env, descent);
            self.way = match found.await? {
                Some(Found::Rows(rows, _)) => { ZAMONG.fetch_add(1, std::sync::atomic::Ordering::Relaxed); Way::Among(first, by, rows) }
                _ => Way::AsPlanned,
            };
            return Ok(());
        }
        if std::env::var_os("ZTIE").is_some() && let Some(shared) = self.found_by_the_row() {
            let (same, others) = self.premises.split_at(self.tie);
            let first = plan_stage(split, others.to_vec(), &self.scope)?;
            let same = plan_stage(split, same.to_vec(), &nothing)?;
            let found = self.keep(&same, &shared, None, room, env, descent);
            self.way = match found.await? {
                Some(Found::Rows(rows, _)) => { ZAMONG.fetch_add(1, std::sync::atomic::Ordering::Relaxed); Way::Among(first, shared, rows) }
                _ => Way::AsPlanned,
            };
            return Ok(());
        }
        let tied = plan_stage(split, self.premises[..=self.tie].to_vec(), &nothing)?;
        // Begun with another read it may read what the plan does not.
        let begins = tied.steps.first().map(|step| step.as_premise());
        let begins = begins.as_ref() == Some(&self.premises[0]);
        if !begins || !tied.is_stored(&self.premises[0], env).await {
            self.way = Way::AsPlanned;
            return Ok(());
        }
        let found = self.keep(&tied, &self.by, Some(done), room, env, descent);
        self.way = match found.await? {
            Some(Found::Rows(rows, binds)) => { ZTIED.fetch_add(1, std::sync::atomic::Ordering::Relaxed); Way::Tied(rows, self.rest(split, &binds)?) }
            Some(Found::MoreThanDone) => {
                self.again = done.saturating_mul(2);
                Way::Planned
            }
            None => Way::AsPlanned,
        };
        Ok(())
    }

    /// The variable the tie finds, where the row holds its subject.
    fn found_by_the_row(&self) -> Option<Term<Any>> {
        let (of, is) = match &self.premises[self.tie] {
            Premise::Assert(Proposition::Attribute(query)) => (query.of().name()?.to_string(), query.is().clone()),
            Premise::Assert(Proposition::Concept(query)) => {
                let (name, _) = query.predicate.attribute_field()?;
                (query.terms.get("this")?.name()?.to_string(), query.terms.get(name)?.clone())
            }
            _ => return None,
        };
        let holds = self.by.name() == Some(of.as_str());
        let name = is.name()?;
        let shared = self.premises[..self.tie].iter().any(|it| Needs::of(it).joins().any(|joins| joins == name));
        (holds && shared).then_some(is)
    }

    /// The plan of what the stage reads after the premise at `tie`, once
    /// `binds` is bound too.
    fn rest(
        &self,
        split: &SplitRule,
        binds: &Environment,
    ) -> Result<Option<Conjunction>, EvaluationError> {
        let rest = self.premises[self.tie + 1..].to_vec();
        if rest.is_empty() {
            return Ok(None);
        }
        let mut scope = self.scope.clone();
        scope.absorb(binds);
        Ok(Some(plan_stage(split, rest, &scope)?))
    }

    /// How many rows the first read finds, up to one more than may be kept.
    async fn count<'a, Env>(
        &self,
        split: &SplitRule,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<usize, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let nothing = Environment::new();
        let first = plan_stage(split, self.premises[..1].to_vec(), &nothing)?.as_planned();
        let mut rows = pin!(first.evaluate_within(Match::eager().seed(), env, descent.clone()));
        let most = room.left().rows;
        let mut finds = 0;
        while finds <= most && rows.try_next().await?.is_some() {
            finds += 1;
        }
        Ok(finds)
    }

    /// The rows of `plan` by the entity each holds for `by`, where they are no
    /// more than `most`. `None` where there is no room for them, or one holds no
    /// entity to keep it by.
    async fn keep<'a, Env>(
        &self,
        plan: &Conjunction,
        by: &Term<Any>,
        most: Option<usize>,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Option<Found>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let binds = plan.binds.clone();
        let plan = plan.clone().as_planned();
        let mut rows = pin!(plan.evaluate_within(Match::eager().seed(), env, descent.clone()));
        let left = room.left();
        let mut kept = Rows::new();
        let (mut count, mut weight) = (0, 0);
        while let Some(row) = rows.try_next().await? {
            count += 1;
            weight += row.weight();
            if count > left.rows || weight > left.weight {
                return Ok(None);
            }
            if std::env::var_os("ZFORCE").is_none() && most.is_some_and(|most| count > most) {
                return Ok(Some(Found::MoreThanDone));
            }
            let Ok(Binding::Present(Value::Entity(entity))) = row.lookup(by) else {
                return Ok(None);
            };
            kept.entry(entity).or_default().push(row);
        }
        room.take(count, weight);
        Ok(Some(Found::Rows(kept, binds)))
    }
}

pub static ZAMONG: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
pub static ZTIED: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
