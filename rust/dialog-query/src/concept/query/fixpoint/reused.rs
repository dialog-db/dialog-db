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
//! - Where the first read finds the subject of the tie, as in `?z :g/has ?y`,
//!   the plan looks under each thing it found. Both are joined once, for every
//!   row, and kept by the entity that ties them ([`Way::Tied`]). A row takes its
//!   own out of that, and only what the plan reads after them is read for it.
//! - Where the row holds the subject, as in `?y :g/up ?z`, the plan looks under
//!   the row's. What the first read finds is kept alone, the tie is read by the
//!   row, and what it finds is looked for in that ([`Way::Among`]). Joined once
//!   it would be read by the value, which are other blocks, and more of them
//!   where many things link to few.
//! - Where the plan merges its reads it reads the row's too, and the second way
//!   is taken for all but the first.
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
    /// the variable, then through the plan of what is left, if anything is.
    /// Where the first finds more than so many rows for one, that one goes as
    /// it is planned.
    Among(Conjunction, Term<Any>, Rows, Option<Conjunction>, usize),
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

/// The variable `premise` holds for the thing it reads of.
fn subject(premise: &Premise) -> Option<String> {
    let name = |term: &Term<Any>| term.name().map(str::to_string);
    match premise {
        Premise::Assert(Proposition::Attribute(query)) => query.of().name().map(str::to_string),
        Premise::Assert(Proposition::Concept(query)) => query.terms.get("this").and_then(name),
        _ => None,
    }
}

/// The rows of `plan` for `partial`, or `None` where they are more than `most`.
async fn up_to<'a, Env>(
    plan: &Conjunction,
    partial: Match,
    most: usize,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Option<Vec<Match>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let plan = plan.clone().as_planned();
    let mut rows = pin!(plan.evaluate_within(partial.seed(), env, descent.clone()));
    let mut found = Vec::new();
    while let Some(row) = rows.try_next().await? {
        if found.len() == most {
            return Ok(None);
        }
        found.push(row);
    }
    Ok(Some(found))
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
            again: AGAIN,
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
                Way::Among(first, by, kept, rest, most) => {
                    let seed = partial.clone();
                    match Box::pin(up_to(first, seed, *most, env, descent)).await? {
                        Some(found) => {
                            // Each that is kept holds an entity, and goes with
                            // no other.
                            let joined = found.iter().filter_map(|row| combined(row, by, kept));
                            let joined = joined.flatten().collect();
                            match rest {
                                Some(rest) => run(rest, joined).await?,
                                None => joined,
                            }
                        }
                        None => run(plan, vec![partial]).await?,
                    }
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
        if self.asked < ASKED {
            return Ok(());
        }
        let read = match self.finds {
            Some(read) => read,
            None => {
                let read = self.count(split, room, env, descent).await?;
                *self.finds.insert(read)
            }
        };
        let done = self.asked.saturating_mul(read);
        if done < self.again {
            return Ok(());
        }
        if let Some(variable) = plan.merges(partial, env).await {
            // The others merge as they did, without the first.
            let others = self.premises[self.tie..].to_vec();
            let first = plan_stage(split, others, &self.scope)?;
            let (by, most) = (Term::var(variable), usize::MAX);
            self.way =
                Box::pin(self.among(split, first, by, None, most, room, env, descent)).await?;
            return Ok(());
        }
        let nothing = Environment::new();
        let tied = plan_stage(split, self.premises[..=self.tie].to_vec(), &nothing)?;
        if !tied.is_stored(&self.premises[0], env).await {
            self.way = Way::AsPlanned;
            return Ok(());
        }
        let (kept, tie) = (&self.premises[..self.tie], &self.premises[self.tie]);
        let finds = |name: &str| {
            kept.iter()
                .any(|it| Needs::of(it).names().any(|own| own == name))
        };
        let subject = subject(tie);
        if subject.as_deref().is_some_and(finds) {
            // Begun with another read it may read what the plan does not.
            let begins = tied.steps.first().map(|step| step.as_premise());
            if begins.as_ref() != Some(&self.premises[0]) {
                self.way = Way::AsPlanned;
                return Ok(());
            }
            let found = self.keep(&tied, &self.by, Some(done), room, env, descent);
            self.way = match Box::pin(found).await? {
                Some(Found::Rows(rows, binds)) => Way::Tied(rows, self.rest(split, &binds)?),
                Some(Found::MoreThanDone) => {
                    self.again = done.saturating_mul(2);
                    Way::Planned
                }
                None => Way::AsPlanned,
            };
            return Ok(());
        }
        // Rows are paired by what they hold, and a read goes by what a value
        // equals: they are paired by one entity alone.
        let needs = Needs::of(tie);
        let mut shared: Vec<&str> = needs.names().filter(|name| finds(name)).collect();
        shared.dedup();
        self.way = match shared[..] {
            [one] if subject.as_deref() == self.by.name() => {
                let by = Term::var(one);
                let first = plan_stage(split, vec![tie.clone()], &self.scope)?;
                let rest = self.rest(split, &tied.binds)?;
                let among = self.among(split, first, by, rest, read, room, env, descent);
                Box::pin(among).await?
            }
            _ => Way::AsPlanned,
        };
        Ok(())
    }

    /// [`Way::Among`] what the premises before `tie` find, by what they hold
    /// for `by`.
    #[allow(clippy::too_many_arguments)]
    async fn among<'a, Env>(
        &self,
        split: &SplitRule,
        first: Conjunction,
        by: Term<Any>,
        rest: Option<Conjunction>,
        most: usize,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Way, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let same = self.premises[..self.tie].to_vec();
        let same = plan_stage(split, same, &Environment::new())?;
        Ok(
            match self.keep(&same, &by, None, room, env, descent).await? {
                Some(Found::Rows(rows, _)) => Way::Among(first, by, rows, rest, most),
                _ => Way::AsPlanned,
            },
        )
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
            if most.is_some_and(|most| count > most) {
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
