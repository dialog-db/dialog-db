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
//! all that one evaluation keeps has one [`Room`]. Where that is too little for
//! the first way the second is taken, and where it is too little for both, the
//! stage goes by what the row holds ([`Planner::for_each_row`]).
//!
//! [`Planner::for_each_row`]: crate::planner::Planner::for_each_row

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
/// read that is the same for each finds.
const ASKED: usize = 4;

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
    /// begun with another read, or it is of things that are no entities.
    AsPlanned,
    /// Out of the kept rows of the entity the row holds, and through the plan
    /// of the premises that are left, if any are.
    Tied(Rows, Option<Conjunction>),
    /// By the first plan, then out of the kept rows of the entity it finds for
    /// the variable, then through the plan of what is left, if anything is.
    Among(Conjunction, Term<Any>, Rows, Option<Conjunction>),
    /// By a plan that begins with what the row holds.
    ByRow(Conjunction),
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
    /// More than there is room for.
    MoreThanRoom,
    /// One that holds no entity to keep it by.
    OfOthers,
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
                self.choose(split, plan, &partial, room, env, descent)
                    .await?;
            }
            let rows = match &self.way {
                Way::Tied(kept, rest) => match (combined(&partial, &self.by, kept), rest) {
                    (Some(joined), Some(rest)) => {
                        evaluate_stage(rest, joined, env, descent).await?
                    }
                    (Some(joined), None) => joined,
                    (None, _) => evaluate_stage(plan, vec![partial], env, descent).await?,
                },
                Way::Among(first, by, kept, rest) => {
                    let found = evaluate_stage(first, vec![partial], env, descent).await?;
                    // Each that is kept holds an entity, and goes with no other.
                    let joined = found.iter().filter_map(|row| combined(row, by, kept));
                    let joined = joined.flatten().collect();
                    match rest {
                        Some(rest) => evaluate_stage(rest, joined, env, descent).await?,
                        None => joined,
                    }
                }
                Way::ByRow(by_row) => evaluate_stage(by_row, vec![partial], env, descent).await?,
                Way::Planned | Way::AsPlanned => {
                    self.asked += 1;
                    evaluate_stage(plan, vec![partial], env, descent).await?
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
        if let Some(variable) = plan.merges(partial, env).await {
            // The others merge as they did, without the first.
            let others = self.premises[self.tie..].to_vec();
            let first = plan_stage(split, others, &self.scope, false)?;
            let by = Term::var(variable);
            self.way = self
                .among(split, first, None, by, room, env, descent)
                .await?;
            return Ok(());
        }
        let nothing = Environment::new();
        let tied = plan_stage(split, self.premises[..=self.tie].to_vec(), &nothing, false)?;
        // Begun with another read it may read what the plan does not.
        let begins = tied.steps.first().map(|step| step.as_premise());
        let begins = begins.as_ref() == Some(&self.premises[0]);
        if !begins || !tied.is_stored(&self.premises[0], env).await {
            self.way = Way::AsPlanned;
            return Ok(());
        }
        let found = self.keep(&tied, &self.by, Some(done), room, env, descent);
        self.way = match found.await? {
            Found::MoreThanDone => {
                self.again = done.saturating_mul(2);
                Way::Planned
            }
            Found::Rows(rows, binds) => Way::Tied(rows, self.rest(split, &binds)?),
            Found::MoreThanRoom | Found::OfOthers => {
                let tie = vec![self.premises[self.tie].clone()];
                let first = plan_stage(split, tie, &self.scope, false)?;
                let kept = self.premises[..self.tie].iter().map(Needs::of);
                let kept: Vec<Needs> = kept.collect();
                let shared = |name: &&str| kept.iter().any(|it| it.names().any(|own| own == *name));
                let needs = Needs::of(&self.premises[self.tie]);
                // By one variable here too: rows are paired by what they hold,
                // and a read goes by what a value equals.
                let mut ties: Vec<&str> = needs.names().filter(shared).collect();
                ties.dedup();
                let one = match ties[..] {
                    [one] if needs.joins().any(|name| name == one) => Some(Term::var(one)),
                    _ => None,
                };
                match one {
                    Some(by) => {
                        let mut binds = first.binds.clone();
                        for needs in &kept {
                            needs.names().for_each(|name| {
                                binds.add(name);
                            });
                        }
                        let rest = self.rest(split, &binds)?;
                        self.among(split, first, rest, by, room, env, descent)
                            .await?
                    }
                    None => self.by_row(split)?,
                }
            }
        };
        Ok(())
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
        Ok(Some(plan_stage(split, rest, &scope, false)?))
    }

    fn by_row(&self, split: &SplitRule) -> Result<Way, EvaluationError> {
        let premises = self.premises.clone();
        Ok(Way::ByRow(plan_stage(split, premises, &self.scope, true)?))
    }

    /// [`Way::Among`] of what the premises before `tie` find, by what they
    /// hold for `by`.
    #[allow(clippy::too_many_arguments)]
    async fn among<'a, Env>(
        &self,
        split: &SplitRule,
        first: Conjunction,
        rest: Option<Conjunction>,
        by: Term<Any>,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Way, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let nothing = Environment::new();
        let same = plan_stage(split, self.premises[..self.tie].to_vec(), &nothing, false)?;
        let found = self.keep(&same, &by, None, room, env, descent).await?;
        match found {
            Found::Rows(rows, _) => Ok(Way::Among(first, by, rows, rest)),
            Found::OfOthers => Ok(Way::AsPlanned),
            Found::MoreThanDone | Found::MoreThanRoom => self.by_row(split),
        }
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
        let first = plan_stage(split, self.premises[..1].to_vec(), &nothing, false)?.as_planned();
        let mut rows = pin!(first.evaluate_within(Match::eager().seed(), env, descent.clone()));
        let most = room.left().rows;
        let mut finds = 0;
        while finds <= most && rows.try_next().await?.is_some() {
            finds += 1;
        }
        Ok(finds)
    }

    /// The rows of `plan` by the entity each holds for `by`, where they are no
    /// more than `most` and there is room for them.
    async fn keep<'a, Env>(
        &self,
        plan: &Conjunction,
        by: &Term<Any>,
        most: Option<usize>,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Found, EvaluationError>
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
                return Ok(Found::MoreThanRoom);
            }
            if most.is_some_and(|most| count > most) {
                return Ok(Found::MoreThanDone);
            }
            let Ok(Binding::Present(Value::Entity(entity))) = row.lookup(by) else {
                return Ok(Found::OfOthers);
            };
            kept.entry(entity).or_default().push(row);
        }
        room.take(count, weight);
        Ok(Found::Rows(kept, binds))
    }
}
