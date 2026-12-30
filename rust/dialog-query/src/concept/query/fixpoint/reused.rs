//! What a stage of a rule reads the same for every row, read once.
//!
//! A stage is planned once and run for each row a round found. Where its plan
//! begins with a read that holds nothing of the row, as `?z :g/kind "open"`
//! does where the row binds `?y` and `?y :g/up ?z` ties the two, that read
//! finds the same for each of them. Run anew it makes the work of a recursion
//! the rows times what the read finds.
//!
//! So the stage counts that work as it goes ([`Reused`]). Once it is more than
//! a little, the reads up to the one that ties them to the row are joined once,
//! for every row, and kept by the entity that ties them. A row then takes its
//! own out of what is kept, and only what the plan reads after that is read
//! for it.
//!
//! What is kept is read in the order the plan has, so it reads the blocks the
//! plan does. It may find more than the rows ask for: a thing of the kind may
//! link to thousands, and one row asks for one. So it may find no more than
//! the work the stage has done by then, and is tried again once that has
//! doubled. And all that one evaluation keeps has one [`Room`]. A stage that
//! finds none left goes by what the row holds from there on
//! ([`Planner::for_each_row`]).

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
    /// The premises of the stage in the order it is planned in, those up to
    /// and with `tie` being the ones that are joined once.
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
    /// As it is planned, and nothing is kept of it: a rule derives what would
    /// be, and read for no row in particular that may have no end.
    Derived,
    /// Out of what is kept, by the entity the row holds, and through the plan
    /// of the premises that are left, if any are.
    Kept(HashMap<Entity, Vec<Match>>, Option<Conjunction>),
    /// By a plan that begins with what the row holds.
    ByRow(Conjunction),
}

/// What came of the attempt to keep the rows of a stage.
enum Found {
    Rows(HashMap<Entity, Vec<Match>>, Environment),
    /// More than the stage has done again so far.
    MoreThanDone,
    /// More than there is room for.
    MoreThanRoom,
}

impl Reused {
    /// What the stage planned as `plan` reads the same for each row that binds
    /// `scope`: `None` where it begins with what the row holds, or where
    /// nothing in it is tied to the row by one variable.
    pub(super) fn of(plan: &Conjunction, scope: &Environment) -> Option<Self> {
        let premises: Vec<Premise> = plan.steps.iter().map(|step| step.as_premise()).collect();
        let mut tied = None;
        for (at, premise) in premises.iter().enumerate() {
            let reads = matches!(
                premise,
                Premise::Assert(Proposition::Attribute(_) | Proposition::Concept(_))
            );
            if !reads {
                return None;
            }
            let needs = Needs::of(premise);
            let mut held = needs.held().filter(|name| scope.contains(name));
            if let Some(name) = held.next() {
                // By one variable, and that one an entity: a number is found
                // by what it equals, and not by what it is stored as.
                let one = held.all(|other| other == name);
                tied = (at > 0 && one).then(|| (at, Term::var(name)));
                break;
            }
        }
        let (tie, by) = tied?;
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
                self.choose(split, room, env, descent).await?;
            }
            let entity = match partial.lookup(&self.by) {
                Ok(Binding::Present(Value::Entity(entity))) => Some(entity),
                _ => None,
            };
            let rows = match (&self.way, entity) {
                (Way::Kept(kept, rest), Some(entity)) => {
                    let kept = kept.get(&entity).into_iter().flatten();
                    let joined = kept
                        .filter_map(|row| partial.clone().combine(row))
                        .collect();
                    match rest {
                        Some(rest) => evaluate_stage(rest, joined, env, descent).await?,
                        None => joined,
                    }
                }
                (Way::ByRow(by_row), _) => {
                    evaluate_stage(by_row, vec![partial], env, descent).await?
                }
                _ => {
                    self.asked += 1;
                    evaluate_stage(plan, vec![partial], env, descent).await?
                }
            };
            next.extend(rows);
        }
        Ok(next)
    }

    /// Settles how the rows from here on are joined, once the stage has done
    /// enough again to tell.
    async fn choose<'a, Env>(
        &mut self,
        split: &SplitRule,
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
        let nothing = Environment::new();
        let tied = plan_stage(split, self.premises[..=self.tie].to_vec(), &nothing, false)?;
        if !tied.is_stored(&self.premises[0], env).await {
            self.way = Way::Derived;
            return Ok(());
        }
        self.way = match self.find(&tied, done, room, env, descent).await? {
            Found::MoreThanDone => {
                self.again = done.saturating_mul(2);
                Way::Planned
            }
            Found::MoreThanRoom => {
                let premises = self.premises.clone();
                Way::ByRow(plan_stage(split, premises, &self.scope, true)?)
            }
            Found::Rows(rows, binds) => {
                let rest = self.premises[self.tie + 1..].to_vec();
                let mut scope = self.scope.clone();
                scope.absorb(&binds);
                let rest = match rest.is_empty() {
                    true => None,
                    false => Some(plan_stage(split, rest, &scope, false)?),
                };
                Way::Kept(rows, rest)
            }
        };
        Ok(())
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

    /// The rows of `tied` by the entity that ties them to a row of the stage,
    /// where they are no more than `done` and there is room for them.
    async fn find<'a, Env>(
        &self,
        tied: &Conjunction,
        done: usize,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Found, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let plan = tied.clone().as_planned();
        let mut rows = pin!(plan.evaluate_within(Match::eager().seed(), env, descent.clone()));
        let left = room.left();
        let mut found: HashMap<Entity, Vec<Match>> = HashMap::new();
        let (mut count, mut weight) = (0, 0);
        while let Some(row) = rows.try_next().await? {
            count += 1;
            weight += row.weight();
            if count > left.rows || weight > left.weight {
                return Ok(Found::MoreThanRoom);
            }
            if count > done {
                return Ok(Found::MoreThanDone);
            }
            // One that holds no entity there goes with no row that holds one.
            if let Ok(Binding::Present(Value::Entity(entity))) = row.lookup(&self.by) {
                found.entry(entity).or_default().push(row);
            }
        }
        room.take(count, weight);
        Ok(Found::Rows(found, tied.binds.clone()))
    }
}
