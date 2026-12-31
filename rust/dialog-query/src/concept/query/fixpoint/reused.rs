//! What a stage of a rule reads the same for every row, read once.
//!
//! A stage is planned once and run for each row a round found. Where its plan
//! begins with a read that holds nothing of the row, as `?z :g/kind "open"`
//! does where the row binds `?y` and `?y :g/up ?z` ties the two, that read
//! finds the same for each of them. Run anew it makes the work of a recursion
//! the rows times what the read finds.
//!
//! So the stage counts that work as it goes ([`Reused`]), and once it is more
//! than a little it keeps what is the same:
//!
//! - Where the first read finds the subject of the tie, as in `?z :g/has ?y`,
//!   the two are joined once, for every row, and kept by the entity that ties
//!   them ([`Way::Tied`]). A row takes its own out of that, and only what the
//!   plan reads after them is read for it.
//! - Where the row holds the subject, as in `?y :g/up ?z`, what the first read
//!   finds is kept alone, the tie is read by the row, and what it finds is
//!   looked for in that ([`Way::Among`]).
//!
//! Until there are rows enough for that, a row is read from its own end where the
//! replica holds what that takes ([`Near`]): the tie first, and then the others
//! by what it found. A few rows take what they are tied to, however much there is
//! of the kind. Where a row lacks some of that, what is the same for each is
//! kept at once if it is at hand: a row read out of what is kept waits for less
//! than one read as planned.
//!
//! What is read so may lie in blocks the plan would not read: all that links to
//! a thing, where the plan asks for one link. A replica that lacks them would
//! wait for each. So nothing is read that is not at hand ([`EachAtHand`]), and
//! what is not is read as it is planned, which brings the blocks it takes: a
//! row that ends the recursion early has cost what it did before, and where
//! there are many the blocks are soon here.
//!
//! Joined once the reads may find more than the rows ask for: a thing of the
//! kind may link to thousands, and one row asks for one. So they may find no
//! more than the work the stage has done by then, and are tried again once that
//! has doubled. And all that one evaluation keeps has one [`Room`]. A stage that
//! finds none left goes on as it is planned.
//!
//! A row the plan merges its reads for is joined as it is planned: a merge reads
//! ranges of one size, so it reads little more than the row's own.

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
use dialog_capability::Provider;
use dialog_corpus::EachAtHand;
use futures_util::TryStreamExt;
use std::collections::HashMap;
use std::iter;
use std::pin::pin;
use std::sync::{Arc, Mutex};

/// How many rows a stage joins as it is planned before it asks how many the
/// read that is the same for each finds.
fn zb(name: &str, or: usize) -> usize { std::env::var(name).ok().and_then(|it| it.parse().ok()).unwrap_or(or) }

/// How much a stage does again, in rows times what that read finds, before it
/// keeps any of it. It is some milliseconds.
static LIE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// What it takes to join a row from its own end, in rows of the read that is the
/// same for each: it is asked what is at hand, and read in steps.
const NEAR: usize = 8;

/// The most rows a step of that may find for one row. One that finds more, as a
/// thing that all others link to, is joined as planned.
const FEW: usize = 64;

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
            rows: zb("ZROOM", joined),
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
    /// How many rows were joined as the stage is planned, and how many are to be
    /// before it is asked what can be kept: the first has read those blocks.
    asked: usize,
    ask: usize,
    way: Way,
    near: Nearby,
}

/// Where a stage stands with joining a row from its own end.
#[derive(Default)]
struct Nearby {
    /// Its plans, once a row was there to join. `None` within where it is never
    /// joined so.
    plans: Option<Option<Near>>,
    /// How many rows were joined so.
    rows: usize,
    /// How much was done so, in rows of the read that is the same for each, and
    /// how much is to be before it is asked what can be kept.
    done: usize,
    ask: usize,
    /// How many rows to let pass before it is tried again, and how many there
    /// were last: what a row lacks the next is likely to lack.
    pass: usize,
    passed: usize,
    /// Whether the last row it was tried for lacked some of what it takes.
    lacks: bool,
}

impl Nearby {
    /// The plan of what is left to read for a row that was joined so.
    fn rest(&self) -> Option<&Conjunction> {
        self.plans.as_ref()?.as_ref()?.rest.as_ref()
    }
}

/// The reads of a stage in the order that begins with what the row holds.
struct Near {
    /// The premise that ties the row, and the ones that are the same for each,
    /// each after one that shares a variable with it.
    steps: Vec<Conjunction>,
    /// The plan of the premises that are left, if any are.
    rest: Option<Conjunction>,
}

/// How a stage joins its next row.
enum Way {
    /// As it is planned, for now.
    Planned,
    /// As it is planned, to the end: a rule derives what would be read apart
    /// from the row, or it is of things that are no entities, or there is no
    /// room for it.
    AsPlanned,
    /// Out of the kept rows of the entity the row holds, and through the plan
    /// of the premises that are left, if any are.
    Tied(Rows, Option<Conjunction>),
    /// By the premise that ties the row, where what it reads is at hand.
    Among(Box<Among>),
}

/// How a row is joined that holds the subject of the premise that ties it.
struct Among {
    /// The plan of that premise.
    tie: Conjunction,
    /// The variable it finds an entity for, and what is kept, by that entity.
    by: Term<Any>,
    kept: Rows,
    /// The most rows it may find: one that finds more is joined as planned.
    most: usize,
    /// The plan of the premises that are left, if any are.
    rest: Option<Conjunction>,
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

/// Whether what `plan`, of one read, reads for each of `rows` is held here.
/// `None` where a rule derives some of it.
async fn at_hand<'a, Env>(
    plan: &Conjunction,
    rows: impl Iterator<Item = &Match>,
    env: &'a Env,
) -> Option<bool>
where
    Env: crate::Scope<'a>,
{
    let ranges = plan.stored_ranges(rows, env).await?;
    Some(Provider::<EachAtHand>::execute(env, ranges).await)
}

/// The rows of `plan` for `partials`, or `None` where they are more than `most`.
async fn up_to<'a, Env>(
    plan: &Conjunction,
    partials: Vec<Match>,
    most: usize,
    env: &'a Env,
    descent: &Descent<'a>,
) -> Result<Option<Vec<Match>>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let mut found = Vec::new();
    for partial in partials {
        let plan = plan.clone().as_planned();
        let mut rows = pin!(plan.evaluate_within(partial.seed(), env, descent.clone()));
        while let Some(row) = rows.try_next().await? {
            if found.len() == most {
                return Ok(None);
            }
            found.push(row);
        }
    }
    Ok(Some(found))
}

/// `rows` by the entity each holds for `by`. `None` where there is no room for
/// them, or one holds no entity to keep it by.
fn keep(rows: Vec<Match>, by: &Term<Any>, room: &Room) -> Option<Rows> {
    let (count, weight) = (rows.len(), rows.iter().map(Match::weight).sum());
    let left = room.left();
    if count > left.rows || weight > left.weight {
        return None;
    }
    let mut kept = Rows::new();
    for row in rows {
        let Ok(Binding::Present(Value::Entity(entity))) = row.lookup(by) else {
            return None;
        };
        kept.entry(entity).or_default().push(row);
    }
    room.take(count, weight);
    Some(kept)
}

impl Reused {
    /// What the stage planned as `plan` reads the same for each row that binds
    /// `scope`: `None` where it begins with what the row holds, or where
    /// nothing in it is tied to the row by one variable.
    pub(super) fn of(plan: &Conjunction, scope: &Environment) -> Option<Self> {
        if super::super::ZB_OFF.load(std::sync::atomic::Ordering::SeqCst) { return None; }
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
            ask: zb("ZASKED", 1),
            way: Way::Planned,
            near: Nearby {
                ask: zb("ZAGAIN", 512),
                ..Nearby::default()
            },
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
        if std::env::var("ZWAY").is_ok() { println!("ZJOIN rows={}", partials.len()); }
        for partial in partials {
            if matches!(self.way, Way::Planned) {
                let choice = self.choose(split, plan, false, room, env, descent);
                if let Some(way) = Box::pin(choice).await? {
                    self.way = way;
                    let way = match &self.way { Way::Planned => 0, Way::AsPlanned => 1, Way::Tied(..) => 2, Way::Among(..) => 3 };
                    if way > 0 { super::super::ZB_WAYS[way].fetch_add(1, std::sync::atomic::Ordering::SeqCst); }
                }
            }
            let mut near = None;
            if matches!(self.way, Way::Planned) {
                near = Box::pin(self.near(split, plan, &partial, env, descent)).await?;
                if near.is_none() && self.near.lacks {
                    let choice = self.choose(split, plan, true, room, env, descent);
                    if let Some(way) = Box::pin(choice).await? {
                        self.way = way;
                    }
                }
            }
            // Each is on the heap: a stage may read a recursion that reads another,
            // and what is polled for one is on the stack under the next.
            let run = |plan, partials| Box::pin(evaluate_stage(plan, partials, env, descent));
            let joined = match near {
                Some(rows) => Some((rows, self.near.rest())),
                None => Box::pin(self.reuse(plan, &partial, env, descent)).await?,
            };
            let planned = joined.is_none();
            let rows = match joined {
                Some((joined, Some(rest))) => run(rest, joined).await?,
                Some((joined, None)) => joined,
                None => run(plan, vec![partial]).await?,
            };
            self.asked += usize::from(planned);
            next.extend(rows);
        }
        Ok(next)
    }

    /// What `partial` finds of what is kept, and the plan of what is left to
    /// read for it. `None` where it is joined as it is planned.
    #[allow(clippy::type_complexity)]
    async fn reuse<'a, Env>(
        &self,
        plan: &Conjunction,
        partial: &Match,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Option<(Vec<Match>, Option<&Conjunction>)>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let rest = match &self.way {
            Way::Planned | Way::AsPlanned => return Ok(None),
            Way::Tied(_, rest) => rest,
            Way::Among(among) => &among.rest,
        };
        let joined = match &self.way {
            Way::Tied(kept, _) => combined(partial, &self.by, kept),
            Way::Among(among) => {
                if at_hand(&among.tie, iter::once(partial), env).await != Some(true) {
                    return Ok(None);
                }
                let seed = vec![partial.clone()];
                let found = up_to(&among.tie, seed, among.most, env, descent).await?;
                // Each that is kept holds an entity, and goes with no other.
                found.map(|found| {
                    let joined = found.iter();
                    let joined = joined.filter_map(|row| combined(row, &among.by, &among.kept));
                    joined.flatten().collect()
                })
            }
            _ => None,
        };
        let Some(joined) = joined else {
            return Ok(None);
        };
        // What is left is read under what the row found, which a merge does not
        // look at. A row that found nothing has nothing left to read, and is not
        // asked about: to tell whether its reads merge takes reads of its own.
        if !joined.is_empty() && rest.is_some() && plan.merges(partial, env).await {
            return Ok(None);
        }
        Ok(Some((joined, rest.as_ref())))
    }

    /// `partial` joined from its own end, with what is left to read for it still to
    /// read ([`Nearby::rest`]). `None` where the replica lacks some of what that
    /// takes, or where one of the reads finds more than a few.
    async fn near<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        partial: &Match,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Option<Vec<Match>>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        if std::env::var("ZNONEAR").is_ok() { return Ok(None); }
        if self.near.pass > 0 {
            self.near.pass -= 1;
            return Ok(None);
        }
        if self.near.plans.is_none() {
            self.near.plans = Some(self.nearby(split)?);
        }
        if std::env::var("ZKIND").is_ok() {
            let first = plan_stage(split, vec![self.premises[0].clone()], &Environment::new())?.as_planned();
            if at_hand(&first, iter::once(&Match::eager()), env).await == Some(false) {
                self.near.lacks = false;
                return Ok(None);
            }
        }
        let Some(Some(Near { steps, .. })) = &self.near.plans else {
            return Ok(None);
        };
        let mut rows = vec![partial.clone()];
        let mut work = NEAR;
        for step in steps {
            let lie = zb("ZLIE", 0) > 0 && LIE.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % 7 % zb("ZLIE", 0) == 1;
            let held = match at_hand(step, rows.iter(), env).await { Some(true) if lie => Some(false), held => held };
            self.near.lacks = held == Some(false);
            let found = match held {
                Some(true) => up_to(step, rows, zb("ZFEW", FEW), env, descent).await?,
                Some(false) => None,
                // A rule derives it, for this row as for each.
                None => {
                    self.near.plans = Some(None);
                    return Ok(None);
                }
            };
            let Some(found) = found else {
                self.near.passed = (self.near.passed * 2).max(1);
                self.near.pass = self.near.passed;
                return Ok(None);
            };
            work += found.len();
            rows = found;
            if rows.is_empty() {
                break;
            }
        }
        self.near.passed = 0;
        self.near.rows += 1;
        super::super::ZB_WAYS[4].fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.near.done = self.near.done.saturating_add(work);
        // As where it is kept.
        if !rows.is_empty() && self.near.rest().is_some() && plan.merges(partial, env).await {
            return Ok(None);
        }
        Ok(Some(rows))
    }

    /// The plans that join a row from its own end. `None` where what is left after
    /// them would merge its reads.
    fn nearby(&self, split: &SplitRule) -> Result<Option<Near>, EvaluationError> {
        let mut left: Vec<&Premise> = self.premises[..self.tie].iter().collect();
        let mut next = Some(&self.premises[self.tie]);
        let mut scope = self.scope.clone();
        let mut binds = Environment::new();
        let mut steps = Vec::new();
        while let Some(premise) = next {
            let plan = plan_stage(split, vec![premise.clone()], &scope)?.as_planned();
            scope.absorb(&plan.binds);
            binds.absorb(&plan.binds);
            steps.push(plan);
            let tied = left
                .iter()
                .position(|it| Needs::of(it).joins().any(|name| binds.contains(name)));
            next = tied.map(|at| left.remove(at));
        }
        if !left.is_empty() {
            return Ok(None);
        }
        let rest = self.rest(split, &binds)?;
        let merges = rest.as_ref().is_some_and(Conjunction::may_merge);
        Ok((!merges).then_some(Near { steps, rest }))
    }

    /// How the rows from here on are joined, once the stage has done enough
    /// again to tell and what tells it is at hand. A row that `lacks` what it takes
    /// to join it from its own end does not wait for that much: as planned it may
    /// have blocks to wait for that one read out of what is kept does without.
    async fn choose<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        lacks: bool,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Option<Way>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        // The rows joined from their own end count as those that were planned.
        let (asked, floor) = match lacks {
            true => (self.asked + self.near.rows, zb("ZAGAIN", 512)),
            false => (self.asked, 0),
        };
        // None is passed over yet at the row that was tried and found to lack it.
        let tried = lacks && self.near.pass == self.near.passed;
        if asked < self.ask && self.near.done < self.near.ask && !tried {
            return Ok(None);
        }
        // Tried again once there are twice the rows.
        self.ask = asked.saturating_mul(2).max(1);
        self.near.ask = self.near.done.saturating_mul(2).max(zb("ZAGAIN", 512).max(1));
        let nothing = Environment::new();
        let one = |at: usize, scope: &Environment| {
            plan_stage(split, vec![self.premises[at].clone()], scope).map(Conjunction::as_planned)
        };
        let first = one(0, &nothing)?;
        // The plan reads all of it for each row, a rule's too, unless it merges.
        let seed = Match::eager();
        let held = at_hand(&first, iter::once(&seed), env).await;
        match held {
            Some(false) => {
                if lacks {
                    // This row brings it, joined as planned.
                    self.ask = asked + 1;
                }
                return Ok(None);
            }
            None if plan.may_merge() => return Ok(Some(Way::AsPlanned)),
            _ => {}
        }
        // The rows joined as planned have read all of it. Where there were none
        // it is read for this alone, and no further than what was done by then.
        let left = room.left().rows;
        let most = match self.asked {
            0 if !lacks => self.near.done.min(left),
            _ => left,
        };
        let Some(mut rows) = up_to(&first, vec![seed], most, env, descent).await? else {
            return Ok((most == left).then_some(Way::AsPlanned));
        };
        let finds = rows.len();
        let done = asked.saturating_mul(finds).max(floor);
        let done = done.saturating_add(self.near.done);
        if done < zb("ZAGAIN", 512) {
            // As soon as it is that much.
            self.ask = zb("ZAGAIN", 512).div_ceil(finds.max(1)).max(self.ask);
            return Ok(None);
        }
        let most = done.min(left);
        let tie = &self.premises[self.tie];
        let subject = subject(tie);
        let subject = subject.as_deref();
        let same = &self.premises[..self.tie];
        let found = |name: &str| {
            same.iter()
                .any(|it| Needs::of(it).names().any(|own| own == name))
        };
        let tied = subject.is_some_and(found);
        // Joined with what each of the others finds for them, and the tie where
        // it is read under them, while that is at hand.
        let mut binds = first.binds.clone();
        for at in 1..self.tie + usize::from(tied) {
            let next = one(at, &binds)?;
            match at_hand(&next, rows.iter(), env).await {
                None => return Ok(Some(Way::AsPlanned)),
                Some(false) => return Ok(None),
                Some(true) => {}
            }
            let Some(more) = up_to(&next, rows, most, env, descent).await? else {
                return Ok(None);
            };
            rows = more;
            binds.absorb(&next.binds);
        }
        if tied {
            let rest = self.rest(split, &binds)?;
            if rest.as_ref().is_some_and(Conjunction::may_merge) {
                return Ok(Some(Way::AsPlanned));
            }
            let kept = keep(rows, &self.by, room);
            let way = kept.map_or(Way::AsPlanned, |kept| Way::Tied(kept, rest));
            return Ok(Some(way));
        }
        // Rows are paired by what they hold, and a read goes by what a value
        // equals: they are paired by one entity alone.
        let needs = Needs::of(tie);
        let mut shared = needs.names().filter(|name| found(name));
        let by = shared.next();
        let one_alone = shared.all(|other| Some(other) == by);
        let (Some(by), true, true) = (by, one_alone, subject == self.by.name()) else {
            return Ok(Some(Way::AsPlanned));
        };
        let by = Term::var(by);
        let tie = one(self.tie, &self.scope)?;
        binds.absorb(&tie.binds);
        let rest = self.rest(split, &binds)?;
        if rest.as_ref().is_some_and(Conjunction::may_merge) {
            return Ok(Some(Way::AsPlanned));
        }
        Ok(Some(match keep(rows, &by, room) {
            Some(kept) => Way::Among(Box::new(Among {
                tie,
                by,
                kept,
                most: finds,
                rest,
            })),
            None => Way::AsPlanned,
        }))
    }

    /// The plan of what the stage reads after the premise at `tie`, once `binds`
    /// is bound too. One that merges reads what the plan of the stage does not,
    /// which reads the same one after the other.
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
}
