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
//! Joining a tie for every row is work that a few rows never make up for. So it
//! is not tried for them ([`MANY`]), and it may find no more than a part of what
//! the stage has done or is about to do ([`PART`]): a try that is given up then
//! costs that part, however many rows there are. Mostly it costs far less, as
//! what a few of the things link to ([`SAMPLE`]) tells about what all do.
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
use std::mem;
use std::pin::pin;
use std::sync::{Arc, Mutex};

/// How many rows a stage joins as it is planned before it asks how many the
/// read that is the same for each finds.
const ASKED: usize = 1;

/// How much a stage does again, in rows times what that read finds, before it
/// keeps any of it. It is some milliseconds.
const AGAIN: usize = 512;

/// How many rows a stage has joined, or has before it, when it first joins a tie
/// for all of them. To ask alone reads what is the same once more, which takes
/// about as long as a row does.
const MANY: usize = 32;

/// How many rows a stage has joined before it goes by how many more there will
/// be: a premise before it may leave few of them.
const TELLING: usize = 4;

/// The part of a stage's work, done or before it, that joining a tie for every
/// row may take.
const PART: usize = 4;

/// For how many of the rows a read is made first, to tell what it finds for all.
const SAMPLE: usize = 16;

/// What the stages of one evaluation may keep between them: rows, and bytes of
/// text and composites. A peer writes the rules, and there may be many.
#[derive(Clone)]
pub(super) struct Room(Arc<Mutex<Left>>);

#[derive(Clone, Copy)]
struct Left {
    rows: usize,
    weight: usize,
    /// Whether a stage reads what it may keep. Of the rules of a round that are
    /// read side by side one does at a time, so that no more is held of it than
    /// where one is read after another.
    choosing: bool,
}

impl Default for Room {
    fn default() -> Self {
        let Limit { joined, weight, .. } = Limit::kept();
        Room(Arc::new(Mutex::new(Left {
            rows: joined,
            weight,
            #[cfg(not(test))]
            choosing: false,
            #[cfg(test)]
            choosing: kept::others(),
        })))
    }
}

impl Room {
    fn left(&self) -> Left {
        *self.0.lock().expect("the room of an evaluation")
    }

    fn take(&self, rows: usize, weight: usize) {
        #[cfg(test)]
        kept::note(rows);
        let mut left = self.0.lock().expect("the room of an evaluation");
        left.rows = left.rows.saturating_sub(rows);
        left.weight = left.weight.saturating_sub(weight);
    }

    /// The leave to read what may be kept, until it is dropped. `None` while
    /// another stage has it.
    fn choosing(&self) -> Option<Choosing> {
        let mut left = self.0.lock().expect("the room of an evaluation");
        let free = !mem::replace(&mut left.choosing, true);
        free.then(|| Choosing(self.clone()))
    }
}

/// The leave of one stage to read what it may keep.
struct Choosing(Room);

impl Drop for Choosing {
    fn drop(&mut self) {
        // A poisoned lock is reported where the room is asked for.
        if let Ok(mut left) = self.0.0.lock() {
            left.choosing = false;
        }
    }
}

/// The rows a rule starts from: how many it has started from so far, and how many
/// are left of the round.
#[derive(Clone, Copy, Default)]
pub(super) struct Ahead {
    pub(super) started: usize,
    pub(super) left: usize,
}

impl Ahead {
    /// How many more rows a stage will join that has joined `reached`, if as many
    /// of those left come to it as did so far.
    fn of(self, reached: usize) -> usize {
        self.left.saturating_mul(reached.min(self.started)) / self.started.max(1)
    }
}

/// The reads of a stage that are the same for each row, and how it goes about
/// them.
pub(super) struct Reused {
    /// The premises of the stage. Those up to and with `tie` are the ones that
    /// are joined once, in the order they are planned in.
    premises: Vec<Premise>,
    tie: usize,
    /// Whether the reads before the tie find its subject, so that the two are
    /// joined for every row.
    tied: bool,
    /// What a row binds before the stage.
    scope: Environment,
    /// The variable of the row that the premise at `tie` holds.
    by: Term<Any>,
    /// How many rows were joined as the stage is planned, and how many are to be
    /// before it is asked what can be kept: the first has read those blocks.
    asked: usize,
    ask: usize,
    /// How many rows a tie is to be joined for before that is tried: twice what
    /// the last try counted.
    many: usize,
    way: Way,
}

/// How a stage joins its next row.
enum Way {
    /// As it is planned, for now.
    Planned,
    /// As it is planned, to the end: a rule derives what would be read apart
    /// from the row, or it is of things that are no entities, or there is no
    /// room for it.
    AsPlanned,
    /// Out of the kept rows of the entity the row holds, where what the plan
    /// reads for it is at hand.
    Tied(Box<Tied>),
    /// By the premise that ties the row, where what it reads is at hand.
    Among(Box<Among>),
}

/// How a row is joined that holds what the subject of the premise that ties it
/// leads to.
struct Tied {
    /// The plan of that premise.
    tie: Conjunction,
    /// What is kept, by the entity the row holds.
    kept: Rows,
    /// The plan of the premises that are left, if any are.
    rest: Option<Conjunction>,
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

/// Whether one of `premises` finds a value for `name`.
fn found_by(premises: &[Premise], name: &str) -> bool {
    let of = |premise| Needs::of(premise).names().any(|own| own == name);
    premises.iter().any(of)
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
        if crate::concept::query::ZB_OFF.load(std::sync::atomic::Ordering::SeqCst) { return None; }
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
        let tied = subject(&premises[tie]).is_some_and(|name| found_by(&premises[..tie], &name));
        premises.extend(own);
        premises.extend(left);
        Some(Reused {
            premises,
            tie,
            tied,
            scope: scope.clone(),
            by,
            asked: 0,
            ask: ASKED,
            many: if crate::concept::query::ZB_LOW.load(std::sync::atomic::Ordering::SeqCst) { 1 } else { MANY },
            way: Way::Planned,
        })
    }

    /// Every row the stage yields from each of `partials`, `plan` being how it
    /// is planned.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn join<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        partials: Vec<Match>,
        ahead: Ahead,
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
                let choice = self.choose(split, plan, ahead, room, env, descent);
                if let Some(way) = Box::pin(choice).await? {
                    if matches!(way, Way::Tied(..) | Way::Among(_)) { crate::concept::query::ZB_NEARS.fetch_add(1, std::sync::atomic::Ordering::SeqCst); }
                    self.way = way;
                }
            }
            // Each is on the heap: a stage may read a recursion that reads another,
            // and what is polled for one is on the stack under the next.
            let run = |plan, partials| Box::pin(evaluate_stage(plan, partials, env, descent));
            let joined = Box::pin(self.reuse(plan, &partial, env, descent)).await?;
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
            Way::Tied(tied) => &tied.rest,
            Way::Among(among) => &among.rest,
        };
        let joined = match &self.way {
            // What is kept was at hand when it was read. What the tie reads for
            // the row may not be: it is read as planned then, beside what the
            // plan reads with it, or a later row waits for it alone.
            Way::Tied(tied) => {
                if at_hand(&tied.tie, iter::once(partial), env).await != Some(true) {
                    return Ok(None);
                }
                combined(partial, &self.by, &tied.kept)
            }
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
        // What is kept is bounded by its room, and what is joined with it is
        // counted as what a plan joins.
        for row in &joined {
            descent.hold(row).await;
        }
        // What is left is read under what the row found, which a merge does not
        // look at. A row that found nothing has nothing left to read, and is not
        // asked about: to tell whether its reads merge takes reads of its own.
        if !joined.is_empty() && rest.is_some() && plan.merges(partial, env).await {
            return Ok(None);
        }
        Ok(Some((joined, rest.as_ref())))
    }

    /// How the rows from here on are joined, once the stage has done enough
    /// again to tell and what tells it is at hand.
    async fn choose<'a, Env>(
        &mut self,
        split: &SplitRule,
        plan: &Conjunction,
        ahead: Ahead,
        room: &Room,
        env: &'a Env,
        descent: &Descent<'a>,
    ) -> Result<Option<Way>, EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let many = self.asked + ahead.of(self.asked);
        if self.asked < self.ask || (self.tied && (self.asked < if crate::concept::query::ZB_LOW.load(std::sync::atomic::Ordering::SeqCst) { 1 } else { TELLING } || many < self.many)) {
            return Ok(None);
        }
        let Some(_choosing) = room.choosing() else {
            return Ok(None);
        };
        // Tried again once there are twice the rows.
        self.ask = self.asked.saturating_mul(2);
        let nothing = Environment::new();
        let one = |at: usize, scope: &Environment| {
            plan_stage(split, vec![self.premises[at].clone()], scope).map(Conjunction::as_planned)
        };
        let first = one(0, &nothing)?;
        // The plan reads all of it for each row, a rule's too, unless it merges.
        let seed = Match::eager();
        let held = at_hand(&first, iter::once(&seed), env).await;
        match held {
            Some(false) => return Ok(None),
            None if plan.may_merge() => return Ok(Some(Way::AsPlanned)),
            _ => {}
        }
        let left = room.left().rows;
        let Some(mut rows) = up_to(&first, vec![seed], left, env, descent).await? else {
            return Ok(Some(Way::AsPlanned));
        };
        let finds = rows.len();
        let done = self.asked.saturating_mul(finds);
        if done < AGAIN && !crate::concept::query::ZB_LOW.load(std::sync::atomic::Ordering::SeqCst) {
            // As soon as it is that much.
            self.ask = AGAIN.div_ceil(finds.max(1)).max(self.ask);
            return Ok(None);
        }
        self.many = many.saturating_mul(2);
        let most = match self.tied {
            true => many.saturating_mul(finds) / PART.min(if crate::concept::query::ZB_LOW.load(std::sync::atomic::Ordering::SeqCst) { 1 } else { PART }),
            false => done,
        };
        let most = most.min(left);
        // Joined with what each of the others finds for them, and the tie where
        // it is read under them, while that is at hand.
        let mut binds = first.binds.clone();
        for at in 1..self.tie + usize::from(self.tied) {
            let next = one(at, &binds)?;
            if rows.len() > SAMPLE {
                let few = &rows[..SAMPLE];
                if at_hand(&next, few.iter(), env).await == Some(true) {
                    let share = most.saturating_mul(SAMPLE) / rows.len();
                    let found = up_to(&next, few.to_vec(), share, env, descent).await?;
                    if found.is_none() {
                        return Ok(None);
                    }
                }
            }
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
        if self.tied {
            let rest = self.rest(split, &binds)?;
            if rest.as_ref().is_some_and(Conjunction::may_merge) {
                return Ok(Some(Way::AsPlanned));
            }
            let tie = one(self.tie, &self.scope)?;
            let way = match keep(rows, &self.by, room) {
                Some(kept) => Way::Tied(Box::new(Tied { tie, kept, rest })),
                None => Way::AsPlanned,
            };
            return Ok(Some(way));
        }
        // Rows are paired by what they hold, and a read goes by what a value
        // equals: they are paired by one entity alone.
        let tie = &self.premises[self.tie];
        let found = |name: &str| found_by(&self.premises[..self.tie], name);
        let needs = Needs::of(tie);
        let mut shared = needs.names().filter(|name| found(name));
        let by = shared.next();
        let one_alone = shared.all(|other| Some(other) == by);
        let (Some(by), true, true) = (by, one_alone, subject(tie).as_deref() == self.by.name())
        else {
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

/// What stages kept, for tests.
#[cfg(test)]
pub(super) mod kept {
    use std::cell::{Cell, RefCell};

    thread_local! {
        static NOTED: RefCell<Vec<usize>> = const { RefCell::new(Vec::new()) };
        static OTHERS: Cell<bool> = const { Cell::new(false) };
    }

    /// Notes that a stage keeps `rows`.
    pub(super) fn note(rows: usize) {
        NOTED.with(|noted| noted.borrow_mut().push(rows));
    }

    /// How many rows each stage kept that kept any, since the last take.
    pub(in crate::concept::query::fixpoint) fn take() -> Vec<usize> {
        NOTED.with(|noted| noted.take())
    }

    /// Whether another stage reads what it may keep for as long as a read lasts.
    pub(super) fn others() -> bool {
        OTHERS.get()
    }

    /// Has another stage do so in each read on this thread from here on, or none.
    pub(in crate::concept::query::fixpoint) fn set_others(reads: bool) {
        OTHERS.set(reads);
    }
}
