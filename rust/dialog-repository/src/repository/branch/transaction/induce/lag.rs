//! What entered the branch since its rules last ran.
//!
//! A pull or a raw commit moves the head past the induction watermark, and
//! the next inducing instant catches its rules up over the difference. A
//! durable layer has no head and so no watermark of its own: the primary
//! points at its tree. So the primary at the watermark says which trees each
//! layer was at, and those are compared with the ones it is at now. A layer
//! the primary points where it did is not read.
//!
//! A commit that moves the watermark past what it did not run the rules over,
//! in a layer it does not read or one that does not read, leaves that owed
//! ([`OwedCell`](crate::repository::branch::induction::OwedCell)).
//!
//! The rules of a layer that does not read are left behind the others: at
//! the first commit at which it reads they take a turn of their own
//! ([`Turn`]), over what came since they last ran.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::future::{Future, poll_fn, ready};
use std::iter::once;
use std::mem::take;
use std::pin::pin;
use std::slice::from_ref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Edition, REVISION_ATTRIBUTE, RevisionRecord, Version};
use dialog_corpus::tree::{CorpusNode, fetch_spilled};
use dialog_corpus::{
    Cardinality, Change, Changes, Datum, DialogCorpusError, ENTITY_KEY_TAG, Entity, EntityKey,
    Fact, Instruction, Key, KeyViewConstruct, Relation, State, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::rule::statement::Reach;
use dialog_query::selection::Standing;
use dialog_search_tree::{Change as TreeChange, Prefetch, nodes};
use futures_util::TryStreamExt as _;
use futures_util::future::{Either, join, join_all, select, try_join, try_join_all, try_join3};

use super::later::{Later, Records, records};
use super::{
    Dispatch, DurableLayer, OverlayTriggers, Reads, RuleEnv, foresee, induction_ignores, lacking,
};
use crate::placement::{
    Declared, branch_tree_attr, declared, is_layer, layer_type_attr, memory_layer,
};
use crate::repository::archive::erased;
use crate::repository::branch::induction::{
    Asleep, Behind, Debt, Lagging, Mark, Missing, Outstanding, Owes, Owing, Stand,
};
use crate::repository::branch::transaction::withdraw::withdrawn_rules;
use crate::repository::branch::upgrade::moved_to;
use crate::repository::source::{Source, View};
use crate::rules::{derives_attr, on_attr, reads_attr, source_attr};
use crate::stack::durable::{
    Here, Local, Noting, Pointed, Unread, cell, claims as indexed, first_standing, judge,
    on_entity, read_claim, read_failure, tree_named, unreadable_claim,
};
use crate::{CommitError, Index, Revision, Routes, TreeEnv, TreeReference};

/// What entered the branch since the last inducing instant.
#[derive(Default)]
pub(super) struct Arrivals<'a> {
    /// The facts that entered (`Assert`) or left (`Retract`) each layer,
    /// the primary first.
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
    /// The other trees a layer that moved is pointed at, beside the one it
    /// is read at: two replicas moved it, and no merge has made one tree of
    /// theirs.
    pub(super) beside: Vec<(Entity, Source)>,
    /// The rules of every layer, where this resolved them.
    pub(super) rules: Option<Dispatch<'a>>,
    /// When each rule whose index row left a layer, or was dated anew
    /// there, was installed before.
    pub(super) dated: Vec<Install>,
    /// What was done in each layer after which of the facts that entered it.
    pub(super) later: Vec<(Entity, Later)>,
    /// What each layer that was behind the others and reads again is to
    /// run its rules over, the one least behind first.
    pub(super) turns: Vec<Turn>,
    /// The rules an upgrade moved again that run here already, and the
    /// entities whose bodies it moved to them: their rows install and
    /// withdraw nothing.
    pub(super) settled: BTreeSet<Entity>,
    /// What the rules do not run over in this commit.
    pub(super) owing: Outstanding,
    /// Where the rules stand that run with the others, before this commit:
    /// `None` where nothing keeps it.
    pub(super) stand: Option<Stand>,
}

impl Arrivals<'_> {
    /// Whether [`upgraded`] may find a rule: an index row of one entered the
    /// primary, or the commit may state one again.
    pub(super) fn may_move(&self, reads: Reads<'_>) -> bool {
        let primary = memory_layer();
        let rows = self.rows.iter().filter(|(layer, _)| *layer == primary);
        let (on, index) = (on_attr(), reads_attr());
        reads.restates
            || rows.flat_map(|(_, rows)| rows).any(|row| {
                matches!(row, Instruction::Assert(fact, _) if fact.the == on || fact.the == index)
            })
    }

    /// Forget what the rules that left the primary since the last commit were
    /// left owed. Those of a layer are told by what it holds ([`lag`]).
    fn leave(&mut self) {
        if self.owing.behind.is_empty() {
            return;
        }
        let (own, source) = (memory_layer(), source_attr());
        let rows = self.rows.iter().filter(|(layer, _)| *layer == own);
        let bodies = rows.flat_map(|(_, rows)| rows);
        let bodies = bodies.filter(|row| row.fact().the == source);
        let gone = withdrawn_rules(bodies.map(|row| {
            let fact = row.fact();
            (&fact.of, &fact.is, !matches!(row, Instruction::Retract(_)))
        }));
        if gone.is_empty() {
            return;
        }
        self.owing.restart(&own, &gone);
        for turn in &mut self.turns {
            let rules = turn.own.rules.as_mut();
            if let Some(rules) = rules.filter(|_| turn.own.layer == own) {
                rules.retain(|rule| !gone.contains(rule));
            }
        }
    }

    /// Read each layer of `beside` at those lines too.
    fn reads_beside(&mut self, beside: Vec<(Entity, Vec<Source>)>) {
        for (layer, sources) in beside {
            if !self.beside.iter().any(|(held, _)| *held == layer) {
                self.rules = None;
                let sources = sources.into_iter();
                let named = sources.map(|source| (layer.clone(), source));
                self.beside.extend(named);
            }
        }
    }
}

/// The layer, the rule, the `on:` entity it was indexed at, and when it was
/// installed there.
pub(super) type Install = (Entity, Entity, Entity, Standing);

/// What came since the rules `own` of a layer last ran, which it reads again
/// to run: `rows` and `dated` are as those of [`Arrivals`].
pub(super) struct Turn {
    pub(super) own: Asleep,
    /// Where they last ran.
    pub(super) stand: Stand,
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
    pub(super) dated: Vec<Install>,
    /// As [`Arrivals::later`].
    pub(super) later: Vec<(Entity, Later)>,
    /// The rules among them an upgrade moved since, and the entities they
    /// left.
    pub(super) moved: BTreeSet<Entity>,
    /// Whether the turn is of rules an upgrade moved, rather than of ones
    /// that waited for a layer or are of one that did not read.
    pub(super) upgraded: bool,
}

/// What entered or left the durable layers.
#[derive(Default)]
struct Entered<'a> {
    rows: Vec<(Entity, Vec<Instruction>)>,
    beside: Vec<(Entity, Source)>,
    rules: Option<Dispatch<'a>>,
    dated: Vec<Install>,
    later: Vec<(Entity, Later)>,
    owing: Vec<Owing>,
    /// The layers that stand at a tree whose difference does not read.
    passed: Vec<Entity>,
}

/// `dated`, the installs that left `layer`, by the layer.
fn within(layer: &Entity, dated: Vec<Dated>) -> impl Iterator<Item = Install> {
    let dated = dated.into_iter();
    dated.map(|(rule, key, at)| (layer.clone(), rule, key, at))
}

/// What entered or left one durable layer, the lines at the other trees it
/// is pointed at, the installs that left it, and what was done in it after
/// what.
type Received = (Vec<Instruction>, Vec<Source>, Vec<Dated>, Later);

/// A rule, the `on:` entity it is indexed at, and when it was installed
/// there.
type Dated = (Entity, Entity, Standing);

/// What differs between two trees.
#[derive(Default)]
struct Difference {
    /// The facts that entered or left, but for the version-control records.
    rows: Vec<Instruction>,
    /// The installs that left.
    left: Vec<Dated>,
    /// The index rows that entered, each a rule and where it is indexed.
    entered: Vec<(Entity, Entity)>,
    /// The entities whose pointer to a tree differs.
    repointed: BTreeSet<Entity>,
    /// What was done after which of the facts that entered.
    later: Later,
    /// Whether that asks for the history, which is not read.
    unread: bool,
    /// Whether the history is read.
    told: bool,
}

/// A durable layer the primary points at a tree the rules have not run over.
struct Moved<'d> {
    durable: &'d DurableLayer,
    /// The trees they did run over, and what this replica wrote since.
    ran: Debt,
    /// Whether a claim of its pointer that reads is such a tree.
    reads: bool,
    /// Whether one that does not read is.
    unread: bool,
}

impl Moved<'_> {
    /// What is owed once the rules ran over the claims that read, or, where
    /// `caught_up` is false, over none.
    fn owing(self, caught_up: bool) -> Option<Owing> {
        if caught_up && !self.unread {
            return None;
        }
        let stands = stands(self.durable);
        let debt = match caught_up {
            true => {
                let unread = unread(self.durable).into_iter();
                let unread = unread.map(|claim| claim.tree.clone()).collect();
                self.ran.caught_up(stands.clone(), unread)
            }
            false => self.ran,
        };
        Some(Owing {
            debt,
            caught_up,
            stands,
        })
    }
}

/// The watermark lag: every fact that entered or left the primary, and
/// each durable layer of `reads`, between the induction watermark and the
/// current head. Empty when the watermark is at the head (the steady
/// state: the previous inducing instant advanced it), and always empty for
/// a snapshot: a snapshot's head moves only through its own transactions,
/// every one of which induces, so nothing can slip past.
///
/// A `None` watermark (this replica has never induced) adopts the
/// current head *without* catch-up: induction is fire-forward: a
/// newly installed rule does not fire retroactively over existing
/// state, and neither does a newly adopted engine over an existing
/// branch. Reserved-namespace facts (`dialog.*` version-control
/// records, which every commit writes) are excluded from the lag, so
/// catching up over N commits stimulates rules with the *data* those
/// commits changed, not their bookkeeping.
///
/// The primary and the layers are read together, so a layer that moved
/// puts none of its reads behind the primary's.
pub(super) async fn arrivals<'a, Env: RuleEnv>(
    view: &View<'a>,
    reads: Reads<'a>,
    changes: &Changes,
    env: &Env,
) -> Result<Arrivals<'a>, CommitError> {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return Ok(Arrivals::default());
    };
    let owed = branch.owed();
    let mark = owed.beside(branch.induction_cell(), Some(head), env);
    let Some((watermark, owes)) = mark.await? else {
        // Never induced: adopt the head, fire-forward only.
        let now = Stand {
            at: head.clone(),
            owed: Vec::new(),
        };
        let mut arrivals = Arrivals::default();
        let left = reads.durables.iter().filter(|durable| in_part(durable));
        for durable in left {
            let archive = ArchiveScope::new(branch.subject());
            let lag = lag(
                view, reads, changes, durable, true, None, &now, head, &archive, env,
            );
            let (lagging, _) = Box::pin(lag).await?;
            arrivals.owing.behind.push(lagging);
        }
        arrivals.stand = reads.stacked.then_some(now);
        return Ok(arrivals);
    };
    let still = watermark.tree == head.tree;
    if still && owes.is_empty() && !reads.durables.iter().any(in_part) {
        return Ok(Arrivals {
            stand: reads.stacked.then(|| Stand {
                at: watermark,
                owed: Vec::new(),
            }),
            ..Arrivals::default()
        });
    }
    let Owes {
        layers: owed,
        behind,
        moved,
    } = owes;
    let archive = ArchiveScope::new(branch.subject());
    let store = erased(env);
    let primary = async {
        if still {
            return Ok(Difference::default());
        }
        // Where no rule runs, nothing asks what was done after what.
        let rules = async {
            let rules = Dispatch::over(view.clone(), reads.composite, env).await?;
            let runs = rules.watches() || !OverlayTriggers::scan(changes).on.is_empty();
            Ok(runs.then_some(rules))
        };
        let trees = Trees {
            archive: &archive,
            then: Some(&watermark.tree),
            now: &head.tree,
            earlier: &store,
            store,
        };
        let failed = |error: CommitError| {
            CommitError::Induction(format!("watermark diff: {}", read_failure(&error)))
        };
        let (mut difference, rules) = trees.difference(rules).await.map_err(failed)?;
        if let Some(rules) = rules.filter(|_| difference.unread) {
            // Where it waits for the network, what the effects read is read
            // beside it, and they find it held. What fails there is left to
            // the firing, which reads it.
            let asked = Routes::of(env).asked();
            let begun = AtomicBool::new(false);
            let arrived = once((memory_layer(), &difference.rows));
            let foreseen = Box::pin(async {
                asked.await;
                begun.store(true, Ordering::Relaxed);
                let arrived = beyond(arrived, &[]);
                foresee(&rules, reads, changes, arrived, None, env).await
            });
            // The history is polled first, so the poll in which it asks
            // starts the other.
            let records = match select(Box::pin(trees.records()), foreseen).await {
                Either::Left((records, foreseen)) => {
                    if begun.load(Ordering::Relaxed) {
                        let _ = foreseen.await;
                    }
                    records
                }
                Either::Right((_, records)) => records.await,
            };
            difference.later.replacing(records.map_err(failed)?);
            (difference.unread, difference.told) = (false, true);
        }
        Ok(trees.settled(difference))
    };
    if !reads.stacked {
        // The rules of the primary that wait for a layer do so here too, as
        // this commit reads none.
        let left = |behind: Behind| Lagging {
            asleep: (behind.layer == memory_layer()).then(|| behind.asleep()),
            behind,
            ran: Vec::new(),
        };
        let primary = Box::pin(primary).await?;
        let dated = installs(from_ref(&primary));
        let owing = Box::pin(left_owed(
            owed,
            primary.repointed,
            (&watermark.tree, &head.tree),
            &archive,
            store,
        ));
        let mut arrivals = Arrivals {
            rows: vec![(memory_layer(), primary.rows)],
            later: vec![(memory_layer(), primary.later)],
            dated: within(&memory_layer(), dated).collect(),
            owing: Outstanding {
                layers: owing.await?,
                behind: behind.into_iter().map(left).collect(),
                moved: moved
                    .into_iter()
                    .map(|late| {
                        (
                            late.rules,
                            late.owed.into_iter().map(Owing::still).collect(),
                        )
                    })
                    .collect(),
                ..Outstanding::default()
            },
            ..Arrivals::default()
        };
        arrivals.leave();
        return Ok(arrivals);
    }
    let now = Stand {
        at: watermark.clone(),
        owed,
    };
    // A layer behind that the stack does not hold any more has no rules.
    let mut behind: BTreeMap<Entity, Behind> = behind
        .into_iter()
        .map(|behind| (behind.layer.clone(), behind))
        .collect();
    let mut waited = behind.remove(&memory_layer());
    // Rules that wait for what no store answered are told apart below, by what
    // came in.
    let lacks = |mark: &Mark| mark.lacks.is_some();
    let mut starved = waited.take_if(|behind| behind.marks.iter().any(lacks));
    let since = Since {
        watermark: (!still).then_some(&watermark.tree),
        owed: &now.owed,
    };
    let entered = layers(view, reads, changes, since, &archive, env);
    // What the rules of the primary that waited run over is read beside what
    // the others do, so catching up puts none of its reads behind theirs.
    let waiting = async {
        match waited {
            Some(behind) => {
                let resumed = resumed(view, reads, changes, behind, &now, head, &archive, env);
                Box::pin(resumed).await.map(Some)
            }
            None => Ok(None),
        }
    };
    // Boxed, so a commit nothing arrived before does not carry it.
    let reading = Box::pin(try_join3(primary, entered, waiting));
    let (primary, mut entered, mut lagging) = reading.await?;
    let dated = installs(from_ref(&primary));
    entered.dated.extend(within(&memory_layer(), dated));
    entered.rows.insert(0, (memory_layer(), primary.rows));
    for behind in starved.iter_mut().chain(behind.values_mut()) {
        let rows = &entered.rows;
        // Boxed, as few commits have one.
        Box::pin(wake(
            view, reads, changes, rows, behind, head, &archive, env,
        ))
        .await?;
    }
    if let Some(behind) = starved {
        let going_on = resumed(view, reads, changes, behind, &now, head, &archive, env);
        lagging = Some(Box::pin(going_on).await?);
    }
    entered.later.push((memory_layer(), primary.later));
    let mut arrivals = Arrivals {
        rows: entered.rows,
        beside: entered.beside,
        rules: entered.rules,
        dated: entered.dated,
        later: entered.later,
        turns: Vec::new(),
        settled: BTreeSet::new(),
        owing: Outstanding {
            layers: entered.owing,
            ..Outstanding::default()
        },
        stand: None,
    };
    let own = memory_layer();
    for late in moved {
        let stand = Stand {
            at: watermark.clone(),
            owed: late.with(&now.owed),
        };
        let turned = turn(
            view,
            reads,
            changes,
            &late.rules,
            &stand,
            &own,
            head,
            &archive,
            env,
        );
        // Boxed, as few commits have one.
        match Box::pin(turned).await? {
            Turned::Joins => {}
            Turned::Waits => {
                let owing = late.owed.into_iter().map(Owing::still).collect();
                arrivals.owing.moved.push((late.rules, owing));
            }
            Turned::Runs {
                mut turn,
                owing,
                beside,
            } => {
                turn.moved = late.rules.clone();
                turn.upgraded = true;
                arrivals.owing.moved.push((late.rules, owing));
                arrivals.reads_beside(beside);
                arrivals.turns.push(*turn);
            }
        }
    }
    if behind.is_empty()
        && lagging.is_none()
        && entered.passed.is_empty()
        && !reads.durables.iter().any(in_part)
    {
        arrivals.stand = Some(now);
        return Ok(arrivals);
    }

    let mut lags = Vec::new();
    for durable in reads.durables {
        let behind = behind.remove(&durable.layer);
        let received = !entered.passed.contains(&durable.layer);
        if behind.is_some() || in_part(durable) || !received {
            // Boxed, so an ordinary commit does not carry it.
            lags.push(Box::pin(lag(
                view, reads, changes, durable, received, behind, &now, head, &archive, env,
            )));
        }
    }
    let mut caught = Vec::new();
    if let Some((lagging, turns)) = lagging {
        arrivals.owing.behind.push(lagging);
        caught.extend(turns);
    }
    for (lagging, turns) in try_join_all(lags).await? {
        arrivals.owing.behind.push(lagging);
        caught.extend(turns);
    }
    // A rule two layers hold ran last with the one least behind.
    caught.sort_by_key(|caught| Reverse(caught.at));
    for Caught { turn, beside, .. } in caught {
        arrivals.reads_beside(beside);
        arrivals.turns.push(*turn);
    }
    arrivals.stand = Some(now);
    arrivals.leave();
    Ok(arrivals)
}

/// Whether no claim of the pointer of `durable` reads, so its rules cannot
/// run.
fn away(durable: &DurableLayer) -> bool {
    durable.revision.is_none() && !unread(durable).is_empty()
}

/// Whether a claim of the pointer of `durable` does not read, so the rules
/// it alone holds cannot run.
fn in_part(durable: &DurableLayer) -> bool {
    !unread(durable).is_empty()
}

/// The trees the claims of `durable` that read name.
fn stands(durable: &DurableLayer) -> Vec<TreeReference> {
    let claims = claims(durable).into_iter();
    claims.map(|claim| claim.tree).collect()
}

/// The rules `durable` holds at the claims that read, by the index that
/// starts them, and whether that is known of each: a claim may read no
/// further than its root.
async fn holds(
    durable: &DurableLayer,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<(BTreeSet<Entity>, bool), CommitError> {
    let on = on_attr();
    let local = Local(store);
    let held = try_join_all(claims(durable).into_iter().map(async |claim| {
        let error = match indexed(archive, &claim.tree, &on, None, store).await {
            Ok(held) => return Ok(Ok(held)),
            Err(error) => error,
        };
        let locally = async { Ok(indexed(archive, &claim.tree, &on, None, &local).await?) };
        judge(error.into(), locally).await
    }));
    let mut holds = BTreeSet::new();
    let mut known = true;
    for held in held.await? {
        match held {
            Ok(held) => holds.extend(held.into_iter().map(|(rule, _, _)| rule)),
            Err(why) => {
                pass_over(&durable.layer, &why);
                known = false;
            }
        }
    }
    Ok((holds, known))
}

/// The lines of `durable` at the claims that read but the one it stands at.
async fn others(
    durable: &DurableLayer,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Vec<Source>, CommitError> {
    let stands = durable.revision.as_ref().map(|revision| &revision.tree);
    let others = claims(durable).into_iter();
    let others = others.filter(|claim| Some(&claim.tree) != stands);
    let read = try_join_all(others.map(async |claim| read_claim(archive, &claim, store).await));
    // A claim that does not read is left as it is.
    let read = read.await?.into_iter().flatten();
    Ok(read
        .map(|revision| durable.view_at(Some(&revision)).to_source())
        .collect())
}

/// Rules of a layer that catch up: the turn they take, the lines beside it,
/// and when they last ran.
struct Caught {
    at: Edition,
    turn: Box<Turn>,
    beside: Vec<(Entity, Vec<Source>)>,
}

/// How this commit goes on with the rules of `durable`, which do not all
/// stand where the others do (`behind`), or not all read.
///
/// A rule is known by its name, so each runs over what came since it ran
/// itself, whichever tree of the layer holds it and whatever else is away.
/// One that no claim that reads holds waits for one that does.
///
/// None of them runs where what the layer received does not read.
#[allow(clippy::too_many_arguments)]
async fn lag<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    durable: &DurableLayer,
    received: bool,
    behind: Option<Behind>,
    now: &Stand,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<(Lagging, Vec<Caught>), CommitError> {
    let layer = &durable.layer;
    let lagged = behind.is_some();
    let mut behind = behind.unwrap_or_else(|| Behind::level(layer.clone()));
    behind.settle(now);
    let (holds, known) = match away(durable) {
        true => Default::default(),
        false => holds(durable, archive, erased(env)).await?,
    };
    if away(durable) || !received {
        let none = !lagged && known && !in_part(durable) && holds.is_empty();
        let lagging = Lagging {
            behind: match none {
                true => behind,
                false => behind.stays(now),
            },
            ran: Vec::new(),
            asleep: Some(Asleep {
                layer: layer.clone(),
                rules: None,
            }),
        };
        return Ok((lagging, Vec::new()));
    }

    let in_part = !known || in_part(durable);
    let unnamed: BTreeSet<Entity> = holds
        .iter()
        .filter(|rule| !behind.names(rule))
        .cloned()
        .collect();
    let mut left = Behind::level(layer.clone());
    let marks = free(&mut behind);
    left.marks = take(&mut behind.marks);
    if !in_part {
        for mark in &mut left.marks {
            mark.rules.retain(|rule| holds.contains(rule));
        }
        left.marks.retain(|mark| !mark.rules.is_empty());
    }
    let mut asleep = left.asleep().rules.unwrap_or_default();
    let mut catching: Vec<(BTreeSet<Entity>, Stand)> = Vec::new();
    // A rule that no claim holds any more, where all of them read, is gone.
    let part = |left: &mut Behind, rules: BTreeSet<Entity>, stand: &Stand| {
        let (held, away) = rules.into_iter().partition(|rule| holds.contains(rule));
        if in_part {
            left.mark(away, stand.clone());
        }
        held
    };
    for mark in marks {
        let held = part(&mut left, mark.rules, &mark.stand);
        catching.push((held, mark.stand));
    }
    left.level = part(&mut left, behind.level, now);
    match &behind.rest {
        Some(stand) => catching.push((unnamed, stand.clone())),
        None => left.level.extend(unnamed),
    }
    if in_part {
        left.rest = Some(behind.rest.unwrap_or_else(|| now.clone()));
    }

    catching.retain(|(rules, _)| !rules.is_empty());
    let turns = catching.into_iter().map(async |(rules, stand)| {
        let turn = turn(
            view, reads, changes, &rules, &stand, layer, head, archive, env,
        );
        Ok::<_, CommitError>((turn.await?, rules, stand))
    });
    let mut ran = Vec::new();
    let mut caught = Vec::new();
    for (turned, rules, stand) in try_join_all(turns).await? {
        match turned {
            Turned::Joins => left.level.extend(rules),
            Turned::Waits => {
                asleep.extend(rules.iter().cloned());
                left.mark(rules, stand);
            }
            Turned::Runs {
                turn,
                owing,
                beside,
            } => {
                ran.push((rules, owing));
                caught.push(Caught {
                    at: stand.at.edition,
                    turn,
                    beside,
                });
            }
        }
    }
    // A rule that catches up may be held at a tree the layer does not stand
    // at, which is read only beside it.
    if let Some(first) = caught.first_mut()
        && !durable.contested.is_empty()
        && !first.beside.iter().any(|(beside, _)| beside == layer)
    {
        let sources = others(durable, archive, erased(env)).await?;
        first.beside.push((layer.clone(), sources));
    }
    let lagging = Lagging {
        behind: left,
        ran,
        asleep: (!asleep.is_empty()).then(|| Asleep {
            layer: layer.clone(),
            rules: Some(asleep),
        }),
    };
    Ok((lagging, caught))
}

/// The marks of the rules of `behind` that may run, taken out of it. The ones
/// that wait for what no store answered stay in it.
fn free(behind: &mut Behind) -> Vec<Mark> {
    let marks = take(&mut behind.marks).into_iter();
    let (waits, runs) = marks.partition(|mark| mark.lacks.is_some());
    behind.marks = waits;
    runs
}

/// Free the rules of `behind` that wait for what no store answered, where they
/// can run now: what they lack is held here, or what they do reads without it.
///
/// Nothing here asks a remote. The second is tried over the local store alone,
/// and only where some of what they lack is held now, or `changes` or
/// `arrived`, what came into each layer since the last commit, touches what
/// they read: a fact retracted or replaced may leave them with nothing to ask
/// for, and so may a rule installed or withdrawn. The commit after tries once
/// more ([`Lack::again`]). What does not read there either they wait for too.
#[allow(clippy::too_many_arguments)]
async fn wake<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    arrived: &[(Entity, Vec<Instruction>)],
    behind: &mut Behind,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<(), CommitError> {
    let Some(state) = reads.state else {
        return Ok(());
    };
    // Where a layer does not read, they wait for it whatever else they lack.
    let blocked = reads.durables.iter().any(|it| it.blocked.is_some());
    if blocked || behind.marks.iter().all(|mark| mark.lacks.is_none()) {
        return Ok(());
    }
    let mut touched = None;
    for mut mark in take(&mut behind.marks) {
        if let Some(mut lack) = mark.lacks.take() {
            let held = lack.blocks.iter();
            let held = held.map(|missing| state.holds(missing, erased(env)));
            let mut held = join_all(held).await.into_iter();
            let lacked = lack.blocks.len();
            lack.blocks.retain(|_| held.next() != Some(true));
            if !lack.blocks.is_empty() {
                if touched.is_none() {
                    touched = Some(touches(view, reads, changes, arrived, env).await?);
                }
                let feeds = touched
                    .as_ref()
                    .is_some_and(|(it, rules)| *rules || !it.is_disjoint(&lack.reads));
                let again = feeds || lack.again || lack.blocks.len() < lacked;
                lack.again = feeds;
                let layer = &behind.layer;
                let tried = async {
                    let tried = tried(view, reads, changes, &mark, layer, head, archive, env);
                    match again {
                        true => Box::pin(tried).await.map(|()| true),
                        false => Ok(false),
                    }
                };
                mark.lacks = match tried.await {
                    Ok(true) => None,
                    Ok(false) => Some(lack),
                    Err(error) => {
                        tracing::debug!(
                            layer = %behind.layer,
                            %error,
                            "effects that wait for a block do not read without it"
                        );
                        let next = lacking(&reads, changes, &error, false, erased(env)).await;
                        let known = |next: &Missing| lack.blocks.contains(next);
                        lack.blocks.extend(next.filter(|next| !known(next)));
                        Some(lack)
                    }
                };
            }
        }
        behind.mark_moved(mark.rules, mark.stand, mark.moved, mark.lacks);
    }
    Ok(())
}

/// What `changes` and `arrived` touch, as the rule indexes name it, with what
/// is derived from that, and whether they install or withdraw a rule.
async fn touches<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    arrived: &[(Entity, Vec<Instruction>)],
    env: &Env,
) -> Result<(BTreeSet<Entity>, bool), CommitError> {
    let written = changes.iter().map(|(_, the, _)| the.clone());
    let layered = changes.iter_in().map(|(_, _, the, _)| the.clone());
    let written = written.chain(layered);
    let came = arrived.iter().flat_map(|(_, rows)| rows);
    let came = came.map(|row| row.fact().the.clone());
    let mut touched: BTreeSet<Reach> = written.chain(came).map(Reach::Relation).collect();
    // What a rule that goes derived is not told from the relations it wrote,
    // and an effect that goes has nothing to wait for.
    let source = Reach::Relation(source_attr());
    let rules = touched.contains(&source);
    let dispatch = Dispatch::over(view.clone(), reads.composite, env).await?;
    let overlay = OverlayTriggers::scan(changes);
    dispatch
        .expand_through_deduction(&mut touched, &mut BTreeSet::new(), &overlay, env)
        .await?;
    Ok((touched.iter().flat_map(Reach::probes).collect(), rules))
}

/// Make the reads the rules of `mark` make once they run, over the local store
/// alone, and drop what they find.
#[allow(clippy::too_many_arguments)]
async fn tried<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    mark: &Mark,
    layer: &Entity,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<(), CommitError> {
    let here = Here(env);
    let turn = turn(
        view,
        reads,
        changes,
        &mark.rules,
        &mark.stand,
        layer,
        head,
        archive,
        &here,
    );
    let Turned::Runs { turn, .. } = turn.await? else {
        return Ok(());
    };
    let lines = Dispatch::over(view.clone(), reads.composite, &here).await?;
    foresee(&lines, reads, changes, turn.rows, Some(&mark.rules), &here).await
}

/// How this commit goes on with the rules of the primary that met a layer
/// that did not read (`behind`): they wait while one does not, and then run
/// over what came since they last ran.
#[allow(clippy::too_many_arguments)]
async fn resumed<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    mut behind: Behind,
    now: &Stand,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<(Lagging, Vec<Caught>), CommitError> {
    behind.settle(now);
    if reads.durables.iter().any(|it| it.blocked.is_some()) {
        let lagging = Lagging {
            asleep: Some(behind.asleep()),
            behind,
            ran: Vec::new(),
        };
        return Ok((lagging, Vec::new()));
    }
    let layer = memory_layer();
    let turns = free(&mut behind).into_iter();
    let turns = turns.map(async |mark| {
        let Mark {
            rules,
            stand,
            moved,
            ..
        } = mark;
        let turn = turn(
            view, reads, changes, &rules, &stand, &layer, head, archive, env,
        );
        let mut turned = turn.await?;
        if let Turned::Runs { turn, .. } = &mut turned {
            turn.moved = moved.clone();
            // What fails here is left to the firing, which reads it.
            let rows = turn.rows.iter().map(|(layer, rows)| (layer.clone(), rows));
            let rows = beyond(rows, &[]);
            if let Ok(lines) = Dispatch::over(view.clone(), reads.composite, env).await {
                let foreseen = foresee(&lines, reads, changes, rows, Some(&rules), env);
                let _ = Box::pin(foreseen).await;
            }
        }
        Ok::<_, CommitError>((turned, rules, stand, moved))
    });
    let mut ran = Vec::new();
    let mut caught = Vec::new();
    // They fire, and a firing reads one thing after another. Where the commit
    // writes is read beside that, so that the write waits for none of it.
    let landing = landing(view, changes, env);
    let (turns, ()) = join(try_join_all(turns), landing).await;
    for (turned, rules, stand, moved) in turns? {
        match turned {
            Turned::Joins => {}
            Turned::Waits => behind.mark_moved(rules, stand, moved, None),
            Turned::Runs {
                turn,
                owing,
                beside,
            } => {
                ran.push((rules, owing));
                caught.push(Caught {
                    at: stand.at.edition,
                    turn,
                    beside,
                });
            }
        }
    }
    let lagging = Lagging {
        asleep: (!behind.marks.is_empty()).then(|| behind.asleep()),
        behind,
        ran,
    };
    Ok((lagging, caught))
}

/// How rules that were behind the others go on.
enum Turned {
    /// With the others: what came since they ran is not to be told.
    Joins,
    /// Behind them still: what came since does not read.
    Waits,
    /// They run over `turn`, and are left `owing`.
    Runs {
        turn: Box<Turn>,
        owing: Vec<Owing>,
        beside: Vec<(Entity, Vec<Source>)>,
    },
}

/// What came since `rules` of `layer`, one that reads or the primary, last ran
/// at `stand`, up to `head`.
///
/// A tree of the primary or of a layer the rules ran over that is gone tells
/// nothing of what came since, as in [`layers`].
#[allow(clippy::too_many_arguments)]
async fn turn<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    rules: &BTreeSet<Entity>,
    stand: &Stand,
    layer: &Entity,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Turned, CommitError> {
    let store = erased(env);
    let local = Local(store);
    let then = &stand.at.tree;
    let still = *then == head.tree;
    let gone = AtomicBool::new(false);
    let before = Noting { store, gone: &gone };
    let since = Since {
        watermark: (!still).then_some(then),
        owed: &stand.owed,
    };
    let primary = async {
        match still {
            true => Ok(Difference::default()),
            false => difference(archive, Some(then), &head.tree, (&before, store)).await,
        }
    };
    // Read together. What the primary says of a tree that is gone comes first.
    let entered = layers(view, reads, changes, since, archive, env);
    let (primary, entered) = join(primary, entered).await;
    let primary = match primary {
        Ok(difference) => difference,
        Err(error) if gone.load(Ordering::Relaxed) && unreadable_claim(&error) => {
            tracing::warn!(
                layer = %layer,
                reason = %read_failure(&error),
                "the tree the rules of a layer last ran at is gone: what came since fires none of them"
            );
            return Ok(Turned::Joins);
        }
        Err(error) => {
            let locally = difference(archive, Some(then), &head.tree, (&local, &local));
            match judge(error, locally).await? {
                Ok(difference) => difference,
                Err(why) => {
                    pass_over(layer, &why);
                    return Ok(Turned::Waits);
                }
            }
        }
    };
    let entered = entered?;
    if entered.passed.contains(layer) {
        return Ok(Turned::Waits);
    }
    let mut dated = entered.dated;
    dated.extend(within(&memory_layer(), installs(from_ref(&primary))));
    let mut rows = vec![(memory_layer(), primary.rows)];
    rows.extend(entered.rows);
    // What this commit retracts wakes nothing, and firing over it would ask
    // for what only it needed.
    for (layer, rows) in &mut rows {
        let named = (*layer != memory_layer()).then_some(&*layer);
        rows.retain(|row| {
            let fact = row.fact();
            let last = changes.cell(named, &fact.the, &fact.of).last();
            !matches!(last, Some(Change::Retract(is)) if *is == fact.is)
        });
    }
    let mut later = entered.later;
    later.push((memory_layer(), primary.later));
    let mut beside: Vec<(Entity, Vec<Source>)> = Vec::new();
    for (layer, source) in entered.beside {
        match beside.iter_mut().find(|(held, _)| *held == layer) {
            Some((_, sources)) => sources.push(source),
            None => beside.push((layer, vec![source])),
        }
    }
    let own = Asleep {
        layer: layer.clone(),
        rules: Some(rules.clone()),
    };
    Ok(Turned::Runs {
        turn: Box::new(Turn {
            own,
            stand: stand.clone(),
            rows,
            dated,
            later,
            moved: BTreeSet::new(),
            upgraded: false,
        }),
        owing: entered.owing,
        beside,
    })
}

/// Give the rules an upgrade moved a turn of their own, over what came since
/// the release that stored them last ran them here.
///
/// A rule that arrives, by this commit where it is an upgrade's or by a pull,
/// was moved where the replica held a body the upgrade moves to it
/// ([`moved_to`]) when the earlier release stopped. Meanwhile that body was
/// inert here, whatever commits moved the mark. Whether it leaves as the rule
/// arrives does not tell: a peer still on the earlier release installs it
/// again. One the replica did not hold there was never run here: it is left to
/// be installed, as any rule that arrives.
///
/// A rule the replica held at the mark has run here, and is moved again where
/// such a peer brought its old body back. It has no turn, and runs with the
/// others ([`Arrivals::settled`]).
pub(super) async fn upgraded<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    arrivals: &mut Arrivals<'_>,
    env: &Env,
) -> Result<(), CommitError> {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return Ok(());
    };
    let (primary, on, index) = (memory_layer(), on_attr(), reads_attr());
    let source = source_attr();
    let indexes = |fact: &Fact| fact.the == on || fact.the == index;
    let mut left: Vec<&Fact> = Vec::new();
    let mut entered: BTreeSet<&Entity> = BTreeSet::new();
    // Those whose index rows left as they arrived: held at the mark.
    let mut again: BTreeSet<&Entity> = BTreeSet::new();
    let arrived = arrivals.rows.iter().filter(|(layer, _)| *layer == primary);
    for row in arrived.flat_map(|(_, rows)| rows) {
        match row {
            Instruction::Retract(fact) if fact.the == source => left.push(fact),
            Instruction::Retract(fact) if indexes(fact) => {
                again.insert(&fact.of);
            }
            Instruction::Assert(fact, _) if indexes(fact) => {
                entered.insert(&fact.of);
            }
            _ => {}
        }
    }
    entered.retain(|rule| !again.contains(rule));
    let staged = reads.restates.then(|| changes.clone().into_instructions());
    let staged: Vec<Instruction> = staged.into_iter().flatten().collect();
    let mut restated: BTreeSet<&Entity> = BTreeSet::new();
    for row in &staged {
        match row {
            Instruction::Retract(fact) if fact.the == source => left.push(fact),
            Instruction::Assert(fact, _) if indexes(fact) => {
                restated.insert(&fact.of);
            }
            _ => {}
        }
    }
    if entered.is_empty() && restated.is_empty() {
        return Ok(());
    }
    // The bodies that leave, by the rule each moves to. One written again
    // under its own entity is dated anew, not moved.
    let mut leaves: BTreeMap<Entity, BTreeSet<Entity>> = BTreeMap::new();
    for fact in left {
        if let Value::Bytes(body) = &fact.is
            && let Some(to) = moved_to(body).filter(|to| *to != fact.of)
        {
            leaves.entry(to).or_default().insert(fact.of.clone());
        }
    }

    let archive = ArchiveScope::new(branch.subject());
    let store = erased(env);
    let local = Local(store);
    // The rules ran up to a head the cell names, wherever the mark stands.
    let named = branch.owed().goes_on(branch.induction_cell(), head);
    let mark = branch.induction_cell().content().filter(|_| !named);
    let ran = mark.map_or_else(|| head.tree.clone(), |mark| mark.tree);
    let mut settled = BTreeSet::new();
    let mut settle = |rule: &Entity| {
        settled.extend(leaves.get(rule).into_iter().flatten().cloned());
    };
    again.iter().for_each(|rule| settle(rule));
    let held = restated.iter().map(async |rule| {
        let held = on_entity(&archive, &ran, &source, rule, store).await;
        held.map(|held| (*rule, !held.is_empty()))
    });
    let mut runs = Vec::new();
    for (rule, held) in try_join_all(held).await? {
        match held {
            true => {
                settle(rule);
                runs.push(rule.clone());
            }
            false => {
                entered.insert(rule);
            }
        }
    }
    settled.extend(runs);
    let entered: BTreeSet<Entity> = entered.into_iter().cloned().collect();
    arrivals.settled = settled;
    if entered.is_empty() {
        return Ok(());
    }

    let then = match branch.owed().inherited(env).await? {
        Some(inherited) => inherited.at,
        None => Some(ran.clone()),
    };
    let Some(at) = &then else {
        return Ok(());
    };
    let known = branch.owed().clear().moves(at);
    let mut told = true;
    let held = match known {
        Some(known) => known,
        None => {
            let read = match indexed(&archive, at, &source, None, store).await {
                Ok(read) => Ok(read),
                Err(error) => {
                    let locally = async { Ok(indexed(&archive, at, &source, None, &local).await?) };
                    judge(error.into(), locally).await?
                }
            };
            match read {
                Ok(bodies) => {
                    let mut held: BTreeMap<Entity, BTreeSet<Entity>> = BTreeMap::new();
                    for (of, is, _) in bodies {
                        if let Value::Bytes(body) = &is
                            && let Some(to) = moved_to(body).filter(|to| *to != of)
                        {
                            held.entry(to).or_default().insert(of);
                        }
                    }
                    let held = Arc::new(held);
                    branch.owed().clear().set_moves(at.clone(), held.clone());
                    held
                }
                // What was held there is not to be told: a rule whose old
                // body leaves as it arrives was moved.
                Err(why) => {
                    tracing::warn!(
                        reason = %why.reason,
                        "the rules an earlier release left do not read, and one an upgrade moved is told by what it leaves"
                    );
                    told = false;
                    Arc::new(leaves)
                }
            }
        }
    };
    let mut rules = BTreeSet::new();
    let mut entities = BTreeSet::new();
    // Where the rules last ran with no body of one, it was withdrawn since,
    // and is new here.
    let ran = (*at != ran).then_some(&ran);
    let moved = entered.into_iter().filter_map(|rule| {
        let olds = held.get(&rule)?;
        Some((rule, olds))
    });
    let moved = moved.map(async |(rule, olds)| {
        let Some(ran) = ran else {
            return Ok((rule, olds, true));
        };
        let bodies = olds
            .iter()
            .map(|old| on_entity(&archive, ran, &source, old, store));
        let bodies = try_join_all(bodies).await?;
        Ok::<_, CommitError>((rule, olds, bodies.iter().any(|held| !held.is_empty())))
    });
    for (rule, olds, runs) in try_join_all(moved).await? {
        if runs {
            entities.extend(olds.iter().cloned());
            entities.insert(rule.clone());
            rules.insert(rule);
        }
    }
    if rules.is_empty() {
        return Ok(());
    }

    let still = then.as_ref() == Some(&head.tree);
    let since = match still || !told {
        true => Difference::default(),
        false => {
            let trees = (then.as_ref(), &head.tree);
            let read = difference(&archive, trees.0, trees.1, (&store, store)).await;
            let read = match read {
                Ok(read) => Ok(read),
                Err(error) => {
                    let locally = difference(&archive, trees.0, trees.1, (&local, &local));
                    judge(error, locally).await?
                }
            };
            match read {
                Ok(read) => read,
                // What came since is not to be told: the rules go on from
                // here, rather than run over everything again.
                Err(why) => {
                    tracing::warn!(
                        reason = %why.reason,
                        "what came since an earlier release ran its rules does not read, and fires none an upgrade moved"
                    );
                    Difference::default()
                }
            }
        }
    };
    let mut dated: Vec<Install> = within(&primary, installs(from_ref(&since))).collect();
    let mut rows = vec![(primary.clone(), since.rows)];
    let mut later = vec![(primary.clone(), since.later)];
    // A rule moved again starts anew.
    arrivals.owing.restart(&primary, &rules);
    for turn in &mut arrivals.turns {
        if let Some(late) = turn
            .own
            .rules
            .as_mut()
            .filter(|_| turn.own.layer == primary)
        {
            late.retain(|rule| !rules.contains(rule));
        }
    }
    let owing = if reads.stacked {
        let since = Since {
            watermark: then.as_ref().filter(|_| !still),
            owed: &[],
        };
        let layers = Box::pin(layers(view, reads, changes, since, &archive, env)).await?;
        dated.extend(layers.dated);
        rows.extend(layers.rows);
        later.extend(layers.later);
        layers.owing
    } else if let Some(at) = then.as_ref() {
        let trees = (at, &head.tree);
        Box::pin(left_owed(
            Vec::new(),
            since.repointed,
            trees,
            &archive,
            store,
        ))
        .await?
    } else {
        Vec::new()
    };
    arrivals.owing.moved.push((rules.clone(), owing));
    // Of the mark, a turn asks for the tree, and the order among turns.
    let mark = branch.induction_cell().content();
    let stand = Stand {
        at: Revision {
            tree: at.clone(),
            ..mark.unwrap_or_else(|| head.clone())
        },
        owed: Vec::new(),
    };
    arrivals.turns.push(Turn {
        own: Asleep {
            layer: primary,
            rules: Some(rules),
        },
        stand,
        rows,
        dated,
        later,
        moved: entities,
        upgraded: true,
    });
    Ok(())
}

/// Where the rules last ran over the durable layers.
#[derive(Clone, Copy)]
struct Since<'s> {
    /// The primary's tree then, which points each layer at its trees: `None`
    /// where the primary has not moved.
    watermark: Option<&'s TreeReference>,
    /// The layers a commit since did not run them over.
    owed: &'s [Debt],
}

/// What a commit on the branch alone leaves owed: what was, and each layer
/// what arrived points elsewhere than the primary's tree `watermark` did.
///
/// A peer writes the pointers, so one of an entity the primary at `head`
/// does not declare a layer is passed over, as a stack reads none.
async fn left_owed(
    mut owed: Vec<Debt>,
    repointed: BTreeSet<Entity>,
    (watermark, head): (&TreeReference, &TreeReference),
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Vec<Owing>, CommitError> {
    let known: Vec<Entity> = owed.iter().map(|debt| debt.layer.clone()).collect();
    let new = repointed
        .into_iter()
        .filter(|layer| is_layer(layer) && !known.contains(layer));
    let (kind, tree) = (layer_type_attr(), branch_tree_attr());
    let new = try_join_all(new.map(async |layer| {
        let kinds = on_entity(archive, head, &kind, &layer, store);
        let trees = on_entity(archive, watermark, &tree, &layer, store);
        let (kinds, trees) = try_join(kinds, trees).await?;
        let stands = |kind| matches!(declared(&layer, kind), Declared::Layer(_));
        let is_declared = kinds.iter().any(stands);
        let ran = trees.iter().filter_map(tree_named).collect();
        Ok::<_, CommitError>(is_declared.then(|| Debt::new(layer, ran)))
    }));
    owed.extend(new.await?.into_iter().flatten());
    Ok(owed.into_iter().map(Owing::still).collect())
}

/// What entered or left each durable layer of `reads` since the rules last
/// ran over it.
///
/// A layer the primary points where it did is not read, and none is where
/// no rule is stored to react: a layer with rival claims may be receiving
/// one, and counts as holding one.
///
/// A layer's trees may be a peer's, and hold blocks this replica cannot
/// fetch, for good or while it is offline. A layer whose trees do not read
/// is passed over and logged, and the commit goes on: what it received is
/// owed, and fires at the first commit at which it reads. A read this
/// replica's own storage failed fails the commit ([`judge`]).
///
/// What is owed of a layer the stack does not hold, one withdrawn since, is
/// owed no more: no rule reads it. Neither is what arrived where no rule is
/// stored to react. The rules of a layer that does not read are kept apart,
/// with what they are owed ([`Behind`]).
///
/// A tree the rules ran over may be gone: no store holds it. What arrived
/// since cannot then be told from what they ran over, so none of it fires,
/// rather than all of it again, and the layer goes on from where it stands.
async fn layers<'a, Env: RuleEnv>(
    view: &View<'a>,
    reads: Reads<'a>,
    changes: &Changes,
    since: Since<'_>,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Entered<'a>, CommitError> {
    let Reads {
        composite,
        durables,
        ..
    } = reads;
    let mut arrivals = Entered::default();
    if durables.is_empty() {
        return Ok(arrivals);
    }
    let store = erased(env);
    let local = Local(store);
    let moved = try_join_all(durables.iter().map(async |durable| {
        let read = match moved(durable, since, archive, store).await {
            Ok(moved) => Ok(moved),
            Err(error) => judge(error, moved(durable, since, archive, &local)).await?,
        };
        Ok::<_, CommitError>(read.unwrap_or_else(|why| {
            pass_over(&durable.layer, &why);
            None
        }))
    }));
    let (moved, rules) = try_join(moved, Dispatch::over(view.clone(), composite, env)).await?;
    let moved: Vec<Moved<'_>> = moved.into_iter().flatten().collect();
    let react = rules.watches()
        || !OverlayTriggers::scan(changes).on.is_empty()
        || moved
            .iter()
            .any(|moved| !moved.durable.contested.is_empty());
    if !react {
        arrivals.rules = Some(rules);
        return Ok(arrivals);
    }
    let (reading, waiting): (Vec<_>, Vec<_>) = moved.into_iter().partition(|moved| moved.reads);
    let received = reading.iter().map(async |moved| {
        let gone = AtomicBool::new(false);
        let before = Noting { store, gone: &gone };
        let read = match received(moved, archive, (&before, store)).await {
            Ok(received) => Ok(received),
            Err(error) if gone.load(Ordering::Relaxed) && unreadable_claim(&error) => {
                tracing::warn!(
                    layer = %moved.durable.layer,
                    reason = %read_failure(&error),
                    "a tree the rules ran over is gone: what the layer received since fires no rule"
                );
                return Ok(Some(Received::default()));
            }
            Err(error) => judge(error, received(moved, archive, (&local, &local))).await?,
        };
        Ok::<_, CommitError>(match read {
            Ok(received) => Some(received),
            Err(why) => {
                pass_over(&moved.durable.layer, &why);
                None
            }
        })
    });
    let landing = async {
        if !reading.is_empty() {
            landing(view, changes, env).await;
        }
    };
    let received = {
        let asked = Routes::of(env).asked();
        let received = Box::pin(join(try_join_all(received), landing));
        // Where the difference is held, so is the most of what the firing
        // reads, and nothing is read ahead. What fails here is left to the
        // firing, which reads it.
        let begun = AtomicBool::new(false);
        let foreseen = Box::pin(async {
            asked.await;
            begun.store(true, Ordering::Relaxed);
            let ahead = ahead(&reading, &rules, reads, changes, archive, env);
            ahead.await.unwrap_or_default()
        });
        // The difference is polled first, so the poll in which it asks
        // starts the other.
        let (received, foreseen) = match select(received, foreseen).await {
            Either::Left(((received, ()), foreseen)) => match begun.load(Ordering::Relaxed) {
                true => (received, Some(foreseen.await)),
                false => (received, None),
            },
            Either::Right((foreseen, received)) => (received.await.0, Some(foreseen)),
        };
        if let (Ok(received), Some(foreseen)) = (&received, &foreseen) {
            let received = reading.iter().zip(received);
            let rest = received.filter_map(|(moved, received)| {
                let (rows, ..) = received.as_ref()?;
                Some((moved.durable.layer.clone(), rows))
            });
            let rest = beyond(rest, foreseen);
            if !rest.is_empty() {
                let _ = Box::pin(foresee(&rules, reads, changes, rest, None, env)).await;
            }
        }
        received
    };
    for (moved, received) in reading.into_iter().zip(received?) {
        let caught_up = received.is_some();
        if !caught_up {
            arrivals.passed.push(moved.durable.layer.clone());
        }
        if let Some((rows, beside, dated, later)) = received {
            let layer = &moved.durable.layer;
            arrivals.later.push((layer.clone(), later));
            arrivals.dated.extend(within(layer, dated));
            arrivals.rows.push((layer.clone(), rows));
            let named = beside.into_iter().map(|source| (layer.clone(), source));
            arrivals.beside.extend(named);
        }
        arrivals.owing.extend(moved.owing(caught_up));
    }
    let owing = waiting.into_iter().filter_map(|moved| moved.owing(true));
    arrivals.owing.extend(owing);
    arrivals.rules = arrivals.beside.is_empty().then_some(rules);
    Ok(arrivals)
}

/// Read what the firings of what `reading` received read, beside the
/// difference that says what it received.
///
/// Rows that arrived lie in the buffers of a layer's new root until a flush
/// pushes them down, and the root is held by now. So the rows are known
/// before the difference is read, and with them the rules they wake: those
/// are evaluated over them, and the firing then finds what it reads held. A
/// row the tree before held too arrived earlier, and none is taken where
/// that tree's root is not held.
async fn ahead<Env: RuleEnv>(
    reading: &[Moved<'_>],
    rules: &Dispatch<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Vec<Landed>, CommitError> {
    let store = erased(env);
    let buffered = async |tree: &TreeReference| {
        let subject = Subject::from(archive.subject().clone());
        let tree = Index::at(subject, NodeHash::from(*tree.hash()));
        tree.root_buffered(&store).await
    };
    let mut arrived = Vec::new();
    'layers: for moved in reading {
        let mut keys = BTreeSet::new();
        for claim in claims(moved.durable) {
            keys.extend(buffered(&claim.tree).await?.into_iter().flatten());
        }
        for tree in moved.ran.over() {
            let Some(held) = buffered(tree).await? else {
                continue 'layers;
            };
            for key in held {
                keys.remove(&key);
            }
        }
        let keys = keys.into_iter().map(Key::from);
        let keys = keys.filter(|key| key.tag() == ENTITY_KEY_TAG);
        let rows = keys.filter_map(|key| Fact::from_key_datum(&key, &Datum::default()).ok());
        let rows = rows.filter(|row| !induction_ignores(&row.the.to_string()));
        let rows: Vec<_> = rows
            .map(|row| Instruction::Assert(row, Cardinality::Many))
            .collect();
        if !rows.is_empty() {
            arrived.push((moved.durable.layer.clone(), rows));
        }
    }
    if !arrived.is_empty() {
        foresee(rules, reads, changes, arrived.clone(), None, env).await?;
    }
    Ok(arrived)
}

/// What came into one layer.
type Landed = (Entity, Vec<Instruction>);

/// How many facts that `foreseen` lacks [`beyond`] takes.
const BEYOND: usize = 1024;

/// The facts of `received` that `foreseen` lacks, as those had left the
/// buffers of the root: the first [`BEYOND`] of them.
fn beyond<'r>(
    received: impl Iterator<Item = (Entity, &'r Vec<Instruction>)>,
    foreseen: &[Landed],
) -> Vec<Landed> {
    let mut left = BEYOND;
    let mut beyond = Vec::new();
    for (layer, rows) in received {
        let seen = foreseen.iter().filter(|(seen, _)| *seen == layer);
        let seen = seen
            .flat_map(|(_, rows)| rows)
            .filter_map(|row| row.asserted().map(identity));
        let seen: BTreeSet<_> = seen.collect();
        let rest = rows.iter().filter(|row| {
            row.asserted()
                .is_some_and(|fact| !seen.contains(&identity(fact)))
        });
        let rest: Vec<_> = rest.take(left).cloned().collect();
        left -= rest.len();
        if !rest.is_empty() {
            beyond.push((layer, rest));
        }
    }
    beyond
}

/// How many cells [`landing`] reads ahead.
const LANDING: usize = 64;

/// Read where the facts `changes` writes into the primary at the head of
/// `view` land, beside what a commit waits for before it writes them: writing
/// a fact reads its cell in the entity index, and the commit then finds it
/// held once its rules have run.
///
/// It only reads ahead. The commit makes the same reads, and answers for one
/// that fails.
pub(super) async fn landing<Env: RuleEnv>(view: &View<'_>, changes: &Changes, env: &Env) {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return;
    };
    let archive = &ArchiveScope::new(branch.subject());
    let store = erased(env);
    let cells: BTreeSet<_> = changes.iter().map(|(of, the, _)| (of, the)).collect();
    let cells = cells.into_iter().take(LANDING);
    join_all(cells.map(|(of, the)| on_entity(archive, &head.tree, the, of, store))).await;
}

fn pass_over(layer: &Entity, why: &Unread) {
    tracing::warn!(
        %layer,
        reason = %why.reason,
        "what a durable layer received does not read, and fires no rule until it does"
    );
}

/// The claims of the pointer of `durable` this replica reads.
fn claims(durable: &DurableLayer) -> Vec<Pointed> {
    // A layer standing at a claim this replica cannot read fails what
    // reads it.
    let Some(stands) = &durable.revision else {
        return Vec::new();
    };
    match durable.contested.is_empty() {
        true => Pointed::naming(&durable.layer, stands)
            .into_iter()
            .collect(),
        false => durable.contested.clone(),
    }
}

/// The claims of the pointer of `durable` this replica does not read.
fn unread(durable: &DurableLayer) -> Vec<&Pointed> {
    // The older claims of a layer standing at one that does not read wait
    // for it.
    let blocked = durable.blocked.iter().map(|(claim, _)| claim);
    durable.unread.iter().chain(blocked).collect()
}

/// `durable` with the trees the rules ran over since, where a claim of its
/// pointer names another.
async fn moved<'d>(
    durable: &'d DurableLayer,
    Since { watermark, owed }: Since<'_>,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Option<Moved<'d>>, CommitError> {
    let reads = claims(durable);
    let unread = unread(durable);
    if reads.is_empty() && unread.is_empty() {
        return Ok(None);
    }
    let ran = match owed.iter().find(|debt| debt.layer == durable.layer) {
        Some(debt) => debt.clone(),
        None => {
            let Some(watermark) = watermark else {
                return Ok(None);
            };
            let pointer = branch_tree_attr();
            let before = cell(archive, watermark, &pointer, &durable.layer, store).await?;
            let before = before.iter().filter_map(|(value, _)| tree_named(value));
            Debt::new(durable.layer.clone(), before.collect())
        }
    };
    let news = |claim: &Pointed| !ran.over().any(|tree| *tree == claim.tree);
    let reads = reads.iter().any(news);
    let unread = unread.into_iter().any(news);
    Ok((reads || unread).then_some(Moved {
        durable,
        ran,
        reads,
        unread,
    }))
}

/// What entered or left the layer `moved`, and the lines at the other trees
/// it is pointed at, whether they arrived or this replica wrote them.
///
/// A fact has entered when a tree that arrived holds it and no tree the
/// layer was pointed at before does: the merge of two trees brings only
/// what neither held. It has left when a tree the layer was pointed at
/// held it and none it is pointed at now does. What this replica wrote into
/// it, or took out of it, while it was owed has done neither: the rules ran
/// over it as it was written.
///
/// The trees the rules ran over are read through `earlier`, and those that
/// arrived through `store`.
async fn received(
    Moved { durable, ran, .. }: &Moved<'_>,
    archive: &ArchiveScope,
    (earlier, store): (&dyn TreeEnv, &dyn TreeEnv),
) -> Result<Received, CommitError> {
    let before: Vec<&TreeReference> = ran.over().collect();
    let stands = durable.revision.as_ref().map(|revision| &revision.tree);
    let mut beside = Vec::new();
    let mut after = Vec::new();
    let mut kept = false;
    for claim in claims(durable) {
        let known = before.contains(&&claim.tree);
        kept |= known;
        if Some(&claim.tree) != stands {
            // A claim that does not read is left as it is, as a merge
            // leaves it.
            let Ok(revision) = read_claim(archive, &claim, store).await? else {
                continue;
            };
            beside.push(durable.view_at(Some(&revision)).to_source());
        }
        if !known {
            after.push(claim.tree);
        }
    }

    let mut entered = Vec::new();
    let mut left: Option<Vec<Fact>> = None;
    let mut dated: Vec<Dated> = Vec::new();
    let mut later = Later::default();
    for now in &after {
        // A layer pointed nowhere before held nothing.
        let trees: Vec<Option<&TreeReference>> = match before.is_empty() {
            true => vec![None],
            false => before.iter().copied().map(Some).collect(),
        };
        let differences = trees
            .into_iter()
            .map(|then| difference(archive, then, now, (earlier, store)));
        let mut every: Option<Vec<Fact>> = None;
        let mut any: Vec<Fact> = Vec::new();
        let differences = try_join_all(differences).await?;
        for install in installs(&differences) {
            oldest(&mut dated, install);
        }
        for Difference {
            rows, later: said, ..
        } in differences
        {
            later.absorb(said);
            let (added, removed) = parted(rows);
            any.extend(removed);
            every = Some(match every {
                Some(every) => common(every, &added),
                None => added,
            });
        }
        entered.extend(every.into_iter().flatten());
        left = Some(match left {
            Some(left) => common(left, &any),
            None => any,
        });
    }
    if let Some(wrote) = &ran.wrote {
        let beneath = ran.beneath.iter();
        let written = beneath.map(|then| facts(archive, Some(then), wrote, earlier, store));
        let written = try_join_all(written).await?;
        let mut own: Option<Vec<Fact>> = None;
        let mut taken = BTreeSet::new();
        let mut rewrote = BTreeSet::new();
        for written in written {
            let (added, removed) = parted(written.rows);
            // One it wrote again leaves and enters, and stands.
            let stands: BTreeSet<_> = added.iter().map(identity).collect();
            let removed = removed.iter().map(identity);
            taken.extend(removed.filter(|fact| !stands.contains(fact)));
            rewrote.extend(stands);
            own = Some(match own {
                Some(own) => common(own, &added),
                None => added,
            });
        }
        let own: BTreeSet<_> = own.iter().flatten().map(identity).collect();
        entered.retain(|fact| !own.contains(&identity(fact)));
        left = left.map(|mut left| {
            left.retain(|fact| !taken.contains(&identity(fact)));
            left
        });
        // A rule it dated anew stood at that date before the rest arrived,
        // and one it retracted had gone. One that has left since, whoever
        // wrote it last, stood until the rest arrived.
        let derives = derives_attr();
        let index = |(rule, key, _): &Dated| Fact {
            the: derives.clone(),
            of: rule.clone(),
            is: Value::Entity(key.clone()),
        };
        let gone = left.iter().flatten().filter(|fact| fact.the == derives);
        let gone: BTreeSet<_> = gone.map(identity).collect();
        dated.retain(|install| {
            let row = identity(&index(install));
            gone.contains(&row) || !rewrote.contains(&row) && !taken.contains(&row)
        });
    }
    let mut seen = BTreeSet::new();
    entered.retain(|fact| seen.insert(identity(fact)));
    let mut gone = BTreeSet::new();
    let left = left
        .filter(|_| !kept)
        .into_iter()
        .flatten()
        .filter(|fact| gone.insert(identity(fact)));
    let rows = left
        .map(Instruction::Retract)
        .chain(
            entered
                .into_iter()
                .map(|fact| Instruction::Assert(fact, Cardinality::Many)),
        )
        .collect();
    Ok((rows, beside, dated, later))
}

/// The installs that left the trees `differences` compare one tree with, the
/// oldest where several held a rule. A rule one of them holds as that tree
/// does is left out: it was installed when the tree says.
fn installs(differences: &[Difference]) -> Vec<Dated> {
    let mut dated = Vec::new();
    for install in differences.iter().flat_map(|difference| &difference.left) {
        let (rule, key, _) = install;
        let entered = |difference: &Difference| {
            difference
                .entered
                .iter()
                .any(|(of, at)| of == rule && at == key)
        };
        let left = |difference: &Difference| {
            difference
                .left
                .iter()
                .any(|(of, at, _)| of == rule && at == key)
        };
        let stands = differences.iter().any(entered)
            && differences
                .iter()
                .any(|difference| !entered(difference) && !left(difference));
        if !stands {
            oldest(&mut dated, install.clone());
        }
    }
    dated
}

/// `install` among `dated`, one an index row: the oldest, as a rule held
/// already and written again is no newer for it.
fn oldest(dated: &mut Vec<Dated>, install: Dated) {
    match dated
        .iter_mut()
        .find(|(rule, key, _)| (rule, key) == (&install.0, &install.1))
    {
        Some(held) => held.2 = held.2.clone().min(install.2),
        None => dated.push(install),
    }
}

/// The facts of `facts` that `others` holds.
fn common(facts: Vec<Fact>, others: &[Fact]) -> Vec<Fact> {
    let held: BTreeSet<_> = others.iter().map(identity).collect();
    let mut facts = facts;
    facts.retain(|fact| held.contains(&identity(fact)));
    facts
}

/// What two facts are one by.
fn identity(fact: &Fact) -> (String, String, u8, Vec<u8>) {
    (
        fact.of.to_string(),
        fact.the.to_string(),
        fact.is.data_type().into(),
        fact.is.to_bytes(),
    )
}

/// The facts of `rows` that entered, and those that left.
fn parted(rows: Vec<Instruction>) -> (Vec<Fact>, Vec<Fact>) {
    let (mut added, mut removed) = (Vec::new(), Vec::new());
    for row in rows {
        match row {
            Instruction::Assert(fact, _) | Instruction::AssertThrough(fact, _) => added.push(fact),
            Instruction::Retract(fact) => removed.push(fact),
        }
    }
    (added, removed)
}

/// Two trees that are compared: `then`, or none, whose nodes are read through
/// `earlier`, and `now`.
#[derive(Clone, Copy)]
struct Trees<'t> {
    archive: &'t ArchiveScope,
    then: Option<&'t TreeReference>,
    now: &'t TreeReference,
    earlier: &'t dyn TreeEnv,
    store: &'t dyn TreeEnv,
}

impl Trees<'_> {
    async fn records(&self) -> Result<Records, CommitError> {
        records(self.archive, self.then, self.now, self.earlier, self.store).await
    }

    /// `difference`, with the history left for an effect to ask for, unless it
    /// was read.
    fn settled(&self, mut difference: Difference) -> Difference {
        if !difference.told {
            difference.later.leaving(self.then, self.now);
        }
        difference
    }

    /// Have the roots of both at hand, which every comparison begins with, so
    /// that facts which lie in them wait for nothing after.
    async fn begin(&self) {
        let subject = Subject::from(self.archive.subject().clone());
        // What fails is met again by the comparison, which answers for it.
        let root = async |tree: &TreeReference, store: &dyn TreeEnv| {
            let tree = Index::at(subject.clone(), NodeHash::from(*tree.hash()));
            if let Some(root) = tree.stored_root() {
                let read = nodes::Read::<CorpusNode>::new(subject.clone(), root.clone());
                let _ = read.perform(&store).await;
            }
        };
        let then = async {
            if let Some(then) = self.then {
                root(then, self.earlier).await;
            }
        };
        join(then, root(self.now, self.store)).await;
    }

    /// The facts that differ, and what `rules` gives beside them: the rules,
    /// or none where none runs.
    ///
    /// Where the facts wait for the network and a rule runs, the history is
    /// read beside them, so it costs no round trip: whether it is asked for is
    /// known only once they are here. Where they do not, it is not read, and
    /// the difference says if it is asked for.
    async fn difference<R>(
        &self,
        rules: impl Future<Output = Result<Option<R>, CommitError>>,
    ) -> Result<(Difference, Option<R>), CommitError> {
        self.begin().await;
        let routes = Routes::of(self.store);
        let facts = facts(self.archive, self.then, self.now, self.earlier, self.store);
        let (mut facts, mut rules) = (pin!(facts), pin!(rules));
        let mut history = pin!(self.records());
        let (mut found, mut run, mut said) = (None, None, None);
        let mut waits = false;
        poll_fn(|context| {
            if found.is_none() {
                let mut asked = pin!(routes.asked());
                match facts.as_mut().poll(context) {
                    Poll::Ready(facts) => found = Some(facts?),
                    Poll::Pending => waits |= asked.as_mut().poll(context).is_ready(),
                }
            }
            if run.is_none()
                && let Poll::Ready(rules) = rules.as_mut().poll(context)
            {
                run = Some(rules?);
            }
            let asks = found
                .as_ref()
                .is_none_or(|found: &Difference| found.later.asks());
            let runs = matches!(run, Some(Some(_)));
            if waits
                && asks
                && runs
                && said.is_none()
                && let Poll::Ready(records) = history.as_mut().poll(context)
            {
                said = Some(records);
            }
            let ready = found.is_some() && run.is_some();
            match ready && (!waits || !asks || !runs || said.is_some()) {
                true => Poll::Ready(Ok::<_, CommitError>(())),
                false => Poll::Pending,
            }
        })
        .await?;
        let mut difference = found.unwrap_or_default();
        let rules = run.flatten();
        if difference.later.asks() && rules.is_some() {
            match said {
                Some(records) => {
                    difference.later.replacing(records?);
                    difference.told = true;
                }
                None => difference.unread = true,
            }
        }
        Ok((difference, rules))
    }
}

/// What differs between the trees `then`, or none, and `now`, the nodes of
/// `then` read through `earlier`, and what the history of `now` says was done
/// after what, where a fact that arrived asks for it.
async fn difference(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    (earlier, store): (&dyn TreeEnv, &dyn TreeEnv),
) -> Result<Difference, CommitError> {
    let trees = Trees {
        archive,
        then,
        now,
        earlier,
        store,
    };
    let (mut difference, _) = trees.difference(ready(Ok(Some(())))).await?;
    if difference.unread {
        difference.later.replacing(trees.records().await?);
        (difference.unread, difference.told) = (false, true);
    }
    Ok(trees.settled(difference))
}

/// The facts that differ between the trees `then`, or none, and `now`, the
/// nodes of `then` read through `earlier`.
async fn facts(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    earlier: &dyn TreeEnv,
    store: &dyn TreeEnv,
) -> Result<Difference, CommitError> {
    // Walk the tree diff over the EAV region only: each changed fact
    // surfaces once. Reads load through the env exactly as a select's do:
    // a pulled head's changed paths may reference remote-only blocks.
    let subject = Subject::from(archive.subject().clone());
    // The all-zero hash is read as the empty tree.
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));

    let scope = vec![
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key(),
    ];
    // The whole difference is read, so its blocks are asked for together.
    let mode = Prefetch::Eager;
    let diff = previous.differentiate_within_with(&next, &scope, &earlier, &store, mode);
    let mut diff = Box::pin(diff);

    let pointer = branch_tree_attr();
    let revision: Relation = REVISION_ATTRIBUTE.parse()?;
    let mut rows = Vec::new();
    let mut left = Vec::new();
    let mut entered = Vec::new();
    let (derives, on, source) = (derives_attr(), on_attr(), source_attr());
    // The versions of a rule's body, or of the row that starts it, in the one
    // tree, until the other's is met.
    let mut starts: BTreeMap<_, Vec<Version>> = BTreeMap::new();
    let mut stands = BTreeSet::new();
    let mut repointed = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut later = Later::default();
    while let Some(change) = diff.try_next().await? {
        let (entry, arriving) = match &change {
            TreeChange::Add(entry) => (entry, true),
            TreeChange::Remove(entry) => (entry, false),
        };
        let State::Added(datum) = &entry.value else {
            continue;
        };
        let spilled = match fetch_spilled(&store, archive, &entry.key).await {
            Ok(spilled) => spilled,
            // A claim whose key does not parse, such as one of a value type
            // this release does not know, induces nothing.
            Err(DialogCorpusError::CorruptEntry(reason)) => {
                dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                continue;
            }
            Err(error) => {
                return Err(CommitError::Fact(error));
            }
        };
        let fact = match Fact::from_key_datum_with_value(&entry.key, datum, spilled) {
            Ok(fact) => fact,
            // A claim this replica cannot read yet induces nothing.
            Err(DialogCorpusError::CorruptEntry(reason)) => {
                dialog_corpus::pass_over(Some(entry.key.as_ref()), reason);
                continue;
            }
            Err(error) => {
                return Err(CommitError::Fact(error));
            }
        };
        if induction_ignores(&fact.the.to_string()) {
            if fact.the == pointer {
                repointed.insert(fact.of);
            } else if arriving
                && fact.the == revision
                && let Value::Record(record) = &fact.is
            {
                match RevisionRecord::try_from_bytes(record) {
                    Ok(record) => later.revision(record.version(), record.parents.len() > 1),
                    Err(_) => {
                        for version in datum.versions() {
                            later.revision(*version, false);
                        }
                    }
                }
            }
            continue;
        }
        if !seen.insert((arriving, identity(&fact))) {
            continue;
        }
        later.fact(&fact, datum, arriving);
        if fact.the == derives
            && let Value::Entity(key) = &fact.is
        {
            let (rule, key) = (fact.of.clone(), key.clone());
            match arriving {
                true => entered.push((rule, key)),
                false => {
                    let versions: Vec<_> = datum.versions().copied().collect();
                    left.push((rule, key, Standing::new(first_standing(&versions))));
                }
            }
        }
        if fact.the == on || fact.the == source {
            let versions: Vec<_> = datum.versions().copied().collect();
            let other = starts.insert(identity(&fact), versions.clone());
            if other.is_some_and(|other| versions.iter().any(|at| other.contains(at))) {
                stands.insert(identity(&fact));
            }
        }
        rows.push(if arriving {
            Instruction::Assert(fact, Cardinality::Many)
        } else {
            Instruction::Retract(fact)
        });
    }
    // A row written again while it was held neither entered nor left. One
    // taken back and written anew shares no write with what it was.
    if !stands.is_empty() {
        rows.retain(|row| {
            let fact = row.fact();
            (fact.the != on && fact.the != source) || !stands.contains(&identity(fact))
        });
    }
    Ok(Difference {
        rows,
        left,
        entered,
        repointed,
        later,
        ..Difference::default()
    })
}
