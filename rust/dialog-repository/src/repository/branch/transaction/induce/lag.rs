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
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::iter::once;
use std::mem::take;
use std::ops::RangeInclusive;
use std::slice::from_ref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use dialog_capability::{Provider, Subject};
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{Edition, Version};
use dialog_corpus::tree::{fetch_spilled, selector_range};
use dialog_corpus::{
    Cardinality, Change, Changes, Datum, DialogCorpusError, ENTITY_KEY_TAG, Entity, EntityKey,
    Fact, Instruction, Key, KeyViewConstruct, Relation, Selector, State, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_effects::memory::Resolve;
use dialog_query::rule::statement::Reach;
use dialog_query::selection::Standing;
use dialog_search_tree::{Change as TreeChange, Manifest, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::{Either, join, join_all, select, try_join, try_join_all};

use super::{
    Dispatch, DurableLayer, OverlayTriggers, Reads, RuleEnv, foresee, induction_ignores, lacking,
};
use crate::placement::{
    Declared, branch_tree_attr, declared, is_layer, layer_type_attr, memory_layer,
};
use crate::repository::archive::erased;
use crate::repository::branch::attributes::Declarations;
use crate::repository::branch::induction::{
    Asleep, Behind, Debt, Lack, Lagging, Mark, Missing, Outstanding, Owes, Owing, Stand,
};
use crate::repository::branch::session::Composite;
use crate::repository::branch::transaction::withdraw::{unfiled_effects, withdrawn_rules};
use crate::repository::branch::upgrade::moved_to;
use crate::repository::fetch::alongside;
use crate::repository::source::{Live, Source, View};
use crate::rules::{derives_attr, on_attr, reads_attr, source_attr, transient_attr};
use crate::stack::durable::{
    Here, Local, Noting, Pointed, Unread, Until, cell, claims as indexed, corrupt, first_standing,
    judge, missing_block, not_held, on_entity, read_claim, read_failure, tree_named,
    unreadable_claim,
};
use crate::{Branch, CommitError, Index, Revision, Routes, TreeEnv, TreeReference};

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
    /// Whether no rule may run: one comes in or goes, and not all that entered
    /// the primary before it is held here.
    pub(super) barred: bool,
}

impl Arrivals<'_> {
    /// Forget what the rules that left the primary since the last commit were
    /// left owed. Those of a layer are told by what it holds ([`lag`]).
    ///
    /// An effect leaves with its body, and with the last fact it is found by,
    /// which `head` tells where one of them left. That is read where the walk of
    /// what arrived was, but another such fact may lie in a leaf that did not
    /// change and is not held here. No remote is asked for it: the effect waits
    /// for that leaf ([`Behind::leaving`]), which a sync fetches, and does not
    /// run before it is known to be installed.
    async fn leave(
        &mut self,
        head: &Revision,
        archive: &ArchiveScope,
        store: &dyn TreeEnv,
    ) -> Result<(), CommitError> {
        if self.owing.behind.is_empty() {
            return Ok(());
        }
        let (own, source) = (memory_layer(), source_attr());
        let rows = self.rows.iter().filter(|(layer, _)| *layer == own);
        let rows: Vec<&Instruction> = rows.flat_map(|(_, rows)| rows).collect();
        let written = |the: Relation| {
            let rows = rows.iter().filter(move |row| row.fact().the == the);
            rows.map(|row| {
                let fact = row.fact();
                (&fact.of, &fact.is, !matches!(row, Instruction::Retract(_)))
            })
        };
        let mut gone = withdrawn_rules(written(source));
        let on = on_attr();
        let unfiled = unfiled_effects(written(on.clone())).into_keys();
        let unfiled = unfiled.chain(self.owing.leaving());
        let unfiled: BTreeSet<Entity> = unfiled.filter(|it| !gone.contains(it)).collect();
        let local = Local(store);
        let held = unfiled.into_iter().map(async |effect| {
            let held = cell(archive, &head.tree, &on, &effect, &local).await;
            (effect, held)
        });
        for (effect, held) in join_all(held).await {
            match held.map_err(CommitError::from) {
                Ok(held) if held.is_empty() => {
                    gone.insert(effect);
                }
                Ok(_) => self.owing.may_leave(&effect, false),
                Err(error) if unreadable_claim(&error) && !corrupt(&error) => {
                    Box::pin(self.unsure(&effect, &error, head, archive, store)).await;
                }
                Err(error) => return Err(error),
            }
        }
        if gone.is_empty() {
            return Ok(());
        }
        self.owing.restart(&own, &gone);
        for turn in &mut self.turns {
            let rules = turn.own.rules.as_mut();
            if let Some(rules) = rules.filter(|_| turn.own.layer == own) {
                rules.retain(|rule| !gone.contains(rule));
            }
        }
        Ok(())
    }

    /// Leave `effect` where it stood, if it is behind the others, until what
    /// `error` says of the primary at `head` reads.
    async fn unsure(
        &mut self,
        effect: &Entity,
        error: &CommitError,
        head: &Revision,
        archive: &ArchiveScope,
        store: &dyn TreeEnv,
    ) {
        let own = memory_layer();
        let mut left = self.owing.mark_of(effect).map(|mark| {
            let moved = mark.moved.contains(effect);
            (mark.stand.clone(), moved, mark.lacks.clone())
        });
        for turn in &mut self.turns {
            let rules = turn.own.rules.as_mut();
            if let Some(rules) = rules.filter(|_| turn.own.layer == own)
                && rules.remove(effect)
            {
                left = Some((turn.stand.clone(), turn.moved.contains(effect), None));
            }
        }
        // One that runs with the others is found, or not, as they are.
        let Some((stand, moved, lacks)) = left else {
            return;
        };
        let text = read_failure(error);
        let block = missing_block(
            &Subject::from(archive.subject().clone()),
            &head.tree,
            &text,
            store,
        )
        .await;
        let missing = block.map(|block| Missing {
            layer: own.clone(),
            block,
            value: false,
        });
        let mut lack = lacks.map(|lack| *lack).unwrap_or_else(|| Lack {
            blocks: Vec::new(),
            reads: BTreeSet::new(),
            again: false,
        });
        let known = |missing: &Missing| lack.blocks.contains(missing);
        let missing = missing.filter(|missing| !known(missing));
        lack.blocks.extend(missing);
        let lacks = (!lack.blocks.is_empty()).then(|| Box::new(lack));
        let moved = BTreeSet::from_iter(moved.then(|| effect.clone()));
        self.owing.postpone(&own, effect, &stand, &moved, &lacks);
        self.owing.may_leave(effect, true);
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
    /// Where the turn is of rules an upgrade moved: those, and the entities
    /// they left.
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
/// is pointed at, and the installs that left it.
type Received = (Vec<Instruction>, Vec<Source>, Vec<Dated>);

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
    let since = (!still).then_some((&watermark.tree, &head.tree));
    // It asks no remote, so what is read after it waits for no more.
    let primary = async {
        let stretches = owed.iter().any(|debt| debt.stretches().is_some());
        if still && !stretches {
            return Ok::<_, CommitError>(Walked::default());
        }
        // A rule runs over what is stored as it comes in, and what is owed is a
        // part of that: run over it again later, what it met would be news. So
        // where one comes in or goes, all is read, a remote asked for it, and no
        // rule runs where it does not come.
        let asking = Reads {
            syncing: true,
            ..reads
        };
        let barred = |walked: Walked| Walked {
            barred: !walked.owed.is_empty(),
            ..walked
        };
        if !reads.syncing && installs_or_withdraws(changes, &archive, &head.tree, store).await {
            let all = Watched::all();
            let walked = Box::pin(entered(&owed, since, asking, &all, &archive, store));
            return Ok(barred(walked.await?));
        }
        // Where the rules have yet to be fetched, so has what tells whether one
        // moved: it is asked for with them, not after them.
        let first = owed.iter().find_map(Debt::stretches).map(|(then, _)| then);
        let moved = async || {
            if let Some(then) = first.or(since.map(|(then, _)| then)) {
                rules_moved(&archive, (then, &head.tree), store).await;
            }
        };
        let watched = alongside(Watched::of(view, reads, changes, env), moved);
        let mut watched = Box::pin(watched).await?;
        // A rule that waits for what no store answered is tried again where
        // the commit touches what it reads.
        let marks = behind.iter().flat_map(|behind| &behind.marks);
        let lacks = marks.filter_map(|mark| mark.lacks.as_ref());
        watched
            .keys
            .extend(lacks.flat_map(|lack| lack.reads.iter().cloned()));
        let walked = entered(&owed, since, reads, &watched, &archive, store).await?;
        let Some((then, _)) = walked.owed.first().and_then(Debt::stretches) else {
            return Ok(walked);
        };
        let trees = (then, &head.tree);
        if !Box::pin(rules_moved(&archive, trees, store)).await {
            return Ok(walked);
        }
        let walked = Box::pin(entered(&owed, since, asking, &watched, &archive, store));
        Ok(barred(walked.await?))
    };
    // Boxed, so a commit nothing arrived before does not carry it.
    let primary = Box::pin(primary).await?;
    if primary.barred {
        return Ok(Arrivals {
            barred: true,
            ..Arrivals::default()
        });
    }
    let reads = Reads {
        unread: !primary.owed.is_empty(),
        ..reads
    };
    if !reads.stacked {
        // The rules of the primary that wait for a layer do so here too, as
        // this commit reads none.
        let left = |behind: Behind| Lagging {
            asleep: (behind.layer == memory_layer()).then(|| behind.asleep()),
            behind,
            ran: Vec::new(),
        };
        let owing = Box::pin(left_owed(
            layered(&owed).chain(primary.owed).collect(),
            primary.repointed,
            (pointing(&owed).unwrap_or(&watermark.tree), &head.tree),
            &archive,
            store,
        ));
        let mut arrivals = Arrivals {
            rows: vec![(memory_layer(), primary.rows)],
            dated: within(&memory_layer(), primary.dated).collect(),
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
        Box::pin(arrivals.leave(head, &archive, store)).await?;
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
    let reading = Box::pin(try_join(entered, waiting));
    let (mut entered, mut lagging) = reading.await?;
    entered.dated.extend(within(&memory_layer(), primary.dated));
    entered.rows.insert(0, (memory_layer(), primary.rows));
    let unread = primary.owed.into_iter().map(Owing::still);
    entered.owing.extend(unread);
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
    let mut arrivals = Arrivals {
        rows: entered.rows,
        beside: entered.beside,
        rules: entered.rules,
        dated: entered.dated,
        turns: Vec::new(),
        settled: BTreeSet::new(),
        owing: Outstanding {
            layers: entered.owing,
            ..Outstanding::default()
        },
        stand: None,
        barred: false,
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
    Box::pin(arrivals.leave(head, &archive, store)).await?;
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
                        let next =
                            lacking(Some(head), &reads, changes, &error, false, erased(env)).await;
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
    // and an effect that goes has nothing to wait for, nor has one that waits
    // with it.
    let mut rules = [source_attr(), on_attr()].into_iter().map(Reach::Relation);
    let rules = rules.any(|rules| touched.contains(&rules));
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
    if reads.unread {
        return Ok(Turned::Waits);
    }
    let store = erased(env);
    let local = Local(store);
    let watched = Watched::of(view, reads, changes, env).await?;
    let scope = &watched.ranges();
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
            false => difference(archive, Some(then), &head.tree, scope, &before, store).await,
        }
    };
    // Read together. What the primary says of a tree that is gone comes first.
    let entered = layers(view, reads, changes, since, archive, env);
    let (primary, entered) = join(primary, entered).await;
    let mut primary = match primary {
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
            let locally = difference(archive, Some(then), &head.tree, scope, &local, &local);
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
    let mut own = installs(from_ref(&primary));
    let stretches: Vec<_> = stand.owed.iter().filter_map(Debt::stretches).collect();
    if !stretches.is_empty() {
        let rows = take(&mut primary.rows);
        let asked = reads.syncing.then_some(store);
        match caught(&stretches, then, rows, &watched, archive, (asked, store)).await? {
            Some(caught) => {
                primary.rows = caught.rows;
                let left = caught.dated.into_iter();
                left.for_each(|it| oldest(&mut own, it));
            }
            None => return Ok(Turned::Waits),
        }
    }
    dated.extend(within(&memory_layer(), own));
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

    // Of the mark, a turn asks for the tree, and the order among turns.
    let mark = branch.induction_cell().content();
    let stand = Stand {
        at: Revision {
            tree: at.clone(),
            ..mark.unwrap_or_else(|| head.clone())
        },
        owed: Vec::new(),
    };
    // What came since holds what does not read here yet, and is not told
    // apart from it: they run over all of it once that reads.
    let unread = |owing: &Owing| owing.debt.stretches().is_some();
    if arrivals.owing.layers.iter().any(unread) {
        arrivals.owing.restart(&primary, &rules);
        for rule in &rules {
            let owing = &mut arrivals.owing;
            owing.postpone(&primary, rule, &stand, &entities, &None);
        }
        return Ok(());
    }

    let still = then.as_ref() == Some(&head.tree);
    let since = match still || !told {
        true => Difference::default(),
        false => {
            let read =
                difference(&archive, then.as_ref(), &head.tree, &whole(), &store, store).await;
            let read = match read {
                Ok(read) => Ok(read),
                Err(error) => {
                    let whole = whole();
                    let locally =
                        difference(&archive, then.as_ref(), &head.tree, &whole, &local, &local);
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
    arrivals.turns.push(Turn {
        own: Asleep {
            layer: primary,
            rules: Some(rules),
        },
        stand,
        rows,
        dated,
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

/// What entered or left the primary since the rules ran over it, as far as it
/// reads.
#[derive(Default)]
struct Walked {
    rows: Vec<Instruction>,
    /// The installs that left.
    dated: Vec<Dated>,
    /// The entities whose pointer to a tree changed with it.
    repointed: BTreeSet<Entity>,
    /// The stretches that do not read.
    owed: Vec<Debt>,
    /// Whether a rule comes in or goes beside those, so that none may run.
    barred: bool,
}

/// Whether `changes` install or withdraw a rule, where the primary stands at
/// `head`. One held there and saved again is no install.
async fn installs_or_withdraws(
    changes: &Changes,
    archive: &ArchiveScope,
    head: &TreeReference,
    store: &dyn TreeEnv,
) -> bool {
    let (on, index, source) = (on_attr(), reads_attr(), source_attr());
    let files = |the: &Relation| [&on, &index, &source].contains(&the);
    let own = changes
        .iter()
        .map(|(of, the, change)| (true, of, the, change));
    let layered = changes.iter_in();
    let layered = layered.map(|(_, of, the, change)| (false, of, the, change));
    for (primary, of, the, change) in own.chain(layered).filter(|it| files(it.2)) {
        let Change::Assert(is, _) = change else {
            return true;
        };
        let held = cell(archive, head, the, of, &Local(store)).await;
        let held = held.is_ok_and(|held| held.iter().any(|(held, _)| held == is));
        if !primary || !held {
            return true;
        }
    }
    false
}

/// Whether a rule came into the primary or left it between the trees `then` and
/// `now`. A commit reads those at `now` to run any, so where a remote is asked,
/// it is for `then` alone.
async fn rules_moved(
    archive: &ArchiveScope,
    (then, now): (&TreeReference, &TreeReference),
    store: &dyn TreeEnv,
) -> bool {
    let ranges = &Watched {
        keys: BTreeSet::new(),
        whole: false,
    }
    .ranges();
    let local = &Local(store);
    let read = match difference(archive, Some(then), now, ranges, &local, local).await {
        Ok(read) => Ok(read),
        Err(_) => difference(archive, Some(then), now, ranges, &store, store).await,
    };
    let (on, index, source) = (on_attr(), reads_attr(), source_attr());
    let files = |the: &Relation| [&on, &index, &source].contains(&the);
    read.is_ok_and(|read| read.rows.iter().any(|row| files(&row.fact().the)))
}

/// What of `owed` is of the durable layers.
fn layered(owed: &[Debt]) -> impl Iterator<Item = Debt> {
    let layered = owed.iter().filter(|debt| debt.stretches().is_none());
    layered.cloned()
}

/// The tree of the primary that pointed each layer `owed` does not name where
/// the rules ran over it, where that is not the mark's: commits since read no
/// layer, and what arrived before them did not read.
fn pointing(owed: &[Debt]) -> Option<&TreeReference> {
    let mut alone = owed.iter().filter(|debt| debt.alone);
    alone.find_map(Debt::stretches).map(|(since, _)| since)
}

/// What entered or left the primary in the stretches of `owed`, and in what
/// came `since`, from the mark to the head.
///
/// A save asks no remote for it: it waits for nothing others changed, with the
/// line there or without. What does not read here is owed. A sync asks, beside
/// its pull and in its own commit.
async fn entered(
    owed: &[Debt],
    since: Option<(&TreeReference, &TreeReference)>,
    reads: Reads<'_>,
    watched: &Watched,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) -> Result<Walked, CommitError> {
    // A commit through a stack says itself what it leaves of the layers.
    let alone = !reads.stacked;
    let before = owed.iter().filter(|debt| debt.stretches().is_some());
    let mut before: Vec<Debt> = before
        .map(|debt| Debt {
            alone: debt.alone && alone,
            ..debt.clone()
        })
        .collect();
    let asked = reads.syncing.then_some(store);
    let mut walked = Walked::default();
    if let Some((then, now)) = since {
        let came = watched.told(archive, then, now, asked, store).await;
        match here(came)? {
            Some(difference) => {
                walked.dated = installs(from_ref(&difference));
                walked.rows = difference.rows;
                walked.repointed = difference.repointed;
            }
            None => {
                Debt::go_on(&mut before, then, now, alone);
                walked.owed = before;
                return Ok(walked);
            }
        }
    }
    if before.is_empty() {
        return Ok(walked);
    }
    let stretches: Vec<_> = before.iter().filter_map(Debt::stretches).collect();
    // Where nothing came since, the last stretch is followed by commits alone,
    // up to the head, which the caller reads the state at.
    let Some(mark) = since
        .map(|(mark, _)| mark)
        .or(stretches.last().map(|it| it.1))
    else {
        return Ok(walked);
    };
    let rows = take(&mut walked.rows);
    match caught(
        &stretches,
        mark,
        rows.clone(),
        watched,
        archive,
        (asked, store),
    )
    .await?
    {
        Some(caught) => {
            walked.rows = caught.rows;
            walked.repointed.extend(caught.repointed);
            let left = caught.dated.into_iter();
            left.for_each(|it| oldest(&mut walked.dated, it));
        }
        None => {
            walked.rows = rows;
            walked.owed = before;
        }
    }
    Ok(walked)
}

/// `read`, a read of the local store alone: `None` where that does not hold
/// it. A store that fails, or holds damage, fails.
fn here<T>(read: Result<T, CommitError>) -> Result<Option<T>, CommitError> {
    match read {
        Ok(read) => Ok(Some(read)),
        Err(error) if unreadable_claim(&error) && !corrupt(&error) => {
            tracing::debug!(
                reason = %read_failure(&error),
                "what entered the primary does not read here yet, and fires no rule until it does"
            );
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// What entered or left in `stretches`, oldest first, and then in `rows`, what
/// came since the mark at the tree `mark`, with the installs that left in the
/// stretches: `None` where one does not read here.
///
/// The commits between ran the rules over what they wrote, so what they took
/// back or wrote over is no news, nor is what one stretch brought and a later
/// one took.
async fn caught(
    stretches: &[(&TreeReference, &TreeReference)],
    mark: &TreeReference,
    rows: Vec<Instruction>,
    watched: &Watched,
    archive: &ArchiveScope,
    (asked, store): (Option<&dyn TreeEnv>, &dyn TreeEnv),
) -> Result<Option<Walked>, CommitError> {
    let mut news = News::default();
    let mut caught = Walked::default();
    let next = stretches.iter().skip(1).map(|(since, _)| *since);
    for ((since, upto), next) in stretches.iter().zip(next.chain([mark])) {
        let came = watched.told(archive, since, upto, asked, store).await;
        let Some(came) = here(came)? else {
            return Ok(None);
        };
        let left = installs(from_ref(&came)).into_iter();
        left.for_each(|it| oldest(&mut caught.dated, it));
        caught.repointed.extend(came.repointed);
        news.came(came.rows);
        if *upto != next {
            let wrote = watched.told(archive, upto, next, asked, store).await;
            let Some(wrote) = here(wrote)? else {
                return Ok(None);
            };
            news.wrote(wrote.rows);
        }
    }
    news.came(rows);
    caught.rows = news.0.into_values().flatten().collect();
    Ok(Some(caught))
}

/// What is news to the rules, by the fact: that it entered, that it left, or
/// both where it was written again.
#[derive(Default)]
struct News(BTreeMap<Identity, Vec<Instruction>>);

impl News {
    /// Add `rows`, which others wrote.
    fn came(&mut self, rows: Vec<Instruction>) {
        for (fact, rows) in by_fact(rows) {
            match self.0.entry(fact) {
                Entry::Vacant(new) => {
                    new.insert(rows);
                }
                // Written again, it is as it was. Else the two undo each other.
                Entry::Occupied(mut known) => match (rows.len(), known.get().len()) {
                    (1, 1) => {
                        known.remove();
                    }
                    (1, _) => {
                        known.insert(rows);
                    }
                    _ => {}
                },
            }
        }
    }

    /// Take out what `rows`, which the rules ran over since, changed: also a
    /// fact written again, which woke them then.
    fn wrote(&mut self, rows: Vec<Instruction>) {
        for fact in by_fact(rows).keys() {
            self.0.remove(fact);
        }
    }
}

/// `rows` by the fact each is of.
fn by_fact(rows: Vec<Instruction>) -> BTreeMap<Identity, Vec<Instruction>> {
    let mut facts: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for row in rows {
        facts.entry(identity(row.fact())).or_default().push(row);
    }
    facts
}

/// Ask for what entered `branch` that no commit found here, and for what its
/// rules read of it, so that it is held when the next one looks for it, until
/// `over` is set: then no more is asked for, but what is asked for first
/// ([`Until`]). What does not come stays owed.
pub(crate) async fn fetch_stretches<Env: RuleEnv>(branch: &Branch, over: &AtomicBool, env: &Env) {
    if let Some(head) = branch.revision() {
        let owes = owes_stretches(branch, &head, env).await;
        if !owes.is_empty() {
            came(branch, &head, &owes, &Until::new(env, over)).await;
        }
    }
}

/// Whether something entered `branch` that no commit found here, and all of it
/// is held now, with what its rules read of it: a commit then runs them, and
/// asks no remote.
pub(crate) async fn caught_up<Env: RuleEnv>(branch: &Branch, env: &Env) -> bool {
    let Some(head) = branch.revision() else {
        return false;
    };
    let owes = owes_stretches(branch, &head, env).await;
    !owes.is_empty() && came(branch, &head, &owes, &Here(env)).await
}

/// The stretches owed at the head `head` of `branch`, each once.
async fn owes_stretches<Env>(
    branch: &Branch,
    head: &Revision,
    env: &Env,
) -> Vec<(TreeReference, TreeReference)>
where
    Env: Provider<Resolve> + TreeEnv,
{
    let owed = branch.owed();
    let owed = owed.beside(branch.induction_cell(), Some(head), env);
    let Ok(Some((_, owes))) = owed.await else {
        return Vec::new();
    };
    let marks = owes.behind.iter().flat_map(|behind| &behind.marks);
    let rest = owes.behind.iter().filter_map(|behind| behind.rest.as_ref());
    let stands = marks.map(|mark| &mark.stand).chain(rest);
    let late = owes.moved.iter().flat_map(|late| &late.owed);
    let owed = owes.layers.iter().chain(late);
    let owed = owed.chain(stands.flat_map(|it| &it.owed));
    let mut stretches: Vec<_> = Vec::new();
    for (since, upto) in owed.filter_map(Debt::stretches) {
        let stretch = (since.clone(), upto.clone());
        if !stretches.contains(&stretch) {
            stretches.push(stretch);
        }
    }
    stretches
}

/// Read what entered `branch`, which is at `head`, in `stretches` through
/// `env`, and make the reads its rules make of it: whether nothing is missing.
///
/// All that differs is read, and what the rules watch as the commit that runs
/// them walks it, which passes by other blocks. What fails for another reason
/// than a missing block is left to that commit.
async fn came<Env: RuleEnv>(
    branch: &Branch,
    head: &Revision,
    stretches: &[(TreeReference, TreeReference)],
    env: &Env,
) -> bool {
    let archive = &branch.archive();
    let store = erased(env);
    let (all, watched) = (
        &Watched::all(),
        &Watched::held(archive, &head.tree, store).await,
    );
    let read = stretches.iter().map(async |(since, upto)| {
        let all = all.difference(archive, since, upto, &store);
        let told = watched.difference(archive, since, upto, &store);
        let (all, told) = join(all, told).await;
        fetched(all).and(fetched(told)).map(|told| told.rows)
    });
    let rows: Option<Vec<_>> = join_all(read).await.into_iter().collect();
    let Some(rows) = rows else {
        return false;
    };
    let rows = vec![(memory_layer(), rows.concat())];
    let view = View::at(Live::from(branch), Some(head));
    let composite = Composite::of(view.to_source());
    let reads = Reads {
        composite: &composite,
        durables: &[],
        stacked: false,
        syncing: false,
        state: None,
        asleep: &[],
        unread: false,
        declarations: &Declarations::default(),
        restates: false,
        report: None,
    };
    let changes = &Changes::new();
    let fired = async {
        let lines = Dispatch::over(view.clone(), &composite, env).await?;
        foresee(&lines, reads, changes, rows, None, env).await
    };
    match Box::pin(fired).await {
        Ok(()) => true,
        Err(error) => !not_held(&branch.subject(), &head.tree, &error, &Local(store)).await,
    }
}

/// Bring what the rules of `branch` watch of what differs between the trees
/// `held`, its head, and `adopted`, which a pull is about to move it to.
pub(crate) async fn fetch_watched(
    branch: &Branch,
    held: &TreeReference,
    adopted: &TreeReference,
    store: &dyn TreeEnv,
) {
    let archive = branch.archive();
    let watched = Watched::held(&archive, held, store).await;
    fetched(watched.difference(&archive, held, adopted, &store).await);
}

fn fetched(read: Result<Difference, CommitError>) -> Option<Difference> {
    read.inspect_err(|error| {
        tracing::debug!(
            reason = %read_failure(error),
            "what entered the primary did not all come, and fires no rule until it does"
        );
    })
    .ok()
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
        let kinds = cell(archive, head, &kind, &layer, store);
        let trees = cell(archive, watermark, &tree, &layer, store);
        let (kinds, trees) = try_join(kinds, trees).await?;
        let stands = |kind| matches!(declared(&layer, kind), Declared::Layer(_));
        let is_declared = kinds.iter().any(|(kind, _)| stands(kind));
        let ran = trees
            .iter()
            .filter_map(|(tree, _)| tree_named(tree))
            .collect();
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
        let read = match received(moved, archive, store, &before).await {
            Ok(received) => Ok(received),
            Err(error) if gone.load(Ordering::Relaxed) && unreadable_claim(&error) => {
                tracing::warn!(
                    layer = %moved.durable.layer,
                    reason = %read_failure(&error),
                    "a tree the rules ran over is gone: what the layer received since fires no rule"
                );
                return Ok(Some(Received::default()));
            }
            Err(error) => judge(error, received(moved, archive, &local, &local)).await?,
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
        if let Some((rows, beside, dated)) = received {
            let layer = &moved.durable.layer;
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

/// How many cells [`landing`] and [`places`] read ahead.
const LANDING: usize = 64;

/// Read where the facts `changes` writes into the primary at the head of
/// `view` land, beside what a commit waits for before it writes them: writing
/// a fact reads its cell in the entity index, and the commit then finds it
/// held once its rules have run.
///
/// It only reads ahead. The commit makes the same reads, and answers for one
/// that fails.
pub(super) async fn landing<Env: RuleEnv>(view: &View<'_>, changes: &Changes, env: &Env) {
    let cells: BTreeSet<_> = changes.iter().map(|(of, the, _)| (of, the)).collect();
    cells_ahead(view, cells.into_iter().take(LANDING), env).await;
}

/// Read where those of `rows` lie that `arrived` in the primary, all at once:
/// a rule that fires on them reads each by its entity. Where they are many, some
/// spread evenly over them, which finds the leaves that hold most of them.
pub(super) async fn places<Env: RuleEnv>(
    view: &View<'_>,
    arrived: impl Iterator<Item = (&Entity, &Instruction)>,
    rows: &[Fact],
    env: &Env,
) {
    let attributes: BTreeSet<_> = rows.iter().map(|row| &row.the).collect();
    let arrived = arrived.filter(|(layer, _)| **layer == memory_layer());
    let arrived = arrived.filter_map(|(_, row)| row.asserted());
    let cells: BTreeSet<_> = arrived
        .filter(|fact| attributes.contains(&fact.the))
        .map(|fact| (&fact.of, &fact.the))
        .collect();
    let apart = cells.len().div_ceil(LANDING).max(1);
    cells_ahead(view, cells.into_iter().step_by(apart), env).await;
}

/// Read which concepts `view` marks as commands: what a dispatch asks for once
/// it knows which attributes the rules watch. They are a small range near the
/// triggers in the attribute index, and asked for after them they take a round
/// trip of their own. It only reads ahead.
pub(super) async fn commands_marked<Env: RuleEnv>(view: &View<'_>, env: &Env) {
    if let (Some(branch), Some(head)) = (view.branch(), view.revision()) {
        let store = erased(env);
        let _ = indexed(
            &branch.archive(),
            &head.tree,
            &transient_attr(),
            None,
            store,
        )
        .await;
    }
}

/// Read `cells` of the primary at the head of `view`, together.
async fn cells_ahead<'a, Env: RuleEnv>(
    view: &View<'_>,
    cells: impl Iterator<Item = (&'a Entity, &'a Relation)>,
    env: &Env,
) {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return;
    };
    let archive = &ArchiveScope::new(branch.subject());
    let store = erased(env);
    join_all(cells.map(|(of, the)| on_entity(archive, &head.tree, the, of, store))).await;
}

/// `error` as a commit gives it back where the rules are held here, and it is
/// another fault that kept them from being read.
fn met(error: CommitError) -> CommitError {
    match error {
        CommitError::RulesUnread { reason } => CommitError::Induction(reason),
        error => error,
    }
}

/// What a commit at `view` whose rules failed with `error` leaves owed where
/// what they are, or what one of them reads of the primary, is not here, and
/// the refusal of a commit that cannot wait: none runs, and everything since
/// they last did is owed, what the commit writes with it. So where they are
/// `barred` ([`Arrivals::barred`]). The error where it is
/// another fault, or where nothing keeps what is owed.
///
/// A pull that brings nothing leaves both by reference, and the commit has to
/// land without the remote. An effect that fails alone waits by itself where
/// the commit can say so, and does not come here.
pub(super) async fn unindexed<Env: RuleEnv>(
    view: &View<'_>,
    error: CommitError,
    barred: bool,
    env: &Env,
) -> Result<(Outstanding, CommitError), CommitError> {
    let (Some(branch), Some(head)) = (view.branch(), view.revision()) else {
        return Err(met(error));
    };
    let archive = branch.archive();
    let local = Local(erased(env));
    let refusal = if barred {
        error
    } else if matches!(error, CommitError::RulesUnread { .. }) || error.unfetched() {
        let locally = async {
            for the in [on_attr(), reads_attr(), source_attr()] {
                indexed(&archive, &head.tree, &the, None, &local).await?;
            }
            Ok(())
        };
        let locally: Result<(), CommitError> = locally.await;
        let reason = match locally {
            // Another read of them may still have met a block that is not here.
            Ok(()) => match not_held(&branch.subject(), &head.tree, &error, &local).await {
                true => read_failure(&error),
                false => return Err(met(error)),
            },
            locally => match judge(error, async { locally }).await.map_err(met)? {
                Err(why) => why.reason,
                Ok(()) => {
                    return Err(CommitError::Induction("the rules read after all".into()));
                }
            },
        };
        CommitError::RulesUnread { reason }
    } else if not_held(&branch.subject(), &head.tree, &error, &local).await {
        error
    } else {
        return Err(error);
    };
    let mark = branch.owed();
    let mark = mark
        .beside(branch.induction_cell(), Some(head), env)
        .await?;
    // Never induced, the rules have met what stands.
    let (since, owes) = mark.unwrap_or_else(|| (head.clone(), Owes::default()));
    let left = |behind: Behind| Lagging {
        asleep: None,
        behind,
        ran: Vec::new(),
    };
    let still = |owed: Vec<Debt>| owed.into_iter().map(Owing::still).collect();
    let moved = owes.moved.into_iter();
    let owing = Outstanding {
        layers: still(owes.layers),
        behind: owes.behind.into_iter().map(left).collect(),
        moved: moved.map(|late| (late.rules, still(late.owed))).collect(),
        woke: true,
        skipped: Some(since.tree),
        ..Outstanding::default()
    };
    Ok((owing, refusal))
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
            let Some(watermark) = pointing(owed).or(watermark) else {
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
    store: &dyn TreeEnv,
    earlier: &dyn TreeEnv,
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

    let whole = whole();
    let mut entered = Vec::new();
    let mut left: Option<Vec<Fact>> = None;
    let mut dated: Vec<Dated> = Vec::new();
    for now in &after {
        // A layer pointed nowhere before held nothing.
        let trees: Vec<Option<&TreeReference>> = match before.is_empty() {
            true => vec![None],
            false => before.iter().copied().map(Some).collect(),
        };
        let differences = trees
            .into_iter()
            .map(|then| difference(archive, then, now, &whole, earlier, store));
        let mut every: Option<Vec<Fact>> = None;
        let mut any: Vec<Fact> = Vec::new();
        let differences = try_join_all(differences).await?;
        for install in installs(&differences) {
            oldest(&mut dated, install);
        }
        for Difference { rows, .. } in differences {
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
        let written =
            beneath.map(|then| difference(archive, Some(then), wrote, &whole, earlier, store));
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
    Ok((rows, beside, dated))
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
type Identity = (String, String, u8, Vec<u8>);

fn identity(fact: &Fact) -> Identity {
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

/// What a difference of two trees is confined to.
type Scope = Vec<RangeInclusive<Key>>;

/// Every fact, each once: the entity order.
fn whole() -> Scope {
    vec![
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key(),
    ]
}

/// The relations of the primary a change to which may wake a rule, as the rule
/// indexes name them ([`Dispatch::wakes`]).
///
/// What arrived is read of these alone, and of what the rules themselves are
/// stored as: a fact no rule reads need not be held here for a commit to say
/// that it wakes none.
struct Watched {
    keys: BTreeSet<Entity>,
    /// Whether some rule's are not known, so every fact is read.
    whole: bool,
}

/// The keys the effects and the deductive rules of each of `trees` are filed
/// under, and none where no effect is.
async fn filed(
    archive: &ArchiveScope,
    trees: &[TreeReference],
    store: &dyn TreeEnv,
) -> Result<BTreeSet<Entity>, DialogCorpusError> {
    let files = async |the: Relation| {
        let read = trees
            .iter()
            .map(|tree| indexed(archive, tree, &the, None, store));
        let rows = try_join_all(read).await?;
        let keys = rows
            .into_iter()
            .flatten()
            .filter_map(|(_, key, _)| match key {
                Value::Entity(key) => Some(key),
                _ => None,
            });
        Ok::<_, DialogCorpusError>(keys.collect::<BTreeSet<Entity>>())
    };
    let mut keys = files(on_attr()).await?;
    if !keys.is_empty() {
        keys.extend(files(reads_attr()).await?);
    }
    Ok(keys)
}

impl Watched {
    /// Every relation.
    fn all() -> Self {
        Self {
            keys: BTreeSet::new(),
            whole: true,
        }
    }

    /// Those of the rules that stand at `view`, and of the ones `changes`
    /// installs. Of a layer pointed at several trees the rules of each run, so
    /// those are read too, and no remote is asked for them.
    async fn of<Env: RuleEnv>(
        view: &View<'_>,
        reads: Reads<'_>,
        changes: &Changes,
        env: &Env,
    ) -> Result<Self, CommitError> {
        let rules = Dispatch::over(view.clone(), reads.composite, env).await?;
        let mut keys = rules.wakes(&OverlayTriggers::scan(changes));
        let mut whole = false;
        let rivals = |it: &&DurableLayer| !it.contested.is_empty() || in_part(it);
        for durable in reads.durables.iter().filter(rivals) {
            let archive = ArchiveScope::new(view.subject());
            match filed(&archive, &stands(durable), &Local(erased(env))).await {
                Ok(more) => keys.extend(more),
                Err(_) => whole = true,
            }
        }
        Ok(Self { keys, whole })
    }

    /// Those of the rules the primary's tree `tree` holds, and the layers it
    /// points at, as far as they are held here. No remote is asked for them.
    async fn held(archive: &ArchiveScope, tree: &TreeReference, store: &dyn TreeEnv) -> Self {
        let local = &Local(store);
        let layers = indexed(archive, tree, &branch_tree_attr(), None, local).await;
        let layers = layers.unwrap_or_default();
        let layers = layers.iter().filter_map(|(_, tree, _)| tree_named(tree));
        let trees: BTreeMap<_, _> = layers.map(|tree| (*tree.hash(), tree)).collect();
        let trees = once(tree.clone()).chain(trees.into_values());
        let read = trees.map(async |tree| filed(archive, &[tree], local).await.unwrap_or_default());
        Self {
            keys: join_all(read).await.into_iter().flatten().collect(),
            whole: false,
        }
    }

    /// Where they lie in a tree: in the attribute order, where each is one
    /// range.
    fn ranges(&self) -> Scope {
        if self.whole {
            return whole();
        }
        let own = [
            Selector::new().the_starting_with("dialog.rule/"),
            Selector::new().the(transient_attr()),
            Selector::new().the(branch_tree_attr()),
        ];
        let reaches = self.keys.iter().filter_map(Reach::filed_under);
        let watched = reaches.map(|reach| match reach {
            Reach::Relation(the) => Selector::new().the(the),
            Reach::Domain { domain, shape } => Selector::new()
                .the_starting_with(format!("{domain}/"))
                .with_name_shape(shape),
        });
        // Only a value is placed by the format of the tree.
        let format = Manifest::default();
        let selectors = own.into_iter().chain(watched);
        selectors.map(|it| selector_range(&it, &format)).collect()
    }

    /// [`difference`](Self::difference), of what is held here. Where a remote is
    /// `asked`, all that differs is: the rules it wakes and the next save read
    /// beside it, and would wait for each of those on its own.
    async fn told(
        &self,
        archive: &ArchiveScope,
        then: &TreeReference,
        now: &TreeReference,
        asked: Option<&dyn TreeEnv>,
        store: &dyn TreeEnv,
    ) -> Result<Difference, CommitError> {
        if let Some(asked) = asked {
            let read = Self::all().difference(archive, then, now, asked).await;
            if read.is_ok() {
                return read;
            }
        }
        self.difference(archive, then, now, &Local(store)).await
    }

    /// What differs of them between the trees `then` and `now`, and of what a
    /// rule read that left in between.
    async fn difference(
        &self,
        archive: &ArchiveScope,
        then: &TreeReference,
        now: &TreeReference,
        store: &dyn TreeEnv,
    ) -> Result<Difference, CommitError> {
        let ranges = self.ranges();
        let read = difference(archive, Some(then), now, &ranges, &store, store).await?;
        let (on, index) = (on_attr(), reads_attr());
        let left = read.rows.iter().filter_map(|row| match row {
            Instruction::Retract(Fact {
                the,
                is: Value::Entity(key),
                ..
            }) if [&on, &index].contains(&the) => Some(key),
            _ => None,
        });
        let left: BTreeSet<Entity> = left
            .filter(|key| !self.keys.contains(key))
            .cloned()
            .collect();
        if left.is_empty() || self.whole {
            return Ok(read);
        }
        let more = Self {
            keys: self.keys.union(&left).cloned().collect(),
            whole: false,
        };
        let ranges = more.ranges();
        difference(archive, Some(then), now, &ranges, &store, store).await
    }
}

/// What differs within `scope` between the trees `then`, or none, and `now`,
/// the nodes of `then` read through `earlier`.
async fn difference(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    scope: &Scope,
    earlier: &dyn TreeEnv,
    store: &dyn TreeEnv,
) -> Result<Difference, CommitError> {
    // Walk the tree diff over one order only: each changed fact surfaces
    // once. Reads load through the env exactly as a select's do:
    // a pulled head's changed paths may reference remote-only blocks.
    let subject = Subject::from(archive.subject().clone());
    // The all-zero hash is read as the empty tree.
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));

    // The whole difference is read, so its blocks are asked for together.
    let mode = Prefetch::Eager;
    let diff = previous.differentiate_within_with(&next, scope, &earlier, &store, mode);
    let mut diff = Box::pin(diff);

    let pointer = branch_tree_attr();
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
            }
            continue;
        }
        if !seen.insert((arriving, identity(&fact))) {
            continue;
        }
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
    })
}
