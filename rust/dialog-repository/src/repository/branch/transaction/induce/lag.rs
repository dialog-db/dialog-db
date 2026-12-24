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
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, EntityKey, Fact, Instruction, Key,
    KeyViewConstruct, State,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_search_tree::{Change as TreeChange, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::{join, join_all, try_join, try_join_all};

use super::{Dispatch, DurableLayer, OverlayTriggers, Reads, RuleEnv, induction_ignores};
use crate::placement::{
    Declared, branch_tree_attr, declared, is_layer, layer_type_attr, memory_layer,
};
use crate::repository::archive::erased;
use crate::repository::branch::induction::{Behind, Debt, Lagging, Outstanding, Owes, Owing};
use crate::repository::source::{Source, View};
use crate::stack::durable::{
    Local, Nodes, Noting, Pointed, Unread, cell, judge, on_entity, read_claim, read_failure,
    tree_named, unreadable_claim,
};
use crate::{CommitError, Index, Revision, TreeEnv, TreeReference};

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
    /// What each layer that was behind the others and reads again is to
    /// run its rules over, the one least behind first.
    pub(super) turns: Vec<Turn>,
    /// What the rules do not run over in this commit.
    pub(super) owing: Outstanding,
}

/// What came since the rules of `layer` last ran, which it reads again to
/// run: `rows` is as [`Arrivals::rows`].
pub(super) struct Turn {
    pub(super) layer: Entity,
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
}

/// What entered or left the durable layers.
#[derive(Default)]
struct Entered<'a> {
    rows: Vec<(Entity, Vec<Instruction>)>,
    beside: Vec<(Entity, Source)>,
    rules: Option<Dispatch<'a>>,
    owing: Vec<Owing>,
    /// The layers that stand at a tree whose difference does not read.
    passed: Vec<Entity>,
}

/// What entered or left one durable layer, and the lines at the other trees
/// it is pointed at.
type Received = (Vec<Instruction>, Vec<Source>);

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
        let stands: Vec<TreeReference> = claims(self.durable)
            .into_iter()
            .map(|claim| claim.tree)
            .collect();
        let debt = match caught_up && self.reads {
            true => Debt::new(self.ran.layer, stands.clone()),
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
    let mark = branch.owed().beside(branch.induction_cell(), env);
    let Some((watermark, owes)) = mark.await? else {
        // Never induced: adopt the head, fire-forward only.
        let behind = left_behind(reads.durables, head, &[]).collect();
        return Ok(Arrivals {
            owing: Outstanding {
                behind,
                ..Outstanding::default()
            },
            ..Arrivals::default()
        });
    };
    let still = watermark.tree == head.tree;
    if still && owes.is_empty() && !reads.durables.iter().any(away) {
        return Ok(Arrivals::default());
    }
    let Owes {
        layers: owed,
        behind,
    } = owes;
    let archive = ArchiveScope::new(branch.subject());
    let store = erased(env);
    let primary = async {
        if still {
            return Ok(Difference::default());
        }
        difference(&archive, Some(&watermark.tree), &head.tree, &store, store)
            .await
            .map_err(|error| {
                CommitError::Induction(format!("watermark diff: {}", read_failure(&error)))
            })
    };
    if !reads.stacked {
        let Difference { rows, repointed } = Box::pin(primary).await?;
        let owing = Box::pin(left_owed(
            owed,
            repointed,
            (&watermark.tree, &head.tree),
            &archive,
            store,
        ));
        return Ok(Arrivals {
            rows: vec![(memory_layer(), rows)],
            owing: Outstanding {
                layers: owing.await?,
                behind: behind.into_iter().map(Lagging::Stays).collect(),
            },
            ..Arrivals::default()
        });
    }
    let since = Since {
        watermark: (!still).then_some(&watermark.tree),
        owed: &owed,
    };
    let entered = layers(view, reads, changes, since, &archive, env);
    // Boxed, so a commit nothing arrived before does not carry it.
    let (Difference { rows, .. }, mut entered) = Box::pin(try_join(primary, entered)).await?;
    entered.rows.insert(0, (memory_layer(), rows));
    let mut arrivals = Arrivals {
        rows: entered.rows,
        beside: entered.beside,
        rules: entered.rules,
        turns: Vec::new(),
        owing: Outstanding {
            layers: entered.owing,
            behind: Vec::new(),
        },
    };
    if behind.is_empty() && entered.passed.is_empty() && !reads.durables.iter().any(away) {
        return Ok(arrivals);
    }

    // A layer behind that the stack does not hold any more has no rules.
    let mut returning = Vec::new();
    let mut settled: BTreeSet<Entity> = BTreeSet::new();
    for behind in behind {
        let Some(durable) = reads.durables.iter().find(|it| it.layer == behind.layer) else {
            continue;
        };
        if away(durable) {
            settled.insert(behind.layer.clone());
            arrivals.owing.behind.push(Lagging::Stays(behind));
        } else if behind.at.tree != watermark.tree || behind.owed != owed {
            returning.push((behind, durable));
        }
    }
    // A rule two of them hold ran last with the one least behind.
    returning.sort_by_key(|(behind, _)| Reverse(behind.at.edition));
    let turns = returning.into_iter().map(|(behind, durable)| {
        // Boxed, so an ordinary commit does not carry it.
        Box::pin(turn(
            view, reads, changes, behind, durable, head, &archive, env,
        ))
    });
    for turned in try_join_all(turns).await? {
        match turned {
            Turned::Joins => {}
            Turned::Waits(behind) => {
                settled.insert(behind.layer.clone());
                arrivals.owing.behind.push(Lagging::Stays(behind));
            }
            Turned::Runs {
                turn,
                beside,
                owed: owing,
            } => {
                for (layer, sources) in beside {
                    if !arrivals.beside.iter().any(|(held, _)| *held == layer) {
                        arrivals.rules = None;
                        let sources = sources.into_iter();
                        let named = sources.map(|source| (layer.clone(), source));
                        arrivals.beside.extend(named);
                    }
                }
                settled.insert(turn.layer.clone());
                arrivals.owing.behind.push(Lagging::Ran {
                    layer: turn.layer.clone(),
                    owed: owing,
                });
                arrivals.turns.push(turn);
            }
        }
    }
    let mut late: Vec<Lagging> = left_behind(reads.durables, &watermark, &owed).collect();
    for durable in reads.durables {
        if entered.passed.contains(&durable.layer) && runs_rules(durable, env).await? {
            late.push(lagging(durable, &watermark, &owed));
        }
    }
    late.retain(|late| !settled.contains(late.layer()));
    arrivals.owing.behind.extend(late);
    Ok(arrivals)
}

/// Whether no claim of the pointer of `durable` reads, so its rules cannot
/// run.
fn away(durable: &DurableLayer) -> bool {
    durable.revision.is_none() && !unread(durable).is_empty()
}

/// The layers of `durables` that are away, their rules left at the mark `at`
/// with `owed` still to run over.
fn left_behind<'d>(
    durables: &'d [DurableLayer],
    at: &'d Revision,
    owed: &'d [Debt],
) -> impl Iterator<Item = Lagging> + 'd {
    let away = durables.iter().filter(|durable| away(durable));
    away.map(move |durable| lagging(durable, at, owed))
}

fn lagging(durable: &DurableLayer, at: &Revision, owed: &[Debt]) -> Lagging {
    Lagging::Stays(Behind {
        layer: durable.layer.clone(),
        at: at.clone(),
        owed: owed.to_vec(),
    })
}

/// Whether the layer `durable`, which reads, holds a rule that runs. One
/// with rival claims may hold one in any of them, and counts as holding one.
async fn runs_rules<Env: RuleEnv>(durable: &DurableLayer, env: &Env) -> Result<bool, CommitError> {
    if !durable.contested.is_empty() {
        return Ok(true);
    }
    let line = durable.view_at(durable.revision.as_ref());
    Ok(Dispatch::resolve(line, env).await?.watches())
}

/// How a layer that was behind the others, and reads again, goes on.
enum Turned {
    /// With the others: it holds no rule, or what came since its rules ran
    /// is not to be told.
    Joins,
    /// Behind them still.
    Waits(Behind),
    /// Its rules run over `turn`, and are left with `owed`.
    Runs {
        turn: Turn,
        beside: Vec<(Entity, Vec<Source>)>,
        owed: Vec<Owing>,
    },
}

/// What came since the rules of `durable`, a layer that was `behind` the
/// others and reads again, last ran, up to `head`.
///
/// A tree of the primary or of a layer the rules ran over that is gone tells
/// nothing of what came since, as in [`layers`].
#[allow(clippy::too_many_arguments)]
async fn turn<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    behind: Behind,
    durable: &DurableLayer,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Turned, CommitError> {
    if !runs_rules(durable, env).await? {
        return Ok(Turned::Joins);
    }
    let store = erased(env);
    let local = Local(store);
    let then = &behind.at.tree;
    let still = *then == head.tree;
    let gone = AtomicBool::new(false);
    let before = Noting { store, gone: &gone };
    let rows = match still {
        true => Vec::new(),
        false => match difference(archive, Some(then), &head.tree, &before, store).await {
            Ok(difference) => difference.rows,
            Err(error) if gone.load(Ordering::Relaxed) && unreadable_claim(&error) => {
                tracing::warn!(
                    layer = %durable.layer,
                    reason = %read_failure(&error),
                    "the tree the rules of a layer last ran at is gone: what came since fires none of them"
                );
                return Ok(Turned::Joins);
            }
            Err(error) => {
                let locally = difference(archive, Some(then), &head.tree, &local, &local);
                match judge(error, locally).await? {
                    Ok(difference) => difference.rows,
                    Err(why) => {
                        pass_over(durable, &why);
                        return Ok(Turned::Waits(behind));
                    }
                }
            }
        },
    };
    let since = Since {
        watermark: (!still).then_some(then),
        owed: &behind.owed,
    };
    let entered = layers(view, reads, changes, since, archive, env).await?;
    if entered.passed.contains(&durable.layer) {
        return Ok(Turned::Waits(behind));
    }
    let mut rows = vec![(memory_layer(), rows)];
    rows.extend(entered.rows);
    let mut beside: Vec<(Entity, Vec<Source>)> = Vec::new();
    for (layer, source) in entered.beside {
        match beside.iter_mut().find(|(held, _)| *held == layer) {
            Some((_, sources)) => sources.push(source),
            None => beside.push((layer, vec![source])),
        }
    }
    Ok(Turned::Runs {
        turn: Turn {
            layer: behind.layer,
            rows,
        },
        beside,
        owed: entered.owing,
    })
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
    let owing = owed.into_iter().map(|debt| Owing {
        debt,
        caught_up: false,
        stands: Vec::new(),
    });
    Ok(owing.collect())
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
    Reads {
        composite,
        durables,
        ..
    }: Reads<'a>,
    changes: &Changes,
    since: Since<'_>,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Entered<'a>, CommitError> {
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
            pass_over(durable, &why);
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
                pass_over(moved.durable, &why);
                None
            }
        })
    });
    let landing = async {
        if let Some(head) = view.revision()
            && !reading.is_empty()
        {
            landing(changes, &head.tree, archive, store).await;
        }
    };
    let (received, ()) = Box::pin(join(try_join_all(received), landing)).await;
    for (moved, received) in reading.into_iter().zip(received?) {
        let caught_up = received.is_some();
        if !caught_up {
            arrivals.passed.push(moved.durable.layer.clone());
        }
        if let Some((rows, beside)) = received {
            let layer = &moved.durable.layer;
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

/// How many cells [`landing`] reads ahead.
const LANDING: usize = 64;

/// Read where the facts `changes` writes into the primary at `head` land,
/// beside what the layers received: writing a fact reads its cell in the
/// entity index, and the commit then finds it held once its rules have run.
///
/// It only reads ahead. The commit makes the same reads, and answers for one
/// that fails.
async fn landing(
    changes: &Changes,
    head: &TreeReference,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
) {
    let cells: BTreeSet<_> = changes.iter().map(|(of, the, _)| (of, the)).collect();
    let cells = cells.into_iter().take(LANDING);
    join_all(cells.map(|(of, the)| on_entity(archive, head, the, of, store))).await;
}

fn pass_over(durable: &DurableLayer, why: &Unread) {
    tracing::warn!(
        layer = %durable.layer,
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
    let news = |claim: &Pointed| !ran.ran.contains(&claim.tree);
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
/// it while it was owed has not: the rules ran over it as it was written.
///
/// The trees the rules ran over are read through `earlier`, and those that
/// arrived through `store`.
async fn received(
    Moved { durable, ran, .. }: &Moved<'_>,
    archive: &ArchiveScope,
    store: &dyn TreeEnv,
    earlier: &dyn Nodes,
) -> Result<Received, CommitError> {
    let before = &ran.ran;
    let stands = durable.revision.as_ref().map(|revision| &revision.tree);
    let mut beside = Vec::new();
    let mut after = Vec::new();
    let mut kept = false;
    for claim in claims(durable) {
        let known = before.contains(&claim.tree);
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
    for now in &after {
        // A layer pointed nowhere before held nothing.
        let trees: Vec<Option<&TreeReference>> = match before.is_empty() {
            true => vec![None],
            false => before.iter().map(Some).collect(),
        };
        let differences = trees
            .into_iter()
            .map(|then| facts(archive, then, now, earlier, store));
        let mut every: Option<Vec<Fact>> = None;
        let mut any: Vec<Fact> = Vec::new();
        for (added, removed) in try_join_all(differences).await? {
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
        let own = written.into_iter().map(|(added, _)| added);
        let own = own.reduce(|own, added| common(own, &added));
        let own: BTreeSet<_> = own.iter().flatten().map(identity).collect();
        entered.retain(|fact| !own.contains(&identity(fact)));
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
    Ok((rows, beside))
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

/// The facts the tree `now` holds and `then`, or no tree, does not, and
/// those it does not and `then` does.
async fn facts(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    earlier: &dyn Nodes,
    store: &dyn TreeEnv,
) -> Result<(Vec<Fact>, Vec<Fact>), CommitError> {
    let (mut added, mut removed) = (Vec::new(), Vec::new());
    for row in difference(archive, then, now, earlier, store).await?.rows {
        match row {
            Instruction::Assert(fact, _) => added.push(fact),
            Instruction::Retract(fact) => removed.push(fact),
        }
    }
    Ok((added, removed))
}

/// What differs between two trees.
#[derive(Default)]
struct Difference {
    /// The facts, but for the version-control records.
    rows: Vec<Instruction>,
    /// The entities whose pointer to a tree differs.
    repointed: BTreeSet<Entity>,
}

/// What differs between the trees `then`, or none, and `now`, the nodes of
/// `then` read through `earlier`.
async fn difference(
    archive: &ArchiveScope,
    then: Option<&TreeReference>,
    now: &TreeReference,
    earlier: &dyn Nodes,
    store: &dyn TreeEnv,
) -> Result<Difference, CommitError> {
    // Walk the tree diff over the EAV region only: each changed fact
    // surfaces once. Reads load through the env exactly as a select's do:
    // a pulled head's changed paths may reference remote-only blocks.
    let subject = Subject::from(archive.subject().clone());
    // The all-zero hash is read as the empty tree.
    let previous = then.map_or([0; 32], |tree| *tree.hash());
    let now_nodes: &dyn Nodes = &store;
    let previous = Index::at(subject.clone(), NodeHash::from(previous));
    let next = Index::at(subject, NodeHash::from(*now.hash()));

    let scope = vec![
        <EntityKey<Key> as KeyViewConstruct>::min().into_key()
            ..=<EntityKey<Key> as KeyViewConstruct>::max().into_key(),
    ];
    // The whole difference is read, so its blocks are asked for together.
    let mode = Prefetch::Eager;
    let diff = previous.differentiate_within_with(&next, &scope, &earlier, &now_nodes, mode);
    let mut diff = Box::pin(diff);

    let pointer = branch_tree_attr();
    let mut rows = Vec::new();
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
        rows.push(if arriving {
            Instruction::Assert(fact, Cardinality::Many)
        } else {
            Instruction::Retract(fact)
        });
    }
    Ok(Difference { rows, repointed })
}
