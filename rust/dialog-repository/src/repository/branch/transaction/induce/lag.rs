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
use std::slice::from_ref;
use std::sync::atomic::{AtomicBool, Ordering};

use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::tree::fetch_spilled;
use dialog_corpus::{
    Cardinality, Changes, DialogCorpusError, Entity, EntityKey, Fact, Instruction, Key,
    KeyViewConstruct, State, Value,
};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::selection::Standing;
use dialog_search_tree::{Change as TreeChange, Prefetch};
use futures_util::TryStreamExt as _;
use futures_util::future::{join, join_all, try_join, try_join_all};

use super::{Dispatch, DurableLayer, OverlayTriggers, Reads, RuleEnv, induction_ignores};
use crate::placement::{
    Declared, branch_tree_attr, declared, is_layer, layer_type_attr, memory_layer,
};
use crate::repository::archive::erased;
use crate::repository::branch::induction::{
    Asleep, Behind, Debt, Lagging, Outstanding, Owes, Owing, Rules,
};
use crate::repository::source::{Source, View};
use crate::rules::{derives_attr, source_attr};
use crate::stack::durable::{
    Local, Nodes, Noting, Pointed, Unread, cell, judge, on_entity, read_claim, read_failure,
    standing, tree_named, unreadable_claim,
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
    /// When each rule whose index row left a layer, or was dated anew
    /// there, was installed before.
    pub(super) dated: Vec<Install>,
    /// What each layer that was behind the others and reads again is to
    /// run its rules over, the one least behind first.
    pub(super) turns: Vec<Turn>,
    /// What the rules do not run over in this commit.
    pub(super) owing: Outstanding,
}

/// The layer, the rule, the `on:` entity it was indexed at, and when it was
/// installed there.
pub(super) type Install = (Entity, Entity, Entity, Standing);

/// What came since the rules `own` of a layer last ran, which it reads again
/// to run: `rows` and `dated` are as those of [`Arrivals`].
pub(super) struct Turn {
    pub(super) own: Asleep,
    pub(super) rows: Vec<(Entity, Vec<Instruction>)>,
    pub(super) dated: Vec<Install>,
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
    if still && owes.is_empty() && !reads.durables.iter().any(in_part) {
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
        let primary = Box::pin(primary).await?;
        let dated = installs(from_ref(&primary));
        let owing = Box::pin(left_owed(
            owed,
            primary.repointed,
            (&watermark.tree, &head.tree),
            &archive,
            store,
        ));
        return Ok(Arrivals {
            rows: vec![(memory_layer(), primary.rows)],
            dated: within(&memory_layer(), dated).collect(),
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
    let (primary, mut entered) = Box::pin(try_join(primary, entered)).await?;
    let dated = installs(from_ref(&primary));
    entered.dated.extend(within(&memory_layer(), dated));
    entered.rows.insert(0, (memory_layer(), primary.rows));
    let mut arrivals = Arrivals {
        rows: entered.rows,
        beside: entered.beside,
        rules: entered.rules,
        dated: entered.dated,
        turns: Vec::new(),
        owing: Outstanding {
            layers: entered.owing,
            behind: Vec::new(),
        },
    };
    if behind.is_empty() && entered.passed.is_empty() && !reads.durables.iter().any(in_part) {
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
            let behind = behind.away(&watermark, &owed);
            arrivals.owing.behind.push(Lagging::Stays(behind));
            continue;
        }
        // Where they stand at one mark, what came since is the same.
        let ran_with = |at: &Revision, owes: &[Debt]| at.tree == watermark.tree && owes == owed;
        let since = behind.since.as_ref();
        let level = ran_with(&behind.at, &behind.owed)
            && since.is_none_or(|since| ran_with(&since.at, &since.owed));
        let stands = stands(durable);
        if !in_part(durable) {
            if !level {
                returning.push((behind, durable));
            }
        } else if level
            || (since.is_none() && stands.iter().all(|tree| behind.stood.contains(tree)))
        {
            settled.insert(behind.layer.clone());
            let behind = Behind {
                stood: stands,
                since: None,
                ..behind
            };
            arrivals.owing.behind.push(Lagging::InPart(behind));
        } else {
            returning.push((behind, durable));
        }
    }
    // A rule two of them hold ran last with the one least behind.
    returning.sort_by_key(|(behind, _)| Reverse(behind.at.edition));
    let turns = returning.into_iter().map(|(behind, durable)| {
        // Boxed, so an ordinary commit does not carry it.
        Box::pin(turns(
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
            Turned::Sleeps(behind) => {
                settled.insert(behind.layer.clone());
                let behind = behind.away(&watermark, &owed);
                arrivals.owing.behind.push(Lagging::Stays(behind));
            }
            Turned::Runs {
                turns,
                beside,
                behind,
                stood,
            } => {
                let layer = behind.layer.clone();
                settled.insert(layer.clone());
                // Rules that ran at two marks go on together, and where the
                // layer reads in part with the others, so none may be owed
                // more than those. What else is away has to read first.
                let elsewhere = |owing: &[Owing]| -> Vec<Owing> {
                    let owing = owing.iter().filter(|it| it.debt.layer != layer);
                    owing.cloned().collect()
                };
                let level = elsewhere(&arrivals.owing.layers);
                let together = behind.since.is_some() || stood.is_some();
                if together && turns.iter().any(|(_, owing)| elsewhere(owing) != level) {
                    arrivals.owing.behind.push(Lagging::Stays(behind));
                    continue;
                }
                let (turns, mut owed): (Vec<_>, Vec<_>) = turns.into_iter().unzip();
                let lagging = match stood {
                    Some(stood) => Lagging::InPart(Behind {
                        stood,
                        since: None,
                        ..behind
                    }),
                    None => Lagging::Ran {
                        layer,
                        owed: owed.pop().unwrap_or_default(),
                    },
                };
                for (layer, sources) in beside {
                    if !arrivals.beside.iter().any(|(held, _)| *held == layer) {
                        arrivals.rules = None;
                        let sources = sources.into_iter();
                        let named = sources.map(|source| (layer.clone(), source));
                        arrivals.beside.extend(named);
                    }
                }
                arrivals.owing.behind.push(lagging);
                arrivals.turns.extend(turns);
            }
        }
    }
    let mut late: Vec<Lagging> = Vec::new();
    for durable in reads.durables {
        if entered.passed.contains(&durable.layer) && runs_rules(durable, env).await? {
            settled.insert(durable.layer.clone());
            late.push(Lagging::Stays(lagging(durable, &watermark, &owed)));
        }
    }
    late.retain(|late| {
        let mut behind = arrivals.owing.behind.iter();
        !behind.any(|it| it.layer() == late.layer())
    });
    let left = left_behind(reads.durables, &watermark, &owed);
    late.extend(left.filter(|left| !settled.contains(left.layer())));
    arrivals.owing.behind.extend(late);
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

/// The layers of `durables` that are away, or read in part, the rules that do
/// not run left at the mark `at` with `owed` still to run over.
fn left_behind<'d>(
    durables: &'d [DurableLayer],
    at: &'d Revision,
    owed: &'d [Debt],
) -> impl Iterator<Item = Lagging> + 'd {
    let left = durables.iter().filter(|durable| in_part(durable));
    left.map(move |durable| {
        let behind = lagging(durable, at, owed);
        match away(durable) {
            true => Lagging::Stays(behind),
            false => Lagging::InPart(Behind {
                stood: stands(durable),
                ..behind
            }),
        }
    })
}

fn lagging(durable: &DurableLayer, at: &Revision, owed: &[Debt]) -> Behind {
    Behind {
        layer: durable.layer.clone(),
        at: at.clone(),
        owed: owed.to_vec(),
        stood: Vec::new(),
        since: None,
    }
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
    /// Behind them still, and none of its rules run: a tree whose rules ran
    /// is away, so they cannot be told from those that did not.
    Sleeps(Behind),
    /// Its rules run over each of `turns`, and are left with what is beside
    /// it.
    Runs {
        turns: Vec<(Turn, Vec<Owing>)>,
        beside: Vec<(Entity, Vec<Source>)>,
        /// Where it stood.
        behind: Behind,
        /// Where a claim of it does not read, the trees whose rules are not
        /// behind once the turns are taken.
        stood: Option<Vec<TreeReference>>,
    },
}

/// The [`turn`] of a layer that was `behind` the others, or the two of one
/// whose rules last ran at two marks.
#[allow(clippy::too_many_arguments)]
async fn turns<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    behind: Behind,
    durable: &DurableLayer,
    head: &Revision,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<Turned, CommitError> {
    let turn = |behind: Behind, rules: Rules| {
        turn(
            view, reads, changes, behind, rules, durable, head, archive, env,
        )
    };
    if away_since(&behind, durable, archive, env).await? {
        return Ok(Turned::Sleeps(behind));
    }
    let but = Rules::But(behind.stood.clone());
    let Some(since) = behind.since.clone() else {
        return turn(behind, but).await;
    };
    let later = Behind {
        at: since.at,
        owed: since.owed,
        ..behind.clone()
    };
    let of = Rules::Of(behind.stood.clone());
    let (later, earlier) = try_join(turn(later, of), turn(behind.clone(), but)).await?;
    Ok(match (later, earlier) {
        (Turned::Waits(_) | Turned::Sleeps(_), _) | (_, Turned::Waits(_) | Turned::Sleeps(_)) => {
            Turned::Waits(behind)
        }
        (Turned::Joins, Turned::Joins) => Turned::Joins,
        (
            Turned::Joins,
            Turned::Runs {
                turns,
                beside,
                stood,
                ..
            },
        )
        | (
            Turned::Runs {
                turns,
                beside,
                stood,
                ..
            },
            Turned::Joins,
        ) => Turned::Runs {
            turns,
            beside,
            behind,
            stood,
        },
        (
            Turned::Runs {
                mut turns,
                mut beside,
                stood,
                ..
            },
            Turned::Runs {
                turns: more,
                beside: others,
                ..
            },
        ) => {
            turns.extend(more);
            beside.extend(others);
            Turned::Runs {
                turns,
                beside,
                behind,
                stood,
            }
        }
    })
}

/// Whether a tree of `durable` whose rules ran while it was `behind` cannot
/// be read now, and may be later. One that is gone for good is not waited for.
async fn away_since<Env: RuleEnv>(
    behind: &Behind,
    durable: &DurableLayer,
    archive: &ArchiveScope,
    env: &Env,
) -> Result<bool, CommitError> {
    let store = erased(env);
    let local = Local(store);
    let stands = stands(durable);
    for tree in behind.stood.iter().filter(|tree| !stands.contains(tree)) {
        let (source, layer) = (source_attr(), &durable.layer);
        if let Err(error) = on_entity(archive, tree, &source, layer, store).await {
            let locally = async { Ok(on_entity(archive, tree, &source, layer, &local).await?) };
            if let Err(why) = judge(error.into(), locally).await?
                && why.later
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

/// What came since `rules` of `durable`, a layer that was `behind` the others
/// and reads again, last ran, up to `head`.
///
/// A tree of the primary or of a layer the rules ran over that is gone tells
/// nothing of what came since, as in [`layers`].
#[allow(clippy::too_many_arguments)]
async fn turn<Env: RuleEnv>(
    view: &View<'_>,
    reads: Reads<'_>,
    changes: &Changes,
    behind: Behind,
    rules: Rules,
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
    let primary = match still {
        true => Difference::default(),
        false => match difference(archive, Some(then), &head.tree, &before, store).await {
            Ok(difference) => difference,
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
                    Ok(difference) => difference,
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
    let mut dated = entered.dated;
    dated.extend(within(&memory_layer(), installs(from_ref(&primary))));
    let mut rows = vec![(memory_layer(), primary.rows)];
    rows.extend(entered.rows);
    let mut beside: Vec<(Entity, Vec<Source>)> = Vec::new();
    for (layer, source) in entered.beside {
        match beside.iter_mut().find(|(held, _)| *held == layer) {
            Some((_, sources)) => sources.push(source),
            None => beside.push((layer, vec![source])),
        }
    }
    let own = Asleep {
        layer: behind.layer.clone(),
        rules,
    };
    Ok(Turned::Runs {
        turns: vec![(Turn { own, rows, dated }, entered.owing)],
        beside,
        behind,
        stood: in_part(durable).then(|| stands(durable)),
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
    for now in &after {
        // A layer pointed nowhere before held nothing.
        let trees: Vec<Option<&TreeReference>> = match before.is_empty() {
            true => vec![None],
            false => before.iter().copied().map(Some).collect(),
        };
        let differences = trees
            .into_iter()
            .map(|then| difference(archive, then, now, earlier, store));
        let mut every: Option<Vec<Fact>> = None;
        let mut any: Vec<Fact> = Vec::new();
        let differences = try_join_all(differences).await?;
        for install in installs(&differences) {
            newest(&mut dated, install);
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
        let written = beneath.map(|then| difference(archive, Some(then), wrote, earlier, store));
        let written = try_join_all(written).await?;
        // A rule it dated anew stood at that date before the rest arrived.
        dated.retain(|(rule, key, _)| {
            let mut own = written.iter().flat_map(|written| &written.entered);
            !own.any(|(of, at)| of == rule && at == key)
        });
        let own = written.into_iter().map(|written| parted(written.rows).0);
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
    Ok((rows, beside, dated))
}

/// The installs that left the trees `differences` compare one tree with, the
/// newest where several held a rule. A rule one of them holds as that tree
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
            newest(&mut dated, install.clone());
        }
    }
    dated
}

/// `install` among `dated`, one an index row: the newest.
fn newest(dated: &mut Vec<Dated>, install: Dated) {
    match dated
        .iter_mut()
        .find(|(rule, key, _)| (rule, key) == (&install.0, &install.1))
    {
        Some(held) => held.2 = held.2.clone().max(install.2),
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
            Instruction::Assert(fact, _) => added.push(fact),
            Instruction::Retract(fact) => removed.push(fact),
        }
    }
    (added, removed)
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
    let mut left = Vec::new();
    let mut entered = Vec::new();
    let derives = derives_attr();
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
                false => left.push((rule, key, {
                    let versions: Vec<_> = datum.versions().copied().collect();
                    Standing::new(standing(&versions))
                })),
            }
        }
        rows.push(if arriving {
            Instruction::Assert(fact, Cardinality::Many)
        } else {
            Instruction::Retract(fact)
        });
    }
    Ok(Difference {
        rows,
        left,
        entered,
        repointed,
    })
}
