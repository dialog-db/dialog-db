//! What a cell holds that is newer than the fact an effect fires for.
//!
//! What an effect writes for a fact that arrived is as old as the fact, so a
//! value of the cell written by a later revision stays, whoever wrote it and
//! whether it was here before the fact came or came with it. Only the effect's
//! own answer does not: a total over what this replica held is newer than a
//! quantity that arrives late, and has to be written again.
//!
//! Nothing stored says who wrote a value. So where a cell holds a newer one,
//! the effect is evaluated about the cell's entity over each side as it stood
//! before the merge, this replica's and the head the pull brought. What it
//! concluded on either is its own, and any other value is somebody else's. Few
//! writes ask: the cell has to hold a newer value than the fact, and another
//! than the effect writes.

use std::collections::BTreeSet;
use std::ops::Range;

use dialog_corpus::{Entity, Relation, Value};
use dialog_effects::archive::prelude::ArchiveScope;
use dialog_query::rule::write::Polarity;
use dialog_query::selection::Standing;
use dialog_query::{Any, Environment, EvaluationError, InductiveRule, Match, Planner, Term};
use futures_util::future::try_join_all;

use super::later::{Cause, Order};
use super::trigger::{Stimulus, arrivals_undone};
use super::{Install, WrittenHead, bind_seed, evaluation, written_heads};
use crate::CommitError;
use crate::repository::branch::session::{Composite, QueryEnv};
use crate::repository::branch::transaction::succession::newest;
use crate::repository::source::Unreadable;
use crate::stack::durable::read_claims;

/// What the state before what arrived is made of.
#[derive(Clone, Copy)]
pub(super) struct Before<'o> {
    pub(super) composite: &'o Composite,
    /// The rows the first round reacted to.
    pub(super) stimulus: &'o Stimulus,
    /// The ones of them that arrived.
    pub(super) arrived: &'o Range<usize>,
    pub(super) dated: &'o [Install],
}

/// A cell an effect writes one value into: its layer, or none for the primary.
type Cell = (Option<Entity>, Entity, Relation);

/// One write of an effect for a fact that arrived.
struct Write<'w> {
    /// Its place in the heads: the match, and the write of it.
    at: (usize, usize),
    cell: Cell,
    is: &'w Value,
    cause: &'w Cause,
    /// Whether the value was replaced or taken back after the cause.
    replaced: bool,
}

/// Take out of `heads`, what the matches of `rule` write each for its cause,
/// every value that was replaced or taken back after the cause, or whose cell
/// holds a newer one, unless what stands in the cell is the rule's own.
pub(super) async fn keep_newer(
    rule: &InductiveRule,
    view: &QueryEnv<'_>,
    order: &Order<'_>,
    heads: &mut [Result<WrittenHead, CommitError>],
    causes: &[Option<Cause>],
) -> Result<(), CommitError> {
    // What the store holds, without what this commit writes: the caller held
    // the effect to that already.
    let stored = view.restaged(Vec::new());
    let mut left: BTreeSet<(usize, usize)> = BTreeSet::new();
    let mut written: Vec<Write<'_>> = Vec::new();
    for (matched, (head, cause)) in heads.iter().zip(causes).enumerate() {
        let (Ok(cells), Some(cause)) = (head, cause) else {
            continue;
        };
        for (at, (polarity, of, the, is, cardinality, _, layer)) in cells.iter().enumerate() {
            if *polarity == Polarity::Retract || !cause.is_of(layer.as_ref()) {
                continue;
            }
            let (at, replaced) = ((matched, at), order.replaced_after(cause, of, the, is));
            if cardinality.elects() {
                let cell = (layer.clone(), of.clone(), the.clone());
                written.push(Write {
                    at,
                    cell,
                    is,
                    cause,
                    replaced,
                });
            } else if replaced {
                left.insert(at);
            }
        }
    }
    let held = written.iter().map(async |write| {
        let (layer, of, the) = &write.cell;
        let held = newest(&stored, the, of, layer.as_ref(), write.is).await?;
        let newer = |(value, at): &(Value, Option<Standing>)| {
            !value.reads_as(write.is) && at.as_ref().is_some_and(|at| write.cause.is_before(at))
        };
        Ok::<_, CommitError>(held.filter(newer).map(|(value, _)| value))
    });
    let held = try_join_all(held).await?;
    let mut newer: Vec<(&Write<'_>, Value)> = Vec::new();
    for (write, held) in written.iter().zip(held) {
        match held {
            Some(held) => newer.push((write, held)),
            None if write.replaced => {
                left.insert(write.at);
            }
            None => {}
        }
    }
    if !newer.is_empty() {
        let about: BTreeSet<&Entity> = newer.iter().map(|(write, _)| &write.cell.1).collect();
        let sides = sides(view, order.before).await?;
        let asked = sides
            .iter()
            .flat_map(|side| about.iter().map(move |of| concluded(rule, side, of)));
        let concluded: Vec<(Cell, Value)> =
            try_join_all(asked).await?.into_iter().flatten().collect();
        for (write, held) in newer {
            let mut own = concluded.iter().filter(|(cell, _)| *cell == write.cell);
            if !own.any(|(_, is)| is.reads_as(&held)) {
                left.insert(write.at);
            }
        }
    }
    for (matched, head) in heads.iter_mut().enumerate() {
        if let Ok(cells) = head {
            let mut at = 0..;
            cells.retain(|_| at.next().is_none_or(|at| !left.contains(&(matched, at))));
        }
    }
    Ok(())
}

/// The states a newer value may have been concluded over: this replica's
/// without what arrived, and that of each head it was pulled from, whose tree
/// says where the durable layers stood there. A layer whose tree there is not
/// to be had fails the read that takes it, as one here does.
async fn sides<'a>(
    view: &QueryEnv<'a>,
    before: Before<'_>,
) -> Result<Vec<QueryEnv<'a>>, CommitError> {
    let Before {
        composite,
        stimulus,
        arrived,
        dated,
    } = before;
    let here = arrivals_undone(view, composite, stimulus.placed(arrived), dated);
    let mut sides = vec![here];
    let Some(line) = composite.sources.first() else {
        return Ok(sides);
    };
    let Some(branch) = line.as_view().branch() else {
        return Ok(sides);
    };
    for head in branch.based().pulled() {
        let mut there = composite.clone();
        there.sources[0] = line.standing_at(Some(head.clone()));
        there.memories.clear();
        let layers = there.sources.iter_mut().zip(&composite.names);
        let layers = layers.filter_map(|(source, name)| Some((source, name.as_ref()?)));
        let moved = layers.map(async |(source, layer)| {
            let archive = ArchiveScope::new(source.as_view().subject());
            let claims = read_claims(&archive, &head.tree, layer, view.env()).await?;
            *source = match claims.newest() {
                Some(Err((claim, why))) => source.unread_at(Unreadable {
                    layer: layer.clone(),
                    tree: claim.tree.to_string(),
                    reason: why.reason.clone(),
                }),
                Some(Ok(revision)) => source.standing_at(Some(revision.clone())),
                None => source.standing_at(None),
            };
            Ok::<_, CommitError>(())
        });
        try_join_all(moved).await?;
        sides.push(view.recomposed(there, Vec::new()));
    }
    Ok(sides)
}

/// What `rule` concludes about `of` over `view`, by the cell it writes it
/// into. Where the data or the rule raises an error it concludes nothing.
async fn concluded(
    rule: &InductiveRule,
    view: &QueryEnv<'_>,
    of: &Entity,
) -> Result<Vec<(Cell, Value)>, CommitError> {
    let mut terms: Vec<&Term<Any>> = Vec::new();
    for (polarity, write) in rule.writes().iter() {
        if polarity == Polarity::Assert && !terms.contains(&&write.of) {
            terms.push(&write.of);
        }
    }
    let mut found = Vec::new();
    for term in terms {
        let planned = || {
            let (mut matched, mut scope) = (Match::new(), Environment::new());
            let about = Value::Entity(of.clone());
            if !bind_seed(&mut matched, &mut scope, Some(term), about) {
                return None;
            }
            let analysis = rule.analysis();
            let planner = Planner::with_types(analysis.premises.clone(), analysis.types.clone());
            let plan = planner.plan_seeded(&scope, &matched).ok()??;
            Some((plan, matched))
        };
        if planned().is_none() {
            continue;
        }
        let evaluated = view.setting_aside(|| {
            let (plan, matched) = planned().expect("a body planned once is planned again");
            view.collect(plan.evaluate(matched.seed(), view))
        });
        let matches: Result<Vec<Match>, EvaluationError> = evaluated.await;
        match matches {
            Ok(matches) => found.extend(written_heads(rule, &matches).into_iter().flatten()),
            Err(error) => {
                evaluation(rule, "what it concluded before", error)?;
            }
        }
    }
    let asserted = found.into_iter().flatten();
    let asserted = asserted.filter(|(polarity, ..)| *polarity == Polarity::Assert);
    Ok(asserted
        .map(|(_, of, the, is, _, _, layer)| ((layer, of, the), is))
        .collect())
}
