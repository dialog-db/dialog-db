//! What a cell holds that is newer than the fact an effect fires for.
//!
//! What an effect writes for a fact that arrived is as old as the fact, so a
//! value of the cell written by a later revision stays, whoever wrote it and
//! whether it was here before the fact came or came with it. Only the effect's
//! own answer does not: a total over what this replica held is newer than a
//! quantity that arrives late, and has to be written again.
//!
//! Nothing stored says who wrote a value. So where a cell holds a newer one,
//! the effect is evaluated about the cell's entity over the state without what
//! arrived: what it concluded there is its own, and any other value is
//! somebody else's. Few writes ask: the cell has to hold a newer value than
//! the fact, and another than the effect writes.

use std::collections::BTreeSet;
use std::ops::Range;

use dialog_corpus::{Entity, Relation, Value};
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

/// Take out of `heads`, what the matches of `rule` write each for its cause,
/// every value whose cell holds a newer one that is not the rule's own.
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
    let mut written: Vec<(Cell, &Value, &Cause)> = Vec::new();
    for (head, cause) in heads.iter().zip(causes) {
        let (Ok(cells), Some(cause)) = (head, cause) else {
            continue;
        };
        for (polarity, of, the, is, cardinality, _, layer) in cells {
            if *polarity == Polarity::Assert && cardinality.elects() && cause.is_of(layer.as_ref())
            {
                let cell = (layer.clone(), of.clone(), the.clone());
                written.push((cell, is, cause));
            }
        }
    }
    let held = written.iter().map(async |((layer, of, the), is, cause)| {
        let held = newest(&stored, the, of, layer.as_ref(), is).await?;
        let newer = |(value, at): &(Value, Option<Standing>)| {
            !value.reads_as(is) && at.as_ref().is_some_and(|at| cause.is_before(at))
        };
        Ok::<_, CommitError>(held.filter(newer).map(|(value, _)| value))
    });
    let held = try_join_all(held).await?;
    let newer: Vec<(&Cell, Value)> = written
        .iter()
        .zip(held)
        .filter_map(|((cell, ..), held)| Some((cell, held?)))
        .collect();
    if newer.is_empty() {
        return Ok(());
    }
    let Before {
        composite,
        stimulus,
        arrived,
        dated,
    } = order.before;
    let before = arrivals_undone(view, composite, stimulus.placed(arrived), dated);
    let about: BTreeSet<&Entity> = newer.iter().map(|((_, of, _), _)| of).collect();
    let concluded = about.into_iter().map(|of| concluded(rule, &before, of));
    let concluded: Vec<(Cell, Value)> = try_join_all(concluded)
        .await?
        .into_iter()
        .flatten()
        .collect();
    let stays: BTreeSet<Cell> = newer
        .into_iter()
        .filter(|(cell, held)| {
            let mut own = concluded.iter().filter(|(of, _)| of == *cell);
            !own.any(|(_, is)| is.reads_as(held))
        })
        .map(|(cell, _)| cell.clone())
        .collect();
    for (head, cause) in heads.iter_mut().zip(causes) {
        if let (Ok(cells), Some(cause)) = (head, cause) {
            cells.retain(|(polarity, of, the, _, cardinality, _, layer)| {
                *polarity == Polarity::Retract
                    || !cardinality.elects()
                    || !cause.is_of(layer.as_ref())
                    || !stays.contains(&(layer.clone(), of.clone(), the.clone()))
            });
        }
    }
    Ok(())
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
