//! What the rules of a program read first, asked for at once.
//!
//! Rules are read one after the other, and what each reads first is told by
//! the rule alone. Over a tree this replica holds in part each would wait for
//! that by itself, so it is asked for of all of them before the first is read.
//! A rule may read first what other rules conclude, and those are read one
//! after the other as well: the asking follows them down to what is stored.
//!
//! Every one of these reads is made in any case, so nothing is asked for that
//! is not read.
//!
//! A rule that joins what is stored also waits for how large its reads are,
//! which says how they are joined. Where the replica fetches on a guess, that
//! is at hand by then. Where it does not, the next rule waits for its own only
//! once the first is read. That is no guess, so it is asked beside the
//! evaluation, of all of them at once ([`Sizes`]).

use std::collections::HashSet;
use std::pin::pin;

use dialog_capability::Provider;
use dialog_corpus::{Holding, Likelihood, Lookahead, Preload, PreloadRequest};
use futures_util::StreamExt as _;
use futures_util::future::join_all;

use super::{ConceptQuery, entry_key};
use crate::error::EvaluationError;
use crate::planner::{Conjunction, Plan};
use crate::selection::Match;
use crate::session::ProgramAnalysis;
use crate::source::SelectRules;
use crate::term::Term;
use crate::types::Any;
use crate::{Entity, Value};

/// The bodies whose reads are still to be sized, of those [`ask_first`] asks
/// the first reads of.
#[derive(Default)]
#[must_use = "nothing is asked until it is run beside the evaluation"]
pub(super) struct Sizes(Vec<Conjunction>);

impl Sizes {
    /// Asks how large the reads of each body are, which its evaluation asks
    /// too. To be run beside that: it holds no row, and answers nothing.
    pub(super) async fn ask<'a, Env>(self, env: &'a Env) -> Result<(), EvaluationError>
    where
        Env: crate::Scope<'a>,
    {
        let nothing = Match::new();
        join_all(self.0.iter().map(|body| body.size(&nothing, env))).await;
        Ok(())
    }
}

/// Asks for what each of `bodies` reads first, each evaluated whole. Returns
/// those to ask the sizes of, where `env` fetches nothing on a guess.
///
/// What a cycle yields is not followed: which of its rules read, and what, is
/// for its own evaluation to say.
pub(super) async fn ask_first<'a, Env>(
    bodies: Vec<Conjunction>,
    env: &'a Env,
) -> Result<Sizes, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let outlook = Provider::<Lookahead>::execute(env, Holding::default()).await;
    let Some(likelihood) = outlook.likelihood else {
        return Ok(Sizes::default());
    };
    // With nothing fetched on a guess, the evaluation of one body asks how
    // large its reads are only after the bodies before it.
    let mut in_turn = likelihood == Likelihood::Needed;
    let mut sizes = Sizes::default();
    let mut followed: HashSet<(Entity, Option<Value>)> = HashSet::new();
    let mut bodies = bodies;
    while let Some(body) = bodies.pop() {
        let Some((first, row)) = first_read(&body).await else {
            continue;
        };
        let selector = match first {
            Plan::Recall(_, recall) => {
                if recall.remembered(None, env).is_none() {
                    bodies.push(recall.body.as_ref().clone());
                }
                continue;
            }
            // Asked for in every layer, so of a read of one the others would
            // be fetched for nothing.
            Plan::Scan(_, scan) if row.contains(&Term::<Any>::from(scan.layer())) => None,
            Plan::Scan(_, scan) => scan.resolved_selector(&row).ok(),
            Plan::Concept(_, query) => {
                // Spelled as its evaluation spells it, which then finds the
                // rules looked up here and looks up none itself.
                let query = query.clone().canonical();
                let key = query.terms.get(entry_key()).and_then(Term::as_constant);
                let node = ProgramAnalysis::node(&query.predicate);
                if followed.insert((node, key.cloned())) {
                    bodies.extend(concluding(&query, key, env).await?);
                }
                query.lookup(&row)
            }
            _ => None,
        };
        let Some(selector) = selector else {
            continue;
        };
        let request = PreloadRequest {
            selector,
            likelihood,
        };
        in_turn |= !Provider::<Preload>::execute(env, request).await;
        if in_turn && body.merges() {
            sizes.0.push(body);
        }
    }
    Ok(sizes)
}

/// The first step of `body` that is no constraint, and the row it is evaluated
/// for: what the constraints before it bind, such as the key of the entry the
/// body concludes. None where they leave no row.
async fn first_read(body: &Conjunction) -> Option<(&Plan, Match)> {
    let mut row = Match::new();
    for step in body.steps.iter() {
        let Plan::Constraint(_, constraint) = step else {
            return Some((step, row));
        };
        // The evaluation meets an error again, and reports it.
        let mut rows = pin!(constraint.clone().evaluate(row.seed()));
        row = rows.next().await?.ok()?;
    }
    None
}

/// The bodies that conclude what `query` reads, off every cycle: of a keyed
/// collection those that may conclude the entry at `key`.
async fn concluding<'a, Env>(
    query: &ConceptQuery,
    key: Option<&Value>,
    env: &'a Env,
) -> Result<Vec<Conjunction>, EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let rules = Provider::<SelectRules>::execute(env, query.predicate.clone()).await?;
    let rules = query.off_every_cycle(rules);
    let rules = match rules.recursion() {
        None => rules,
        Some(_) => match query.beside_cycles(&rules) {
            Some(rest) => rest,
            None => return Ok(Vec::new()),
        },
    };
    // A relation's own rule reads what is stored, which the caller asks for.
    let relation = query.predicate.attribute_field().is_some();
    let stored = usize::from(relation && rules.plans_implicit());
    let plan = rules.plan(&query.seeds(true), &Match::new());
    let bodies = plan.conjunctions().into_iter().skip(stored);
    let bodies = bodies.filter(|body| match body.steps.as_slice() {
        [Plan::Recall(_, recall)] => !recall.concludes_another(key),
        _ => true,
    });
    Ok(bodies.cloned().collect())
}
