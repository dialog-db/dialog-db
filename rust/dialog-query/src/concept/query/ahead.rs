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

use std::collections::HashSet;

use dialog_capability::Provider;
use dialog_corpus::{Holding, Lookahead, Preload, PreloadRequest};

use super::{ConceptQuery, entry_key};
use crate::error::EvaluationError;
use crate::planner::{Conjunction, Plan};
use crate::selection::Match;
use crate::session::ProgramAnalysis;
use crate::source::SelectRules;
use crate::term::Term;
use crate::{Entity, Value};

/// Asks for what each of `bodies` reads first, each evaluated whole.
///
/// What a cycle yields is not followed: which of its rules read, and what, is
/// for its own evaluation to say.
pub(super) async fn ask_first<'a, Env>(
    bodies: Vec<Conjunction>,
    env: &'a Env,
) -> Result<(), EvaluationError>
where
    Env: crate::Scope<'a>,
{
    let outlook = Provider::<Lookahead>::execute(env, Holding::default()).await;
    let Some(likelihood) = outlook.likelihood else {
        return Ok(());
    };
    let nothing = Match::new();
    let mut followed: HashSet<(Entity, Option<Value>)> = HashSet::new();
    let mut bodies = bodies;
    while let Some(body) = bodies.pop() {
        let selector = match body.steps.first() {
            Some(Plan::Recall(_, recall)) => {
                if recall.remembered(None, env).is_none() {
                    bodies.push(recall.body.as_ref().clone());
                }
                continue;
            }
            Some(Plan::Scan(_, scan)) => scan.resolved_selector(&nothing).ok(),
            Some(Plan::Concept(_, query)) => {
                let key = query.terms.get(entry_key()).and_then(Term::as_constant);
                let node = ProgramAnalysis::node(&query.predicate);
                if followed.insert((node, key.cloned())) {
                    bodies.extend(concluding(query, key, env).await?);
                }
                query.lookup(&nothing)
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
        if !Provider::<Preload>::execute(env, request).await {
            return Ok(());
        }
    }
    Ok(())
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
