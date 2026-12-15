//! REVIEW PROBE rvF (not for commit): copied to
//! rust/dialog-repository/tests/rvf_concurrent.rs. Built against the
//! library as shipped (no `cfg(test)` assertions inside it).
//!
//! Several threads make the first read of a cycle the analysis missed on
//! one branch at once, as the first reads after a start do.
#![cfg(all(feature = "helpers", not(target_arch = "wasm32")))]

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::{test_repo, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_storage::provider::storage::VolatileSpace;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term};
use dialog_repository::helpers::hide_from_analysis;
use dialog_repository::{Branch, Entry, RuleError};
use serde_json::json;

fn rule(descriptor: serde_json::Value) -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(descriptor)?;
    Ok(descriptor.compile()?)
}

fn negating() -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": "unseen/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "v" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))
}

fn link(to: &str, from: &str) -> Result<DeductiveRule> {
    rule(json!({
        "deduce": { "with": { "v": { "the": format!("unseen/{to}"), "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "v": { "the": format!("unseen/{from}"), "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "v": { "?": { "name": "v" } } }
        }]
    }))
}

fn read_of(the: &str, name: &str, kind: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        name: { "the": the, "as": kind }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    Ok(ConceptQuery { predicate, terms })
}

/// The entities `query` answers and the rules its report names set aside
/// for going round a cycle.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<(Vec<Entity>, Vec<Entity>)> {
    let (rows, report) = branch
        .query()
        .select(query)
        .perform(session)
        .try_report()
        .await?;
    let mut entities: Vec<Entity> = rows
        .iter()
        .map(|row| row.get::<Entity>("this"))
        .collect::<Result<_, _>>()?;
    entities.sort();
    let aside = report
        .entries()
        .iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::ReadsItself { .. },
                ..
            } => Some(rule.clone()),
            _ => None,
        })
        .collect();
    Ok((entities, aside))
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: Vec<DeductiveRule>,
    changes: Changes,
) -> Result<()> {
    let mut transaction = branch.transaction();
    for rule in rules {
        transaction = transaction.assert(rule);
    }
    transaction
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

fn number(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

/// One round: a branch holding the cycle `p -unless-> q := d{links} ...
/// d0 := p`, the closing rule `q := d{links}` installed last, read by
/// `threads` threads at once. What each read answered, and the rules
/// `dialog.rule/quarantined` names once they are done, with what a lone
/// read answers after.
async fn round(
    session: &Peer<VolatileSpace, Session>,
    peer: &Peer<VolatileSpace>,
    links: usize,
    threads: usize,
) -> Result<(Vec<String>, Vec<Entity>, Entity, Vec<Entity>)> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    hide_from_analysis(&branch, "unseen/q");
    let mut changes = Changes::new();
    changes.associate(
        "unseen/base".parse()?,
        "doc:1".parse()?,
        Value::Boolean(true),
        Cardinality::One,
    );
    commit(&branch, session, vec![negating()?], changes).await?;
    let mut chain = vec![link("d0", "p")?];
    for at in 1..=links {
        chain.push(link(&format!("d{at}"), &format!("d{}", at - 1))?);
    }
    commit(&branch, session, chain, Changes::new()).await?;
    let closing = link("q", &format!("d{links}"))?;
    commit(&branch, session, vec![closing.clone()], Changes::new()).await?;

    if threads == 0 {
        // One thread: four reads joined on one task.
        let reads = (0..4).map(|_| async {
            let query = read_of("unseen/p", "p", "boolean:").expect("a query");
            match read(&branch, session, query).await {
                Ok((rows, aside)) => format!("ok rows={} aside={}", rows.len(), aside.len()),
                Err(error) => format!("ERR {error:#}").chars().take(160).collect(),
            }
        });
        let results: Vec<String> = futures_util::future::join_all(reads).await;
        let mut quarantined = read(
            &branch,
            session,
            read_of("dialog.rule/quarantined", "value", "entity:")?,
        )
        .await?
        .0;
        quarantined.sort();
        let after = read(&branch, session, read_of("unseen/p", "p", "boolean:")?)
            .await?
            .0;
        return Ok((results, quarantined, closing.this(), after));
    }
    let barrier = std::sync::Barrier::new(threads);
    let branch_ref = &branch;
    let barrier_ref = &barrier;
    let results: Vec<String> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(move || {
                    let local = runtime();
                    barrier_ref.wait();
                    local.block_on(async {
                        let query = read_of("unseen/p", "p", "boolean:").expect("a query");
                        match read(branch_ref, session, query).await {
                            Ok((rows, aside)) => format!("ok rows={} aside={}", rows.len(), aside.len()),
                            Err(error) => format!("ERR {error:#}").chars().take(160).collect(),
                        }
                    })
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|handle| match handle.join() {
                Ok(result) => result,
                Err(_) => "PANIC".to_string(),
            })
            .collect()
    });
    let mut quarantined = read(
        &branch,
        session,
        read_of("dialog.rule/quarantined", "value", "entity:")?,
    )
    .await?
    .0;
    quarantined.sort();
    let after = read(&branch, session, read_of("unseen/p", "p", "boolean:")?)
        .await?
        .0;
    Ok((results, quarantined, closing.this(), after))
}

fn summarize(
    provider: &str,
    links: usize,
    outcomes: Vec<(Vec<String>, Vec<Entity>, Entity, Vec<Entity>)>,
) {
    let (mut failed, mut other, mut clean) = (0, 0, 0);
    let rounds = outcomes.len();
    for (at, (results, quarantined, closing, after)) in outcomes.into_iter().enumerate() {
        let any_failed = results.iter().any(|result| !result.starts_with("ok"));
        let differs = quarantined != vec![closing.clone()];
        if any_failed {
            failed += 1;
        }
        if differs {
            other += 1;
        }
        if !any_failed && !differs {
            clean += 1;
        } else {
            println!(
                "PROBE concurrent {provider} links={links} round {at}: reads={results:?} quarantined={:?} p after={after:?} (a lone read sets aside only {closing} and answers [doc:1])",
                quarantined.iter().map(ToString::to_string).collect::<Vec<_>>()
            );
        }
    }
    println!(
        "PROBE concurrent {provider} links={links}: {rounds} rounds, {clean} clean, {failed} with a failed read, {other} with another set aside than a lone read's"
    );
}

#[test]
fn rvf_concurrent_first_reads_volatile() -> Result<()> {
    let main = runtime();
    for links in [0usize, 59] {
        let mut outcomes = Vec::new();
        for _ in 0..number("RVF_ROUNDS", 40) {
            outcomes.push(main.block_on(async {
                let (session, peer) = test_session_with_peer().await;
                round(&session, &peer, links, number("RVF_THREADS", 4)).await
            })?);
        }
        summarize("volatile", links, outcomes);
    }
    Ok(())
}

// The filesystem session helper is `cfg(test)` inside the crate, so this
// probe, built against the shipped library, runs the volatile provider.

#[test]
fn rvf_joined_first_reads_on_one_thread_volatile() -> Result<()> {
    let main = runtime();
    for links in [0usize, 59] {
        let mut outcomes = Vec::new();
        for _ in 0..number("RVF_ROUNDS", 40) {
            outcomes.push(main.block_on(async {
                let (session, peer) = test_session_with_peer().await;
                round(&session, &peer, links, 0).await
            })?);
        }
        summarize("volatile, one thread, joined", links, outcomes);
    }
    Ok(())
}
