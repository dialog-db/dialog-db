//! A cycle of rules the program analysis does not see is set aside and
//! reported by the first read that goes round it.
//!
//! Two rules close a cycle through an absence test:
//! `unseen/p(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`
//! and `unseen/q(x) := p :- unseen/p(x) = p`. The analysis sets a rule of
//! such a cycle aside before any read; here it is shown no rule deriving
//! `unseen/q` ([`hide_from_analysis`]), as it would not see a cycle a
//! peer's rules close through an edge it does not model, so a read of
//! `unseen/p` evaluates top-down and goes round the cycle. The read
//! finds itself inside its own read, a rule of the cycle is set aside,
//! the read runs again without it and answers, and the rule is reported:
//! in the read's report as [`RuleError::ReadsItself`], under
//! `dialog.rule/quarantined` and under `dialog.rule/error`. The rest of
//! the replica answers as before, and the read writes nothing. Run on the
//! volatile and the filesystem providers, with the closing rule synced
//! from a peer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{hide_from_analysis, test_repo};
use crate::{Branch, Entry, Report, RuleError};

/// `unseen/p(x) := base :- unseen/base(x) = base, unless unseen/q(x) = true`.
fn negating() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "unseen/base", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "base": { "?": { "name": "p" } } }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `unseen/q(x) := p :- unseen/p(x) = p`, which closes the cycle.
fn closing() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "q": { "the": "unseen/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "unseen/p", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "p": { "?": { "name": "q" } } }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `the` of `?this`, as `name`, read as `kind`.
fn read_of(the: &str, name: &str, kind: &str) -> Result<ConceptQuery> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        name: { "the": the, "as": kind }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    Ok(ConceptQuery { predicate, terms })
}

/// `doc:1`, whose `unseen/base` is true.
fn document() -> Entity {
    "doc:1".parse().expect("an entity")
}

/// The rows `query` answers on `branch`, each the entity it is of, and
/// the report of what the read left out.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    query: ConceptQuery,
) -> Result<(Vec<Entity>, Report)> {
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
    Ok((entities, report))
}

/// `branch` holding `unseen/base(doc:1) = true`, a note no rule reads,
/// and `rule`.
async fn seeded<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rule: DeductiveRule,
) -> Result<()> {
    let mut changes = Changes::new();
    changes.associate(
        "unseen/base".parse()?,
        document(),
        Value::Boolean(true),
        dialog_corpus::Cardinality::One,
    );
    changes.associate(
        "unseen/note".parse()?,
        "note:1".parse()?,
        Value::String("kept".into()),
        dialog_corpus::Cardinality::Many,
    );
    branch
        .transaction()
        .assert(rule)
        .assert(changes)
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(())
}

/// The rule the reports name set aside for going round the cycle: one,
/// reported as [`RuleError::ReadsItself`] through `unseen/p` and
/// `unseen/q`.
fn set_aside(entries: &[Entry]) -> Entity {
    let reported: Vec<(&Entity, &Entity, &Vec<Entity>)> = entries
        .iter()
        .filter_map(|entry| match entry {
            Entry::RuleSkipped {
                rule,
                reason: RuleError::ReadsItself { concept, cycle },
                ..
            } => Some((rule, concept, cycle)),
            _ => None,
        })
        .collect();
    let [(rule, concept, cycle)] = reported.as_slice() else {
        panic!("one rule is set aside for going round the cycle: {entries:?}");
    };
    let on = |relation: &str| -> Entity { format!("on:{relation}").parse().expect("an entity") };
    assert!(
        **concept == on("unseen/p") || **concept == on("unseen/q"),
        "the rule concludes a concept of the cycle: {concept}"
    );
    assert_eq!(
        cycle.len(),
        2,
        "the read went round `unseen/p` and `unseen/q`: {cycle:?}"
    );
    (*rule).clone()
}

/// The rules `branch` answers under `relation` (`dialog.rule/quarantined`
/// or `dialog.rule/error`), as the entities they are of.
async fn rules_under<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    relation: &str,
    kind: &str,
) -> Result<Vec<Entity>> {
    Ok(read(branch, session, read_of(relation, "value", kind)?)
        .await?
        .0)
}

/// The closing rule arrives on `main`, which holds the negating one, by a
/// pull from `other`, a peer that installed it. A read of `unseen/p` on
/// `main` goes round the cycle the analysis does not see: it answers,
/// reports the rule set aside, and so does every read after it; the rule
/// is answered under `dialog.rule/quarantined` and `dialog.rule/error`;
/// the unrelated note reads as before; and the reads wrote nothing.
async fn set_aside_when_a_peer_closes_it<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    hide_from_analysis("unseen/q");
    let repo = test_repo(session, peer).await;
    let main = repo.branch("main").open().perform(session).await?;
    let other = repo.branch("other").open().perform(session).await?;
    seeded(&main, session, negating()?).await?;
    other
        .transaction()
        .assert(closing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    main.pull(crate::Download::MinimalRanges)
        .from(&other)
        .perform(session)
        .await?;
    let revision = main.revision();

    let (rows, report) = read(&main, session, read_of("unseen/p", "p", "boolean:")?).await?;
    let rule = set_aside(&report.entries());
    let (negating, closing) = (negating()?.this(), closing()?.this());
    assert!(
        rule == negating || rule == closing,
        "a rule of the cycle is set aside: {rule}"
    );
    // Without the negating rule nothing derives `p`; without the closing
    // rule nothing derives `q`, and `p` holds where the base does.
    let expected = if rule == closing {
        vec![document()]
    } else {
        vec![]
    };
    assert_eq!(
        rows, expected,
        "`unseen/p` answers without the rule set aside"
    );

    let (again, report) = read(&main, session, read_of("unseen/p", "p", "boolean:")?).await?;
    assert_eq!(again, expected, "a read after it answers the same");
    assert_eq!(
        set_aside(&report.entries()),
        rule,
        "and reports the same rule"
    );
    let (q, report) = read(&main, session, read_of("unseen/q", "q", "boolean:")?).await?;
    assert_eq!(
        q,
        Vec::<Entity>::new(),
        "`unseen/q` answers: nothing derives it once either rule is set aside"
    );
    assert_eq!(set_aside(&report.entries()), rule);

    assert_eq!(
        rules_under(&main, session, "dialog.rule/quarantined", "entity:").await?,
        vec![rule.clone()],
        "the rule is answered as set aside"
    );
    assert_eq!(
        rules_under(&main, session, "dialog.rule/error", "text:").await?,
        vec![rule.clone()],
        "the rule is answered with why"
    );

    let (notes, report) = read(&main, session, read_of("unseen/note", "note", "text:")?).await?;
    assert_eq!(
        notes,
        vec!["note:1".parse::<Entity>()?],
        "an unrelated read answers"
    );
    assert!(report.is_empty(), "{:?}", report.entries());

    assert_eq!(main.revision(), revision, "the reads wrote nothing");
    Ok(())
}

/// Both rules installed on one replica, the closing one last: the read
/// sets the closing rule aside, the newest of the cycle, and `unseen/p`
/// reads as it did before the closing rule arrived.
async fn set_aside_newest_installed<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    hide_from_analysis("unseen/q");
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    seeded(&branch, session, negating()?).await?;
    let (before, _) = read(&branch, session, read_of("unseen/p", "p", "boolean:")?).await?;
    assert_eq!(before, vec![document()]);
    branch
        .transaction()
        .assert(closing()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let (rows, report) = read(&branch, session, read_of("unseen/p", "p", "boolean:")?).await?;
    assert_eq!(
        set_aside(&report.entries()),
        closing()?.this(),
        "the closing rule, installed last, is set aside"
    );
    assert_eq!(rows, before, "`unseen/p` reads as before it arrived");
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_sets_aside_a_cycle_a_peer_closes_that_the_analysis_does_not_see()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_when_a_peer_closes_it(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_sets_aside_the_newest_rule_of_a_cycle_the_analysis_does_not_see()
            -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                set_aside_newest_installed(&session, &peer).await
            }
        }
    };
}

// The volatile provider needs no root.
cases!(volatile, _root = (), test_session_with_peer().await);

// Native only: the filesystem provider is the native one. In the browser
// a branch is kept in IndexedDB and OPFS, and the web run of the
// `volatile` cases pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
cases!(
    filesystem,
    root = tempfile::tempdir()?,
    filesystem_session_with_peer(root.path()).await?
);
