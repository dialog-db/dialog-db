//! Experiments for the review of
//! `design/macros/stored-definitions-design.md`
//! (`design/macros/stored-definitions/review-replication.md`): what a
//! replica answers when a peer's facts make a stored rule's entity hold
//! more or less than an honest writer leaves there.
//!
//! Each is written as a peer's data arrives (`arrive`), on the volatile
//! and the filesystem providers, and pins what this branch does today.
//! Every test prints a line that starts `REVIEW`; the review cites them.
//!
//! - A second `dialog.rule/source` value beside a rule's genuine body.
//!   The two second bodies tried are both `{"format": 999, …}`, bodies
//!   this release reports as `newer`. They differ only in where their
//!   bytes sort against the genuine body.
//! - A rule whose `dialog.rule/derives` fact a peer retracted: the body
//!   is held and no index leads to it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Change, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::{Any, Scalar};
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::{derives_attr, source_attr};
use crate::{Branch, Repository};

/// `x/v`, an integer, derived from `x/n`.
fn rule() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "v": { "the": "x/v", "as": "integer:" } } },
        "when": [{
            "assert": { "with": { "value": { "the": "x/n", "as": "integer:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "value": { "?": { "name": "v" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `{"format": 999}` in dag-cbor: a map of one key. Its first byte,
/// `a1`, is below the `a2` every body this release writes starts with.
fn newer_sorting_first() -> Vec<u8> {
    let mut bytes = vec![0xa1, 0x66];
    bytes.extend_from_slice(b"format");
    bytes.extend_from_slice(&[0x19, 0x03, 0xe7]);
    bytes
}

/// `{"rule": null, "format": 999}` in dag-cbor. It starts as a genuine
/// body does, `a2 64 "rule"`, and then holds `f6`, above the map a
/// genuine body holds there.
fn newer_sorting_last() -> Vec<u8> {
    let mut bytes = vec![0xa2, 0x64];
    bytes.extend_from_slice(b"rule");
    bytes.push(0xf6);
    bytes.push(0x66);
    bytes.extend_from_slice(b"format");
    bytes.extend_from_slice(&[0x19, 0x03, 0xe7]);
    bytes
}

/// The values of `the` read of `of` through `branch`, typed `as`.
async fn read<S: PeerSpace, T: Scalar + Ord>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    the: &str,
    as_: &str,
    of: &Entity,
) -> Result<Vec<T>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": the, "as": as_ }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut values: Vec<T> = rows
        .iter()
        .map(|row| Ok(row.get::<T>("value")?))
        .collect::<Result<_>>()?;
    values.sort();
    Ok(values)
}

/// The rules `branch` answers under `dialog.rule/error`, with the error
/// of each, sorted.
async fn errors<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<(Entity, String)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "value": { "the": "dialog.rule/error", "as": "text:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("value".to_string(), Term::<Any>::var("value"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, String)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<String>("value")?)))
        .collect::<Result<_>>()?;
    listed.sort();
    Ok(listed)
}

/// A branch holding `x/n` of `id:alice` as 1 and the rule, which a read
/// of `x/v` answers from.
async fn installed<S: PeerSpace>(
    repo: &Repository,
    operator: &Peer<S, Session>,
) -> Result<(Entity, DeductiveRule)> {
    let alice: Entity = "id:alice".parse()?;
    let rule = rule()?;
    let branch = repo.branch("main").open().perform(operator).await?;
    branch
        .transaction()
        .assert(the!("x/n").of(alice.clone()).is(1i64))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let mut changes = Changes::new();
    rule.clone().assert(&mut changes);
    arrive(&branch, operator, changes).await?;
    let branch = repo.branch("main").open().perform(operator).await?;
    assert_eq!(
        read::<_, i64>(&branch, operator, "x/v", "integer:", &alice).await?,
        vec![1],
        "the rule answers"
    );
    Ok((alice, rule))
}

/// A peer writes a second body under the rule's entity, one this release
/// reads as `newer`. Whether the rule still answers is decided by where
/// the second body's bytes sort against the genuine body's: the read
/// takes the first `dialog.rule/source` value it finds
/// (`rules::source_bytes`) and judges that one alone.
async fn second_body_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (name, second, answers) in [
        ("sorting first", newer_sorting_first(), false),
        ("sorting last", newer_sorting_last(), true),
    ] {
        let repo = test_repo(operator, peer).await;
        let (alice, rule) = installed(&repo, operator).await?;
        let branch = repo.branch("main").open().perform(operator).await?;
        let mut changes = Changes::new();
        changes.associate(
            source_attr(),
            rule.this(),
            Value::Bytes(second),
            Cardinality::Many,
        );
        arrive(&branch, operator, changes).await?;

        let branch = repo.branch("main").open().perform(operator).await?;
        let derived = read::<_, i64>(&branch, operator, "x/v", "integer:", &alice).await?;
        let reported = errors(&branch, operator).await?;
        println!(
            "REVIEW second body, {name}: x/v of alice = {derived:?}; dialog.rule/error = {reported:?}"
        );
        assert_eq!(
            !derived.is_empty(),
            answers,
            "{name}: the genuine body is still held under the entity"
        );
        assert_eq!(
            reported.iter().any(|(of, _)| *of == rule.this()),
            !answers,
            "{name}: the rule is reported only where the unreadable body is the one read"
        );
    }
    Ok(())
}

/// A peer retracts the rule's `dialog.rule/derives` fact and nothing
/// else. The body is held, no read finds it, and no report names it.
async fn no_index_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let (alice, rule) = installed(&repo, operator).await?;
    let branch = repo.branch("main").open().perform(operator).await?;

    let mut genuine = Changes::new();
    rule.clone().assert(&mut genuine);
    let mut retraction = Changes::new();
    let mut retracted = 0;
    for (of, the, change) in genuine.iter() {
        if let Change::Assert(value, _) = change
            && *the == derives_attr()
        {
            retraction.dissociate(the.clone(), of.clone(), value.clone());
            retracted += 1;
        }
    }
    assert_eq!(retracted, 1, "the rule derives one relation");
    arrive(&branch, operator, retraction).await?;

    let branch = repo.branch("main").open().perform(operator).await?;
    let derived = read::<_, i64>(&branch, operator, "x/v", "integer:", &alice).await?;
    let reported = errors(&branch, operator).await?;
    println!("REVIEW no index fact: x/v of alice = {derived:?}; dialog.rule/error = {reported:?}");
    assert!(derived.is_empty(), "no read finds the rule");
    assert!(
        reported.is_empty(),
        "and nothing reports that a body is held with no index: {reported:?}"
    );
    Ok(())
}

/// Every case, on one provider.
macro_rules! cases {
    ($provider:ident, $root:ident = $make:expr, $session:expr) => {
        mod $provider {
            use super::*;

            #[dialog_common::test]
            async fn it_reads_the_first_of_two_bodies_under_one_entity() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                second_body_scenario(&session, &peer).await
            }

            #[dialog_common::test]
            async fn it_reports_nothing_of_a_body_no_index_leads_to() -> Result<()> {
                let $root = $make;
                let (session, peer) = $session;
                no_index_scenario(&session, &peer).await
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
