//! Review probes for port A, re-review 7 (`wip/m1-port-a-cloud`,
//! f99e73351..68092ce60).
//!
//! 80da597b2 boxes the walk for what a rule needs derived
//! (`unmet_boxed`) at its three sites: the report of a query, a branch's
//! rule errors, and an induction's firing. The first two are pinned by
//! `report_tests::needs_reported`; this pins the third on the volatile
//! and the filesystem providers: an inductive rule needing a relation no
//! rule derives is set aside on the commit that would fire it, says so
//! under `dialog.rule/set-aside` naming the relation, and writes
//! nothing; once a rule deriving the relation is installed, it fires.

use anyhow::Result;
use dialog_corpus::{Entity, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{DeductiveRule, InductiveRule};
use futures_util::StreamExt as _;
use serde_json::json;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, RuleError};

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> serde_json::Value {
    json!({ "?": { "name": name } })
}

/// `assert! doc/copy(x) := v :- doc/label(x) = v`, needing `doc/derived`.
fn copier() -> Result<InductiveRule> {
    let rule: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "copy": { "the": "doc/copy", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "label": { "the": "doc/label", "as": "text:" } } },
            "where": { "this": var("this"), "label": var("copy") }
        }]
    }))?;
    Ok(rule.needing(vec!["doc/derived".into()])?)
}

/// `doc/derived(x) := v :- doc/label(x) = v`: a rule deriving the
/// relation the copier needs.
fn deriver() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": { "with": { "value": { "the": "doc/derived", "as": "text:" } } },
        "when": [{
            "assert": { "with": { "label": { "the": "doc/label", "as": "text:" } } },
            "where": { "this": var("this"), "label": var("value") }
        }]
    }))?)
}

/// The values `branch` holds under `doc/copy` of `of`.
async fn copies<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    of: &Entity,
) -> Result<usize> {
    let found: Vec<_> = branch
        .claims()
        .select(Selector::new().the("doc/copy".parse()?).of(of.clone()))
        .perform(operator)
        .await?
        .collect()
        .await;
    Ok(found.len())
}

/// A commit of `doc/label` on `of`.
async fn label<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    of: &Entity,
) -> Result<()> {
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/label")
                .of(of.clone())
                .is("x".to_owned()),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    Ok(())
}

async fn induced_needs_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let copier = copier()?;
    let rule = copier.this();
    branch
        .transaction()
        .assert(copier)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;

    let a: Entity = "id:a".parse()?;
    label(&branch, operator, &a).await?;
    assert_eq!(
        copies(&branch, operator, &a).await?,
        0,
        "the copier fires not"
    );
    let reasons = branch.overlay().scan(
        &Selector::new()
            .the("dialog.rule/set-aside".parse()?)
            .of(rule.clone()),
    );
    let needs = RuleError::Needs {
        relation: "doc/derived".into(),
    }
    .to_string();
    assert!(
        matches!(reasons.as_slice(), [reason]
            if matches!(&reason.is, Value::String(why) if why.contains(&needs))),
        "set aside saying {needs:?}: {reasons:?}"
    );

    branch
        .transaction()
        .assert(deriver()?)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;
    let b: Entity = "id:b".parse()?;
    label(&branch, operator, &b).await?;
    assert_eq!(
        copies(&branch, operator, &b).await?,
        1,
        "the copier fires once its need is derived"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_an_induction_needing_an_underived_relation_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    induced_needs_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_an_induction_needing_an_underived_relation_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    induced_needs_scenario(&session, &peer).await
}
