//! What a commit tells of the facts it retracts
//! ([`Transaction::tell`](crate::Transaction::tell)) beside a rule check:
//! one refused for a typed recursion tells nothing and takes nothing out,
//! and the same commit, turning off the rule that made it one, tells each
//! retraction as any commit does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};

use super::{Order, copy, read, set_aside};
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{
    CommitError, LayerDeclaration, LayerType, Retraction, Retractions, RuleError, memory_layer,
};

const NOTES: &str = "memory:notes";

/// The retraction of `x/s` of `of` in the primary and in `memory:notes`:
/// a fact the primary holds, one the layer holds, and one neither does.
fn retracted() -> Result<Changes> {
    let mut changes = Changes::new();
    let held = |is: &str| Value::String(is.into());
    changes.dissociate("x/s".parse()?, "id:a".parse()?, held("a"));
    changes.dissociate("x/s".parse()?, "id:none".parse()?, held("none"));
    let notes: Entity = NOTES.parse()?;
    changes.dissociate_in(notes.clone(), "x/s".parse()?, "id:b".parse()?, held("b"));
    changes.dissociate_in(notes, "x/s".parse()?, "id:none".parse()?, held("none"));
    Ok(changes)
}

/// The facts [`retracted`] names among `told`, one line each.
fn facts(told: &[Retraction]) -> Vec<String> {
    let mut lines: Vec<String> = told
        .iter()
        .filter(|told| told.fact.the.to_string() == "x/s")
        .map(|told| format!("{} {} {}", told.layer, told.fact.of, told.held))
        .collect();
    lines.sort();
    lines
}

async fn told_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
    order: Order,
) -> Result<()> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let integers = copy(order, "x/v", Some("integer:"), "x/n", Some("integer:"))?;
    let texts = copy(order, "x/v", Some("text:"), "x/s", Some("text:"))?;
    let closing = copy(order, "x/v", None, "x/v", None)?;
    let notes: Entity = NOTES.parse()?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .assert(integers.clone())
        .assert(texts.clone())
        .commit()
        .publish()
        .perform(operator)
        .await?;
    branch.refresh(operator).await?;

    let stack = branch.stack().perform(operator).await?;
    let mut stored = Changes::new();
    for of in ["id:a", "id:b", "id:c"] {
        let ok = Value::Boolean(true);
        stored.associate("x/ok".parse()?, of.parse()?, ok, Cardinality::One);
    }
    for (of, is) in [("id:a", "a"), ("id:c", "c")] {
        let is = Value::String(is.into());
        stored.associate("x/s".parse()?, of.parse()?, is, Cardinality::Many);
    }
    let is = Value::String("b".into());
    stored.associate_in(
        notes,
        "x/s".parse()?,
        "id:b".parse()?,
        is,
        Cardinality::Many,
    );
    stack.assert(stored).perform(operator).await?;
    branch.refresh(operator).await?;

    // Refused for the loop: nothing is told, and nothing is taken out.
    let head = branch.revision();
    let retractions = Retractions::new();
    let refused = stack
        .transaction()
        .integrate(retracted()?)
        .assert(closing.clone())
        .tell(&retractions)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &refused,
            Err(CommitError::InvalidRule {
                reason: RuleError::TypedRecursion { .. },
                ..
            })
        ),
        "{order:?}: {refused:?}"
    );
    assert_eq!(retractions.take(), [], "{order:?}");
    branch.refresh(operator).await?;
    assert_eq!(branch.revision(), head, "{order:?}");
    let stack = branch.stack().perform(operator).await?;

    // Turning off a rule that typed the relation too: the same loop is one
    // of one type, and each retraction is told as it was found.
    stack
        .transaction()
        .integrate(retracted()?)
        .retract(integers.clone())
        .assert(closing)
        .tell(&retractions)
        .commit()
        .publish()
        .perform(operator)
        .await?;
    let told = retractions.take();
    assert_eq!(
        facts(&told),
        [
            &format!("{} id:a true", memory_layer()),
            &format!("{} id:none false", memory_layer()),
            "memory:notes id:b true",
            "memory:notes id:none false",
        ],
        "{order:?}"
    );
    let rule: Vec<_> = told
        .iter()
        .filter(|told| told.fact.of == integers.this())
        .collect();
    assert!(
        !rule.is_empty() && rule.iter().all(|told| told.held),
        "{order:?}: {rule:?}"
    );
    branch.refresh(operator).await?;
    assert!(set_aside(&branch, operator).await?.0.is_empty());
    assert_eq!(
        read(&branch, operator, "x/v", None).await?,
        ["id:c text:c"],
        "{order:?}"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_tells_retractions_only_of_a_commit_not_refused_for_a_loop() -> Result<()> {
    let (operator, peer) = test_session_with_peer().await;
    for order in Order::ALL {
        told_scenario(&operator, &peer, order).await?;
    }
    Ok(())
}

/// The volatile case above on the filesystem provider. In the browser a
/// replica is kept in IndexedDB and OPFS, and the web run of that case
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_tells_retractions_only_of_a_commit_not_refused_for_a_loop_on_a_filesystem_replica()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    for order in Order::ALL {
        told_scenario(&session, &peer, order).await?;
    }
    Ok(())
}
