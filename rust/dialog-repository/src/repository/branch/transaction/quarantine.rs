//! Which rule a cycle through negation sets aside on a branch.
//!
//! Two rules close a cycle through an absence test:
//! `test/p(x) := base :- test/base(x) = base, unless test/q(x) = true` and
//! `test/q(x) := p :- test/p(x) = p`. Either alone is fine; together
//! `p` holds exactly when it does not. The rule installed last is set
//! aside, since every read was well defined before it arrived, and
//! replicas that installed the two concurrently set aside the same one.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term};
use dialog_storage::provider::storage::VolatileSpace;

type Operator = Peer<VolatileSpace, Session>;

/// `test/p(x) := base :- test/base(x) = base, unless test/q(x) = true`.
fn negating() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "p": { "the": "test/p", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "base": { "the": "test/base", "as": "boolean:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "base": { "?": { "name": "p" } }
            }
        }],
        "unless": [{
            "assert": { "with": { "q": { "the": "test/q", "as": "boolean:" } } },
            "where": { "this": { "?": { "name": "this" } }, "q": true }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// `test/q(x) := p :- test/p(x) = p`.
fn closing() -> Result<DeductiveRule> {
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "q": { "the": "test/q", "as": "boolean:" } } },
        "when": [{
            "assert": { "with": { "p": { "the": "test/p", "as": "boolean:" } } },
            "where": {
                "this": { "?": { "name": "this" } },
                "p": { "?": { "name": "q" } }
            }
        }]
    }))?;
    Ok(descriptor.compile()?)
}

/// The values `branch` reads for `test/<name>` of `of`.
async fn read(branch: &Branch, operator: &Operator, of: &Entity, name: &str) -> Result<Vec<bool>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        name: { "the": format!("test/{name}"), "as": "boolean:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(of.clone()));
    terms.insert(name.to_string(), Term::<Any>::var(name));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut values: Vec<bool> = rows
        .iter()
        .map(|row| row.get::<bool>(name))
        .collect::<Result<_, _>>()?;
    values.sort();
    Ok(values)
}

/// Lands `rule` on `branch` as a peer's arrives: a commit that closes the
/// cycle is refused.
async fn install<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
    rule: DeductiveRule,
) -> Result<()> {
    let mut arriving = Changes::new();
    rule.assert(&mut arriving);
    arrive(branch, operator, arriving).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A branch holding `test/base(alice) = true`, and alice.
async fn seeded(branch: &Branch, operator: &Operator) -> Result<Entity> {
    let alice: Entity = "id:alice".parse()?;
    branch
        .transaction()
        .assert(dialog_query::the!("test/base").of(alice.clone()).is(true))
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok(alice)
}

/// Installing the closing rule after the negating one sets the closing
/// rule aside: `p` reads as it did before, and nothing derives `q`.
#[dialog_common::test]
async fn it_sets_aside_the_closing_rule_installed_last() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = seeded(&branch, &operator).await?;

    install(&branch, &operator, negating()?).await?;
    assert_eq!(read(&branch, &operator, &alice, "p").await?, vec![true]);

    install(&branch, &operator, closing()?).await?;
    assert_eq!(
        read(&branch, &operator, &alice, "p").await?,
        vec![true],
        "p reads as before the closing rule arrived"
    );
    assert_eq!(
        read(&branch, &operator, &alice, "q").await?,
        Vec::<bool>::new(),
        "the closing rule is set aside"
    );
    Ok(())
}

/// Installing the negating rule after the closing one sets the negating
/// rule aside: nothing derives `p`, so nothing derives `q`, as before.
#[dialog_common::test]
async fn it_sets_aside_the_negating_rule_installed_last() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let alice = seeded(&branch, &operator).await?;

    install(&branch, &operator, closing()?).await?;
    install(&branch, &operator, negating()?).await?;
    assert_eq!(
        read(&branch, &operator, &alice, "p").await?,
        Vec::<bool>::new(),
        "the negating rule is set aside"
    );
    assert_eq!(
        read(&branch, &operator, &alice, "q").await?,
        Vec::<bool>::new()
    );
    Ok(())
}

/// Saving the older rule of the cycle again, unchanged, leaves the later
/// one set aside, on a replica that pulls it too.
async fn saved_again_scenario<S: PeerSpace>(
    (operator, profile): (Peer<S, Session>, Peer<S>),
) -> Result<()> {
    let repo = test_repo(&operator, &profile).await;
    for (name, older, later) in [
        ("negating", negating()?, closing()?),
        ("closing", closing()?, negating()?),
    ] {
        let branch = repo.branch(name).open().perform(&operator).await?;
        install(&branch, &operator, older.clone()).await?;
        install(&branch, &operator, later.clone()).await?;
        assert_eq!(quarantined(&branch, &operator).await?, vec![later.this()]);
        install(&branch, &operator, older).await?;
        assert_eq!(quarantined(&branch, &operator).await?, vec![later.this()]);
        let replica = repo.branch(format!("replica-{name}").as_str());
        let replica = replica.open().perform(&operator).await?;
        let pull = replica.pull(crate::Download::MinimalRanges).from(&branch);
        pull.perform(&operator).await?;
        assert_eq!(quarantined(&replica, &operator).await?, vec![later.this()]);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_the_later_rule_once_the_older_is_saved_again() -> Result<()> {
    saved_again_scenario(test_session_with_peer().await).await
}

/// The same on the filesystem provider. Native only, as that provider is;
/// the test above runs on wasm.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_the_later_rule_once_the_older_is_saved_again_on_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    saved_again_scenario(filesystem_session_with_peer(root.path()).await?).await
}

/// Two replicas each install one rule of the cycle without seeing the
/// other. After they merge, both set aside the same rule, so they read
/// the same values.
#[dialog_common::test]
async fn replicas_installing_a_cycle_concurrently_set_aside_the_same_rule() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let a = repo.branch("a").open().perform(&operator).await?;
    let b = repo.branch("b").open().perform(&operator).await?;
    let alice = seeded(&a, &operator).await?;
    b.pull(crate::Download::MinimalRanges)
        .from(&a)
        .perform(&operator)
        .await?;

    install(&a, &operator, negating()?).await?;
    install(&b, &operator, closing()?).await?;
    let mut quiesced = false;
    for _ in 0..4 {
        let pulled_a = a
            .pull(crate::Download::MinimalRanges)
            .from(&b)
            .perform(&operator)
            .await?;
        let pulled_b = b
            .pull(crate::Download::MinimalRanges)
            .from(&a)
            .perform(&operator)
            .await?;
        if pulled_a.is_none() && pulled_b.is_none() {
            quiesced = true;
            break;
        }
    }
    assert!(quiesced, "mutual pulls reach a fixed point");

    let on_a = (
        read(&a, &operator, &alice, "p").await?,
        read(&a, &operator, &alice, "q").await?,
    );
    let on_b = (
        read(&b, &operator, &alice, "p").await?,
        read(&b, &operator, &alice, "q").await?,
    );
    assert_eq!(on_a, on_b, "both replicas set aside the same rule");
    assert!(
        on_a == (vec![true], vec![]) || on_a == (vec![], vec![]),
        "exactly one rule of the cycle is set aside: {on_a:?}"
    );

    let set_aside = quarantined(&a, &operator).await?;
    assert_eq!(set_aside.len(), 1, "one rule is set aside: {set_aside:?}");
    assert_eq!(
        quarantined(&b, &operator).await?,
        set_aside,
        "both replicas hold the same quarantined set"
    );
    assert_eq!(
        errors(&b, &operator).await?,
        errors(&a, &operator).await?,
        "both replicas answer the same cycle error"
    );
    Ok(())
}

/// The rules `branch` sets aside, read as `dialog.rule/quarantined`.
pub(super) async fn quarantined<S: PeerSpace>(
    branch: &Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "concept": { "the": "dialog.rule/quarantined", "as": "entity:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("concept".to_string(), Term::<Any>::var("concept"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut rules: Vec<Entity> = rows
        .iter()
        .map(|row| row.get::<Entity>("this"))
        .collect::<Result<_, _>>()?;
    rules.sort();
    Ok(rules)
}

/// A query reads which rules are set aside: none while the rules are
/// well defined, the rule installed last once it closes the cycle, and
/// none again once that rule is retracted.
#[dialog_common::test]
async fn it_reads_the_rules_it_sets_aside() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    seeded(&branch, &operator).await?;

    install(&branch, &operator, negating()?).await?;
    assert_eq!(quarantined(&branch, &operator).await?, Vec::<Entity>::new());

    let closing = closing()?;
    install(&branch, &operator, closing.clone()).await?;
    assert_eq!(
        quarantined(&branch, &operator).await?,
        vec![closing.this()],
        "the closing rule is read as set aside"
    );

    branch
        .transaction()
        .retract(&closing)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert_eq!(
        quarantined(&branch, &operator).await?,
        Vec::<Entity>::new(),
        "retracting the closing rule lifts its quarantine"
    );
    Ok(())
}

/// The rules `branch` answers under `dialog.rule/error`, each with its
/// diagnostic, sorted by rule.
async fn errors(branch: &Branch, operator: &Operator) -> Result<Vec<(Entity, String)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(serde_json::json!({ "with": {
        "error": { "the": "dialog.rule/error", "as": "text:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("error".to_string(), Term::<Any>::var("error"));
    let rows = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    let mut listed: Vec<(Entity, String)> = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<String>("error")?)))
        .collect::<Result<_>>()?;
    listed.sort();
    Ok(listed)
}

/// A rule set aside for closing a cycle is a compile error too: it is
/// answered under `dialog.rule/error` as `cycle`, naming the concept it
/// concludes, and the error lifts once the rule is retracted.
#[dialog_common::test]
async fn it_answers_a_rule_it_sets_aside_as_a_cycle_error() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let branch = repo.branch("main").open().perform(&operator).await?;
    seeded(&branch, &operator).await?;

    install(&branch, &operator, negating()?).await?;
    assert_eq!(errors(&branch, &operator).await?, Vec::new());

    let closing = closing()?;
    install(&branch, &operator, closing.clone()).await?;
    let listed = errors(&branch, &operator).await?;
    let [(rule, error)] = listed.as_slice() else {
        anyhow::bail!("one rule is answered as an error: {listed:?}");
    };
    assert_eq!(*rule, closing.this());
    assert!(error.starts_with("cycle: "), "{error}");
    assert!(
        error.contains("test/q"),
        "the error names what the rule concludes: {error}"
    );

    branch
        .transaction()
        .retract(closing)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert_eq!(
        errors(&branch, &operator).await?,
        Vec::new(),
        "the error lifts with the rule"
    );
    Ok(())
}

/// A replica holding both rules of a cycle sets the closing one aside;
/// once it pulls a retraction of that rule from another replica, the
/// cycle is broken and nothing is set aside, under either relation.
#[dialog_common::test]
async fn a_cycle_broken_by_a_pull_lifts_the_quarantine() -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = test_repo(&operator, &profile).await;
    let a = repo.branch("a").open().perform(&operator).await?;
    let b = repo.branch("b").open().perform(&operator).await?;
    let alice = seeded(&a, &operator).await?;
    let closing = closing()?;
    install(&a, &operator, negating()?).await?;
    install(&a, &operator, closing.clone()).await?;
    assert_eq!(quarantined(&a, &operator).await?, vec![closing.this()]);

    b.pull(crate::Download::MinimalRanges)
        .from(&a)
        .perform(&operator)
        .await?;
    b.transaction()
        .retract(&closing)
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    a.pull(crate::Download::MinimalRanges)
        .from(&b)
        .perform(&operator)
        .await?;

    assert_eq!(
        quarantined(&a, &operator).await?,
        Vec::<Entity>::new(),
        "the pulled retraction lifts the quarantine"
    );
    assert_eq!(errors(&a, &operator).await?, Vec::new());
    assert_eq!(read(&a, &operator, &alice, "p").await?, vec![true]);
    Ok(())
}
