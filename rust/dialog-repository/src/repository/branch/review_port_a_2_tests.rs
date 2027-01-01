//! Review probes for port A, fix round 3 (`wip/m1-port-a-cloud`,
//! 94e754337..62491ad7d): a deduction whose head names what is no layer
//! is no rule (`RuleError::Placed`), from the sides the round's own tests
//! and the earlier probes leave open. Until a deduction could say the layer
//! it concludes in, the round refused every head naming one.
//!
//! - Laid over a query by its caller, on a branch and on a stack, a
//!   deduction into what a variable binds to a text fails the query with `EvaluationError::RefusedRule` (`placed`), and
//!   so does a query that reads it only through another laid rule.
//! - A commit holding a valid deduction beside a placed one, or one rule
//!   whose head has a placed field beside an unplaced one, is refused
//!   with `RuleError::Placed` and writes nothing, the valid rule
//!   included. A stack's write of a placed deduction is refused too.
//! - An inductive rule into a constant layer, a channel or a variable
//!   layer is accepted as before.
//! - A placed deduction a peer stored under another entity, which the
//!   upgrade moves to its identity, is listed in
//!   `RulesUpgraded::set_aside`, reported under `dialog.rule/invalid`,
//!   can be retracted, and a rule beside it answers throughout.
//!
//! `RuleError::Placed` names the variable by the name the rule was written
//! with (`?layer`), not the compiled rule's own (`?~1`).
//!
//! Each runs on the volatile and the filesystem providers.

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Fact, Selector, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::canonical::Label;
use dialog_query::{DeductiveRule, EvaluationError, InductiveRule, Parameters, Term};
use futures_util::TryStreamExt as _;

use crate::CommitError;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::error::set_aside_attr;

use super::rule_layer_tests::rule_facts;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

fn var(name: &str) -> serde_json::Value {
    serde_json::json!({ "?": { "name": name } })
}

/// The premise reading `doc/title` into `?text`.
fn title_premise() -> serde_json::Value {
    serde_json::json!({
        "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
        "where": { "this": var("this"), "title": var("text") }
    })
}

/// The premise reading `doc/layer` as `kind` into `?layer`.
fn layer_premise(kind: &str) -> serde_json::Value {
    serde_json::json!({
        "assert": { "with": { "layer": { "the": "doc/layer", "as": kind } } },
        "where": { "this": var("this"), "layer": var("layer") }
    })
}

/// A deduction concluding `mail/body` from `doc/title`, its head in
/// `?layer`, bound to a text by reading `doc/layer`: no layer.
fn placed() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/body", "as": "text:", "in": var("layer") } } },
        "when": [title_premise(), layer_premise("text:")]
    }))?)
}

/// A deduction concluding `mail/subject` from `doc/title`, naming no layer.
fn unplaced() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(serde_json::json!({
        "deduce": { "with": { "text": { "the": "mail/subject", "as": "text:" } } },
        "when": [title_premise()]
    }))?)
}

/// Each placed deduction by the layer its refusal names.
fn placed_deductions() -> Result<Vec<(&'static str, DeductiveRule)>> {
    Ok(vec![("?layer", placed()?)])
}

/// The query of what `rule` concludes, its fields as variables.
fn conclusion_query(rule: &DeductiveRule) -> ConceptQuery {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    for (name, _) in rule.conclusion().with().iter() {
        terms.insert(name.into(), Term::var(name));
    }
    ConceptQuery {
        predicate: rule.conclusion().clone(),
        terms,
    }
}

/// The reason a laid placed deduction is refused with.
fn placed_reason(layer: &str) -> String {
    format!("placed: the rule concludes a fact in {layer}, which is no layer")
}

/// A branch holding `doc:1`'s title and its layer, `session:x`.
async fn seeded<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<(
    crate::Repository<dialog_credentials::Credential>,
    crate::Branch,
)> {
    let repo = test_repo(operator, peer).await;
    let branch = repo.branch("main").open().perform(operator).await?;
    let doc: Entity = "doc:1".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc/title")
                .of(doc.clone())
                .is("hello".to_owned()),
        )
        .assert(
            dialog_query::the!("doc/layer")
                .of(doc)
                .is("session:x".parse::<Entity>()?),
        )
        .commit()
        .publish()
        .perform(operator)
        .await?;
    Ok((repo, branch))
}

/// A placed deduction laid over a query by its caller fails the query,
/// `EvaluationError::RefusedRule` naming the rule and `placed`, on a
/// branch and on a stack; a query reading it only through a second laid
/// rule fails alike; and nothing is written.
async fn laid_placed_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (said, rule) in placed_deductions()? {
        let (_repo, branch) = seeded(operator, peer).await?;
        let stack = branch.stack().perform(operator).await?;
        let before = branch.revision();
        // A rule reading `mail/body` in any layer, concluding `mail/seen`.
        let reader: DeductiveRule = serde_json::from_value(serde_json::json!({
            "deduce": { "with": { "seen": { "the": "mail/seen", "as": "text:" } } },
            "when": [{
                "assert": { "with": { "body": { "the": "mail/body", "as": "text:" } } },
                "where": { "this": var("this"), "body": var("seen") }
            }]
        }))?;
        let direct = conclusion_query(&rule);
        let through = conclusion_query(&reader);
        let results = [
            (
                "branch",
                branch
                    .query()
                    .with(&rule)
                    .select(direct.clone())
                    .perform(operator)
                    .try_vec()
                    .await
                    .map(|rows| rows.len()),
            ),
            (
                "stack",
                stack
                    .query()
                    .with(&rule)
                    .select(direct.clone())
                    .perform(operator)
                    .try_vec()
                    .await
                    .map(|rows| rows.len()),
            ),
            (
                "branch through a reader",
                branch
                    .query()
                    .with(&rule)
                    .with(&reader)
                    .select(through.clone())
                    .perform(operator)
                    .try_vec()
                    .await
                    .map(|rows| rows.len()),
            ),
            (
                "stack through a reader",
                stack
                    .query()
                    .with(&rule)
                    .with(&reader)
                    .select(through)
                    .perform(operator)
                    .try_vec()
                    .await
                    .map(|rows| rows.len()),
            ),
        ];
        let reason = placed_reason(said);
        for (on, refused) in results {
            assert!(
                matches!(
                    &refused,
                    Err(EvaluationError::RefusedRule { rule: refused, reason: why })
                        if *refused == rule.this().to_string() && *why == reason
                ),
                "{said} {on}: {refused:?}"
            );
        }
        assert_eq!(branch.revision(), before, "{said}: nothing is written");
        assert!(
            rule_facts(&branch, operator, &rule.this())
                .await?
                .is_empty(),
            "{said}: no fact of the rule is written"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_laid_placed_deduction_on_a_branch_and_a_stack_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    laid_placed_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_laid_placed_deduction_on_a_branch_and_a_stack_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    laid_placed_scenario(&session, &peer).await
}

/// One commit asserting a valid deduction and a placed one is refused,
/// `RuleError::Placed` with the layer, and writes neither; one rule
/// whose head has such a field beside one naming no layer is refused
/// alike; and a stack's write of a placed deduction is refused,
/// nothing written.
async fn mixed_commit_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let valid = unplaced()?;
    for (said, rule) in placed_deductions()? {
        let (_repo, branch) = seeded(operator, peer).await?;
        let before = branch.revision();
        let committed = branch
            .transaction()
            .assert(&valid)
            .assert(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await;
        assert!(
            matches!(
                &committed,
                Err(crate::CommitError::InvalidRule {
                    reason: crate::RuleError::Placed { layer },
                    ..
                }) if layer == said
            ),
            "{said}: {committed:?}"
        );
        assert_eq!(branch.revision(), before, "{said}: nothing is written");
        for this in [valid.this(), rule.this()] {
            assert!(
                rule_facts(&branch, operator, &this).await?.is_empty(),
                "{said}: no fact of {this} is written"
            );
        }

        let stack = branch.stack().perform(operator).await?;
        let staged = stack.assert(&rule).perform(operator).await;
        let refused = staged
            .as_ref()
            .map_err(|error| format!("{error:?}"))
            .err()
            .unwrap_or_default();
        assert!(
            staged.is_err() && refused.contains("Placed"),
            "{said}: a stack's write is refused: {staged:?}"
        );
        assert_eq!(
            branch.revision(),
            before,
            "{said}: the stack writes nothing"
        );
        let reopened = branch.stack().perform(operator).await?;
        assert!(
            rule_facts(reopened.primary(), operator, &rule.this())
                .await?
                .is_empty(),
            "{said}: the stack holds no fact of the rule"
        );
    }

    let (_repo, branch) = seeded(operator, peer).await?;
    let before = branch.revision();
    let half: DeductiveRule = serde_json::from_value(serde_json::json!({
        "deduce": { "with": {
            "text": { "the": "mail/body", "as": "text:", "in": var("layer") },
            "subject": { "the": "mail/subject", "as": "text:" }
        } },
        "when": [{
            "assert": { "with": { "title": { "the": "doc/title", "as": "text:" } } },
            "where": { "this": var("this"), "title": var("text") }
        }, layer_premise("text:"), {
            "assert": "==",
            "where": { "this": var("text"), "is": var("subject") }
        }]
    }))?;
    let committed = branch
        .transaction()
        .assert(&half)
        .commit()
        .publish()
        .perform(operator)
        .await;
    assert!(
        matches!(
            &committed,
            Err(crate::CommitError::InvalidRule {
                reason: crate::RuleError::Placed { layer },
                ..
            }) if layer == "?layer"
        ),
        "a head with one placed field: {committed:?}"
    );
    assert_eq!(branch.revision(), before, "nothing is written");
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_commit_holding_a_placed_deduction_beside_a_valid_one_on_a_volatile_branch()
-> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    mixed_commit_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_commit_holding_a_placed_deduction_beside_a_valid_one_on_a_filesystem_branch()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    mixed_commit_scenario(&session, &peer).await
}

/// An inductive rule writing into `session:x`, `memory:`,
/// `channel:outbox` or a layer a variable binds is accepted by a
/// commit, as before: decision 5 is of deductions alone.
async fn inductive_layers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for layer in [
        serde_json::Value::from("session:x"),
        "memory:".into(),
        "channel:outbox".into(),
        var("layer"),
    ] {
        let mut when = vec![title_premise()];
        if layer.is_object() {
            when.push(layer_premise("entity:"));
        }
        let rule: InductiveRule = serde_json::from_value(serde_json::json!({
            "assert!": { "with": { "text": { "the": "mail/body", "as": "text:", "in": layer } } },
            "when": when
        }))?;
        let repo = test_repo(operator, peer).await;
        let branch = repo.branch("main").open().perform(operator).await?;
        branch
            .transaction()
            .assert(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await
            .map_err(|error| anyhow::anyhow!("{layer}: {error:?}"))?;
        assert!(
            !rule_facts(&branch, operator, &rule.this())
                .await?
                .is_empty(),
            "{layer}: the rule is installed"
        );
        // And what it writes into the layer fails no commit.
        branch.refresh(operator).await?;
        let doc: Entity = "doc:1".parse()?;
        let title = dialog_query::the!("doc/title").of(doc.clone());
        let to = dialog_query::the!("doc/layer").of(doc);
        branch
            .transaction()
            .assert(title.is("hello".to_owned()))
            .assert(to.is("session:x".parse::<Entity>()?))
            .commit()
            .publish()
            .perform(operator)
            .await
            .map_err(|error| anyhow::anyhow!("{layer}: {error:?}"))?;
    }
    Ok(())
}

/// A rule that goes on matching the title it is installed over is refused
/// where it writes for it, `CommitError::EffectHolds`, and writes nothing.
/// Into a layer the branch doesn't hold it writes nothing: the match is set
/// aside and reported, and the rule is installed. One that writes for one
/// title and not for another is refused for the first. The same where it says
/// what it is `:on`.
async fn unheld_layers_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (layer, also, refused) in [
        (serde_json::Value::from("memory:"), None, true),
        ("session:x".into(), None, false),
        ("channel:outbox".into(), None, false),
        (var("layer"), None, false),
        (var("layer"), Some("memory:"), true),
    ] {
        for on in [None, Some("doc/title")] {
            let case = format!("{layer}, beside {also:?}, on {on:?}");
            let mut when = vec![title_premise()];
            if layer.is_object() {
                when.push(layer_premise("entity:"));
            }
            let rule: InductiveRule = serde_json::from_value(serde_json::json!({
                "assert!": { "with": { "text": { "the": "mail/body", "as": "text:", "in": layer } } },
                "when": when
            }))?;
            let rule = rule.labeled(Label {
                trigger: on.map(Into::into),
            })?;
            let (_repo, branch) = seeded(operator, peer).await?;
            if let Some(also) = also {
                let other: Entity = "doc:2".parse()?;
                branch
                    .transaction()
                    .assert(
                        dialog_query::the!("doc/title")
                            .of(other.clone())
                            .is("bye".to_owned()),
                    )
                    .assert(
                        dialog_query::the!("doc/layer")
                            .of(other)
                            .is(also.parse::<Entity>()?),
                    )
                    .commit()
                    .publish()
                    .perform(operator)
                    .await?;
                branch.refresh(operator).await?;
            }
            let done = branch
                .transaction()
                .assert(&rule)
                .commit()
                .publish()
                .perform(operator)
                .await;
            branch.refresh(operator).await?;
            let reports = Selector::new().the(set_aside_attr()).of(rule.this());
            let said = branch.overlay().scan(&reports);
            let bodies: Vec<Fact> = branch
                .claims()
                .select(Selector::new().the("mail/body".parse()?))
                .to_owned()
                .perform(operator)
                .await?
                .try_collect()
                .await?;
            assert_eq!(bodies, vec![], "{case}");
            let stored = rule_facts(&branch, operator, &rule.this()).await?;
            if refused {
                assert!(
                    matches!(&done, Err(CommitError::EffectHolds { effect, .. })
                        if *effect == rule.this()),
                    "{case}: {done:?}"
                );
                assert!(stored.is_empty(), "{case}: nothing is installed");
            } else {
                assert!(done.is_ok(), "{case}: {done:?}");
                assert!(!stored.is_empty(), "{case}: the rule is installed");
                assert!(
                    matches!(&said[..], [Fact { is: Value::String(why), .. }]
                        if why.contains("does not hold")),
                    "{case}: {said:?}"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_refuses_a_rule_with_no_end_where_it_writes_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    unheld_layers_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_refuses_a_rule_with_no_end_where_it_writes_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    unheld_layers_scenario(&session, &peer).await
}

#[dialog_common::test]
async fn it_accepts_an_inductive_rule_into_any_layer_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    inductive_layers_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_accepts_an_inductive_rule_into_any_layer_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    inductive_layers_scenario(&session, &peer).await
}

/// The rule entities `branch` reports under `dialog.rule/invalid`.
async fn invalid<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<Entity>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("reason".into(), Term::var("reason"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(serde_json::json!({ "with": {
                "reason": { "the": "dialog.rule/invalid", "as": "text:" }
            }}))?,
            terms,
        })
        .perform(operator)
        .try_vec()
        .await?;
    let mut found: Vec<Entity> = rows.iter().map(|row| row.entity().clone()).collect();
    found.sort();
    found.dedup();
    Ok(found)
}

/// What `mail/subject` the installed rules derive of `doc:1`.
async fn subjects<S: PeerSpace>(
    branch: &crate::Branch,
    operator: &Peer<S, Session>,
) -> Result<Vec<Value>> {
    let rows = branch
        .query()
        .select(conclusion_query(&unplaced()?))
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| row.source().value_of("text").cloned())
        .collect())
}

/// A placed deduction a peer stored under an entity other than its
/// identity, as an earlier release's would be: the upgrade moves it to
/// its identity, lists it in `RulesUpgraded::set_aside`, and the branch
/// reports it under `dialog.rule/invalid`; a local commit retracts it,
/// leaving no fact and no report; a valid deduction installed beside it
/// answers the same before the upgrade, after it and after the
/// retraction.
async fn upgrade_moved_scenario<S: PeerSpace>(
    operator: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (said, rule) in placed_deductions()? {
        let (repo, branch) = seeded(operator, peer).await?;
        let valid = unplaced()?;
        branch
            .transaction()
            .assert(&valid)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let expected = vec![Value::String("hello".into())];
        assert_eq!(subjects(&branch, operator).await?, expected, "{said}");

        // The rule's facts re-keyed to another entity, as a peer's arrive.
        let scratch = test_repo(operator, peer).await;
        let scratch = scratch.branch("main").open().perform(operator).await?;
        let mut written = Changes::new();
        (&rule).assert(&mut written);
        arrive(&scratch, operator, written).await?;
        let before = Entity::new()?;
        let mut changes = Changes::new();
        for fact in rule_facts(&scratch, operator, &rule.this()).await? {
            let is = match fact.the.to_string().as_str() {
                "dialog.rule/source" => Value::Bytes(rule.encode()),
                _ => fact.is,
            };
            dialog_query::AttributeStatement {
                the: dialog_query::Relation::from(fact.the),
                of: before.clone(),
                is,
                cardinality: Some(dialog_query::Cardinality::Many),
            }
            .assert(&mut changes);
        }
        arrive(&branch, operator, changes).await?;
        branch.refresh(operator).await?;
        assert_eq!(
            subjects(&branch, operator).await?,
            expected,
            "{said}: before the upgrade"
        );

        let upgraded = branch.migrate().perform(operator).await?.rules;
        assert_eq!(
            upgraded.reinstalled,
            vec![(before.clone(), rule.this())],
            "{said}: {upgraded:?}"
        );
        assert_eq!(
            upgraded.set_aside,
            vec![rule.this()],
            "{said}: {upgraded:?}"
        );
        let branch = repo.branch("main").load().perform(operator).await?;
        assert_eq!(
            invalid(&branch, operator).await?,
            vec![rule.this()],
            "{said}: reported"
        );
        assert_eq!(
            subjects(&branch, operator).await?,
            expected,
            "{said}: after the upgrade"
        );
        assert!(
            rule_facts(&branch, operator, &before).await?.is_empty(),
            "{said}: nothing is left under the earlier entity"
        );

        branch
            .transaction()
            .retract(&rule)
            .commit()
            .publish()
            .perform(operator)
            .await?;
        let branch = repo.branch("main").load().perform(operator).await?;
        assert_eq!(
            invalid(&branch, operator).await?,
            Vec::<Entity>::new(),
            "{said}: no report is left"
        );
        assert!(
            rule_facts(&branch, operator, &rule.this())
                .await?
                .is_empty(),
            "{said}: no fact of the rule is left"
        );
        assert_eq!(
            subjects(&branch, operator).await?,
            expected,
            "{said}: after the retraction"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_sets_aside_a_placed_deduction_the_upgrade_moves_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    upgrade_moved_scenario(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_a_placed_deduction_the_upgrade_moves_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    upgrade_moved_scenario(&session, &peer).await
}
