//! One stored rule the upgrade cannot carry stops no other: whatever is
//! wrong with it, it is left as it is and said to be, and the rules beside it
//! are moved.
//!
//! Each lands as a peer's data lands, past the check a commit makes.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::rule::statement::RuleFact;
use dialog_query::{
    ConceptDescriptor, ConceptQuery, DeductiveRule, InductiveRule, Parameters, Term, the,
};
use serde_json::{Value as Json, json};
use std::slice::from_ref;
use std::sync::atomic::Ordering;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::rules::error::judged;
use crate::{Branch, CommitError};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// What `x/w` of `?this` is, as `?is`.
fn when() -> Json {
    json!([{
        "assert": { "with": { "w": { "the": "x/w", "as": "text:" } } },
        "where": { "this": var("this"), "w": var("is") }
    }])
}

/// `the`, a text, in `layer`.
fn text(the: &str, layer: Option<&str>) -> Json {
    let mut field = json!({ "the": the, "as": "text:" });
    if let Some(layer) = layer {
        field["in"] = json!(layer);
    }
    field
}

/// The rule that does `what` with the fields `with`, of `x/w`.
fn rule(what: &str, with: Json) -> Json {
    json!({ what: { "with": with }, "when": when() })
}

/// The rule by which `the` is what `x/w` is.
fn relay(the: &str) -> Json {
    rule("deduce", json!({ "is": text(the, None) }))
}

/// `rule` as an earlier release stored it.
fn older(rule: &Json) -> Result<Vec<u8>> {
    Ok(serde_ipld_dagcbor::to_vec(
        &json!({ "format": 3, "rule": rule }),
    )?)
}

/// Land each of `bodies` on `branch` under the entity beside it.
async fn land<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    bodies: &[(Entity, Vec<u8>)],
) -> Result<()> {
    let mut changes = Changes::new();
    for (entity, body) in bodies {
        changes.associate(
            "dialog.rule/source".parse()?,
            entity.clone(),
            Value::Bytes(body.clone()),
            Cardinality::Many,
        );
        changes.associate(
            "dialog.rule/derives".parse()?,
            entity.clone(),
            Value::Entity("on:x/v".parse()?),
            Cardinality::Many,
        );
    }
    arrive(branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(())
}

/// What `the` is of each entity that has it, or of `of` alone.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
    of: Option<&Entity>,
) -> Result<Vec<(Entity, String)>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": { "is": {
        "the": the, "as": "text:", "cardinality": "many"
    } } }))?;
    let mut terms = Parameters::new();
    let this = match of {
        Some(of) => Term::from(of.clone()).into(),
        None => Term::var("this"),
    };
    terms.insert("this".to_string(), this);
    terms.insert("is".to_string(), Term::var("is"));
    let rows = branch
        .query()
        .select(ConceptQuery { predicate, terms })
        .perform(session)
        .try_vec()
        .await?;
    let mut read = rows
        .iter()
        .map(|row| Ok((row.get::<Entity>("this")?, row.get::<String>("is")?)))
        .collect::<Result<Vec<_>>>()?;
    read.sort();
    Ok(read)
}

/// What a rule the upgrade leaves is called here, its body, and a part of why.
type Kept = (&'static str, Vec<u8>, Option<&'static str>);

/// The rules an upgrade leaves, each with a part of why, `None` where it is
/// not in a format an earlier release wrote.
fn left() -> Result<Vec<Kept>> {
    let reserved = Some("Reserved attribute");
    let entry = |layer: &str| text("dialog.db/y", Some(layer));
    Ok(vec![
        (
            "asserts",
            older(&rule("assert!", json!({ "is": text("dialog.db/y", None) })))?,
            reserved,
        ),
        (
            "retracts",
            older(&rule(
                "retract!",
                json!({ "is": text("dialog.db/y", None) }),
            ))?,
            reserved,
        ),
        (
            "one of two",
            older(&json!({
                "assert!": { "with": { "is": text("dialog.db/y", None), "z": text("x/z", None) } },
                "when": [{
                    "assert": { "with": { "w": text("x/w", None), "z": text("x/z", None) } },
                    "where": { "this": var("this"), "w": var("is"), "z": var("z") }
                }]
            }))?,
            reserved,
        ),
        (
            "into a layer",
            older(&rule("assert!", json!({ "is": entry("memory:b") })))?,
            reserved,
        ),
        (
            "an entry",
            older(&json!({
                "assert!": { "with": { "y": {
                    "the": { "domain": "dialog.db", "keyed": "dictionary" }, "as": "text:"
                } } },
                "when": [{
                    "assert": { "with": {
                        "w": text("x/w", None),
                        "k": text("x/k", None)
                    } },
                    "where": { "this": var("this"), "w": var("y"), "k": var("y/key") }
                }]
            }))?,
            reserved,
        ),
        (
            "declares in a layer",
            older(&rule(
                "assert!",
                json!({ "is": text("dialog.layer/type", Some("memory:b")) }),
            ))?,
            Some("a stack reads declarations from the primary alone"),
        ),
        (
            "ill-typed",
            older(&json!({
                "deduce": { "with": { "is": { "the": "x/v", "as": "natural:" } } },
                "when": when()
            }))?,
            None,
        ),
        (
            "unbound",
            older(&json!({
                "deduce": { "with": { "other": text("x/v", None) } },
                "when": when()
            }))?,
            None,
        ),
        ("no rule", vec![0xff, 0x00], None),
        (
            "newer",
            serde_ipld_dagcbor::to_vec(&json!({ "format": 99 }))?,
            None,
        ),
    ])
}

fn named(name: &str) -> Result<Entity> {
    Ok(format!("rule:{}", name.replace(' ', "-")).parse()?)
}

/// Whichever rule it leaves, the upgrade moves the sound one beside it, which
/// answers after; what is said of the one left is the same before and after.
async fn leaves_one<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let one: Entity = "x:one".parse()?;
    for (at, (name, body, why)) in left()?.into_iter().enumerate() {
        let branch = repo
            .branch(format!("left-{at}"))
            .open()
            .perform(session)
            .await?;
        let bad = named(name)?;
        let sound = named("sound")?;
        let bodies = [(bad.clone(), body), (sound.clone(), older(&relay("x/v"))?)];
        land(&branch, session, &bodies).await?;

        let before = read(&branch, session, "dialog.rule/error", Some(&bad)).await?;
        let [(_, said)] = &before[..] else {
            anyhow::bail!("{name}: {before:?}");
        };
        if let Some(why) = why {
            let leaves = "older: the body is in format 3, and `upgrade_rules` leaves it as it is (";
            assert!(said.starts_with(leaves), "{name}: {said}");
            assert!(said.contains(why), "{name}: {said}");
            assert!(
                said.ends_with("uninstall the rule and write it again"),
                "{said}"
            );
        }

        let upgraded = branch
            .upgrade_rules()
            .perform(session)
            .await
            .map_err(|error| anyhow::anyhow!("{name}: {error}"))?;
        branch.refresh(session).await?;
        let moved: Vec<_> = upgraded.reinstalled.iter().map(|(old, _)| old).collect();
        assert_eq!(moved, [&sound], "{name}: {upgraded:?}");
        if why.is_some() {
            assert_eq!(upgraded.undecodable, from_ref(&bad), "{name}: {upgraded:?}");
        }

        branch
            .transaction()
            .assert(the!("x/w").of(one.clone()).is("said".to_string()))
            .commit()
            .publish()
            .perform(session)
            .await?;
        let answered = read(&branch, session, "x/v", None).await?;
        assert_eq!(answered, [(one.clone(), "said".to_string())], "{name}");
        let after = read(&branch, session, "dialog.rule/error", None).await?;
        assert_eq!(after, before, "{name}");

        // As its author is told to: nothing is said of it then.
        if why.is_some() {
            let uninstalls = branch.transaction().retract(RuleFact {
                the: "dialog.rule/derives".parse()?,
                of: bad.clone(),
                is: Value::Entity("on:x/v".parse()?),
            });
            uninstalls.commit().publish().perform(session).await?;
            branch.refresh(session).await?;
            let after = read(&branch, session, "dialog.rule/error", None).await?;
            assert_eq!(after, [], "{name}: uninstalled");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_moves_a_rule_beside_any_the_upgrade_leaves() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    leaves_one(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. The web run of
/// `it_moves_a_rule_beside_any_the_upgrade_leaves` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_moves_a_rule_beside_any_the_upgrade_leaves_on_a_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    leaves_one(&session, &peer).await
}

/// A rule of this release that writes a relation under `dialog.`, which only
/// a peer can have stored, stands as it is and stops no other. A commit
/// refuses it.
#[dialog_common::test]
async fn it_moves_a_rule_beside_one_of_this_release_no_commit_takes() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let reserved: InductiveRule = serde_json::from_value(json!({
        "assert!": { "with": { "is": text("dialog.db/y", None) } },
        "when": when()
    }))?;
    let refused = branch
        .transaction()
        .assert(reserved.clone())
        .commit()
        .publish()
        .perform(&session)
        .await;
    assert!(matches!(refused, Err(CommitError::Fact(_))), "{refused:?}");

    let mut changes = Changes::new();
    (&reserved).assert(&mut changes);
    arrive(&branch, &session, changes).await?;
    land(
        &branch,
        &session,
        &[(named("sound")?, older(&relay("x/v"))?)],
    )
    .await?;
    let upgraded = branch.upgrade_rules().perform(&session).await?;
    assert_eq!(upgraded.reinstalled.len(), 1, "{upgraded:?}");
    assert!(upgraded.undecodable.is_empty(), "{upgraded:?}");
    Ok(())
}

/// A read of a relation judges each stored body once, and does not work out
/// what the upgrade would make of it. The read of `dialog.rule/error` does,
/// of the rule it names alone where it names one. What the crate's tests
/// compare the answer about one rule with works out every rule's, and is off
/// here (`RuleCache::uncompared`).
#[dialog_common::test]
async fn it_works_out_what_the_upgrade_does_only_where_it_is_said() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let bodies: Vec<_> = (0..5)
        .map(|at| Ok((named(&format!("r{at}"))?, older(&relay("x/v"))?)))
        .collect::<Result<_>>()?;
    land(&branch, &session, &bodies).await?;
    let compared = branch.rule_cache();
    compared.uncompared.store(true, Ordering::Relaxed);

    judged::take();
    assert_eq!(read(&branch, &session, "x/v", None).await?, []);
    assert_eq!(judged::take(), 5, "each body once");
    read(&branch, &session, "x/v", None).await?;
    assert_eq!(judged::take(), 0, "and it is remembered");

    let one = read(&branch, &session, "dialog.rule/error", Some(&bodies[0].0)).await?;
    assert_eq!(one.len(), 1, "{one:?}");
    assert_eq!(judged::take(), 1, "the rewrite of the one asked for");
    let all = read(&branch, &session, "dialog.rule/error", None).await?;
    assert_eq!(all.len(), 5, "{all:?}");
    assert!(all.contains(&one[0]), "what was said of it alone: {all:?}");
    assert_eq!(judged::take(), 4, "and of each other one");
    let again = read(&branch, &session, "dialog.rule/error", None).await?;
    assert_eq!(again, all);
    assert_eq!(judged::take(), 0, "which is remembered");
    Ok(())
}

/// The body a rule leaves when it is uninstalled is judged once, though each
/// report of the rules held meets it.
#[dialog_common::test]
async fn it_judges_the_body_of_an_uninstalled_rule_once() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let rule: DeductiveRule = serde_json::from_value(relay("x/v"))?;
    let mut changes = Changes::new();
    changes.associate(
        "dialog.rule/source".parse()?,
        rule.this(),
        Value::Bytes(rule.encode()),
        Cardinality::Many,
    );
    arrive(&branch, &session, changes).await?;
    branch.refresh(&session).await?;

    judged::take();
    assert_eq!(
        read(&branch, &session, "dialog.rule/error", None).await?,
        []
    );
    assert_eq!(judged::take(), 1, "the body, once");
    assert_eq!(
        read(&branch, &session, "dialog.rule/error", None).await?,
        []
    );
    assert_eq!(judged::take(), 0, "and it is remembered");
    Ok(())
}

/// A branch an earlier release wrote, read before it is upgraded: each of its
/// many rules, alone under its entity, is judged once.
#[dialog_common::test]
async fn it_judges_many_older_rules_once() -> Result<()> {
    const MANY: usize = 200;
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let body = older(&relay("x/v"))?;
    let bodies: Vec<_> = (0..MANY)
        .map(|at| Ok((named(&format!("r{at}"))?, body.clone())))
        .collect::<Result<_>>()?;
    land(&branch, &session, &bodies).await?;

    judged::take();
    assert_eq!(read(&branch, &session, "x/v", None).await?, []);
    assert_eq!(judged::take(), MANY, "each body once");
    assert_eq!(read(&branch, &session, "x/v", None).await?, []);
    assert_eq!(judged::take(), 0, "and it is remembered");
    let told = read(&branch, &session, "dialog.rule/error", None).await?;
    assert_eq!(told.len(), MANY);
    assert_eq!(judged::take(), MANY, "each is rewritten once to say why");
    read(&branch, &session, "dialog.rule/error", None).await?;
    assert_eq!(judged::take(), 0, "and that is remembered");
    Ok(())
}

/// A body of an earlier release beside the rule of its entity says what the
/// upgrade does with it, as one that stands alone does.
#[dialog_common::test]
async fn it_says_what_the_upgrade_does_with_a_body_beside_a_rule() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let rule: DeductiveRule =
        serde_json::from_value::<DeductiveRuleDescriptor>(relay("x/v"))?.compile()?;
    let mut changes = Changes::new();
    (&rule).assert(&mut changes);
    arrive(&branch, &session, changes).await?;
    let writes = rule_writing_reserved()?;
    land(
        &branch,
        &session,
        &[(rule.this(), older(&relay("x/u"))?), (rule.this(), writes)],
    )
    .await?;

    let said = read(&branch, &session, "dialog.rule/error", None).await?;
    let said: Vec<_> = said.iter().map(|(_, said)| said.as_str()).collect();
    assert_eq!(said.len(), 2, "{said:?}");
    let beside = "beside: another body stored under the rule's entity is set aside, and the \
                  rule answers by its own (older: the body is in format 3, ";
    assert!(said.iter().all(|said| said.starts_with(beside)), "{said:?}");
    let has = |part: &str| said.iter().filter(|said| said.contains(part)).count();
    assert_eq!(
        has("which `upgrade_rules` stores again as its definition"),
        1,
        "{said:?}"
    );
    assert_eq!(has("`upgrade_rules` leaves it as it is"), 1, "{said:?}");
    Ok(())
}

fn rule_writing_reserved() -> Result<Vec<u8>> {
    older(&rule("assert!", json!({ "is": text("dialog.db/y", None) })))
}

/// A value no commit writes, NaN, that a peer said of a rule is left where it
/// is: the rule moves, and what else is said of it moves with it.
#[dialog_common::test]
async fn it_moves_a_rule_of_which_a_value_no_commit_writes_is_said() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let sound = named("sound")?;
    let mut changes = Changes::new();
    for is in [Value::Float(f64::NAN), Value::String("kept".into())] {
        let the = "dialog.meta/description".parse()?;
        changes.associate(the, sound.clone(), is, Cardinality::Many);
    }
    arrive(&branch, &session, changes).await?;
    land(&branch, &session, &[(sound, older(&relay("x/v"))?)]).await?;

    let upgraded = branch.upgrade_rules().perform(&session).await?;
    let [(_, moved)] = &upgraded.reinstalled[..] else {
        anyhow::bail!("{upgraded:?}");
    };
    branch.refresh(&session).await?;
    let said = read(&branch, &session, "dialog.meta/description", Some(moved)).await?;
    assert_eq!(said, [(moved.clone(), "kept".to_string())]);
    Ok(())
}
