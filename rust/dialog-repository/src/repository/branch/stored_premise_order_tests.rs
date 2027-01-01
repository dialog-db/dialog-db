//! What a replica holds of rules an older revision typed in the order
//! their premises are written (#1718): one it could not read back answers,
//! and one that is a rule in no order now is set aside and listed, while
//! what else the branch holds answers as before. Run on the volatile and
//! the filesystem providers.
//!
//! The rules are those `feat/notation-integration` at `f678185cd` stored
//! (`transaction/fixtures/notation-f678185cd.json`), landed as a peer's
//! facts arrive.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::rule::{DeductiveRule, DeductiveRuleDescriptor};
use dialog_query::{AttributeStatement, Cardinality, Parameters, Relation, Term, TypeError};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

use crate::Branch;
use crate::helpers::{arrive, test_repo};

/// What the revision stored of the rule called `name`.
fn stored(name: &str) -> Json {
    let fixture: Json =
        serde_json::from_str(include_str!("transaction/fixtures/notation-f678185cd.json"))
            .expect("the fixture parses");
    fixture["rules"][name].clone()
}

/// The entity it stored the rule under.
fn entity(name: &str) -> Entity {
    let entity = stored(name);
    let entity = entity["entity"].as_str().expect("captured");
    entity.parse().expect("an entity")
}

fn unhex(text: &str) -> Vec<u8> {
    (0..text.len())
        .step_by(2)
        .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
        .collect()
}

fn value(json: &Json) -> Value {
    if let Some(bytes) = json.get("bytes").and_then(Json::as_str) {
        return Value::Bytes(unhex(bytes));
    }
    if let Some(entity) = json.get("entity").and_then(Json::as_str) {
        return Value::Entity(entity.parse().expect("an entity"));
    }
    panic!("not a captured value: {json}")
}

fn fact(the: &str, of: Entity, is: Value, cardinality: Cardinality) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>().expect("an attribute")),
        of,
        is,
        cardinality: Some(cardinality),
    }
}

/// The facts it stored the rule as.
fn installed(name: &str) -> Vec<AttributeStatement> {
    let text = |json: &Json| json.as_str().expect("captured").to_string();
    stored(name)["facts"]
        .as_array()
        .expect("captured facts")
        .iter()
        .map(|stored| {
            fact(
                &text(&stored["the"]),
                text(&stored["of"]).parse().expect("an entity"),
                value(&stored["is"]),
                Cardinality::Many,
            )
        })
        .collect()
}

/// The rows of `field` on `branch`, each its thing and its value.
async fn rows<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    field: Json,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("value".into(), Term::var("value"));
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: serde_json::from_value(json!({ "with": { "value": field } }))?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| {
            let value = row.source().value_of("value")?.clone();
            Some((row.entity().clone(), value))
        })
        .collect())
}

/// `branch` answers `lengths` and the stored `5` under `x/v`, and lists the
/// other rule, and it alone, as one it does not read.
async fn answers<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    lengths: usize,
    how: &str,
) -> Result<()> {
    let mut found: Vec<Value> = rows(
        branch,
        session,
        json!({ "the": "x/v", "cardinality": "many" }),
    )
    .await?
    .into_iter()
    .map(|(_, value)| value)
    .collect();
    let five = found
        .iter()
        .position(|value| value.same_number(&Value::UnsignedInt(5)));
    found.remove(five.expect("the stored value is read"));
    assert_eq!(found.len(), lengths, "{how}: {found:?}");
    assert!(
        found
            .iter()
            .all(|value| value.same_number(&Value::UnsignedInt(3))),
        "{how}: each thing with a text of three and a 3 has a length: {found:?}"
    );
    let invalid = rows(
        branch,
        session,
        json!({ "the": "dialog.rule/invalid", "as": "text:" }),
    )
    .await?;
    assert!(
        matches!(
            invalid.as_slice(),
            [(rule, Value::String(reason))]
                if *rule == entity("three-by-one-and-a-half")
                    && reason.starts_with("undecodable: ")
                    && reason.contains("`1.5` is Float")
        ),
        "{how}: {invalid:?}"
    );
    Ok(())
}

/// A thing with a text of three and the number 3.
fn thing() -> Result<Vec<AttributeStatement>> {
    let of = Entity::new()?;
    Ok(vec![
        fact(
            "x/t",
            of.clone(),
            Value::String("abc".into()),
            Cardinality::One,
        ),
        fact("x/n", of, Value::UnsignedInt(3), Cardinality::One),
    ])
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let holding = repo.branch("holding").open().perform(session).await?;
    let mut facts = thing()?;
    facts.push(fact(
        "x/v",
        Entity::new()?,
        Value::UnsignedInt(5),
        Cardinality::Many,
    ));
    facts.extend(installed("length-read-as-integer"));
    facts.extend(installed("three-by-one-and-a-half"));
    let mut changes = Changes::new();
    for fact in facts {
        fact.assert(&mut changes);
    }
    arrive(&holding, session, changes).await?;
    // Neither rule answers until the upgrade stores it as a definition.
    let invalid = json!({ "the": "dialog.rule/invalid", "as": "text:" });
    let waiting = rows(&holding, session, invalid).await?;
    assert_eq!(waiting.len(), 2, "{waiting:?}");

    // It keeps the one, and leaves and lists the other.
    let upgraded = holding.migrate().perform(session).await?.rules;
    assert_eq!(
        upgraded.undecodable,
        vec![entity("three-by-one-and-a-half")],
        "{upgraded:?}"
    );
    answers(&holding, session, 1, "upgraded").await?;

    // A replica that opens it reads the same, and commits.
    let loaded = repo.branch("holding").load().perform(session).await?;
    answers(&loaded, session, 1, "loaded").await?;
    let mut transaction = loaded.transaction();
    for fact in thing()? {
        transaction = transaction.assert(fact);
    }
    transaction.commit().publish().perform(session).await?;
    answers(&loaded, session, 2, "committed").await?;

    // So does a replica that pulls it.
    let pulling = repo.branch("pulling").open().perform(session).await?;
    pulling.set_upstream(&loaded).perform(session).await?;
    pulling
        .pull(crate::Download::MinimalRanges)
        .perform(session)
        .await?;
    answers(&pulling, session, 2, "pulled").await?;
    Ok(())
}

/// The length of the text under `x/t`, read as an integer, with its
/// premises in the order given: the read of the text, the formula, and the
/// read of `x/n`.
fn length(order: [usize; 3]) -> Result<DeductiveRule> {
    let term = |name: &str| json!({ "?": { "name": name } });
    let read = |the: &str, r#as: &str, name: &str| {
        json!({
            "assert": { "with": { "v": { "the": the, "as": r#as } } },
            "where": { "this": term("this"), "v": term(name) }
        })
    };
    let premises = [
        read("x/t", "text:", "t"),
        json!({ "assert": "text/length", "where": { "of": term("t"), "is": term("v") } }),
        read("x/n", "integer:", "v"),
    ];
    let when: Vec<&Json> = order.iter().map(|at| &premises[*at]).collect();
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": { "the": "x/v", "cardinality": "many" } } },
        "when": when
    }))?;
    Ok(descriptor.compile()?)
}

/// A rule that is accepted is one that is read back: in each order of its
/// premises the rule commits, answers, and answers on the branch opened
/// anew, on the replica that pulls it and after the upgrade of its rules.
async fn committed_and_reopened<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let orders = [
        [0, 1, 2],
        [0, 2, 1],
        [1, 0, 2],
        [1, 2, 0],
        [2, 0, 1],
        [2, 1, 0],
    ];
    let holds = async |branch: &Branch, how: &str| -> Result<()> {
        let lengths = json!({ "the": "x/v", "cardinality": "many" });
        let found = rows(branch, session, lengths).await?;
        assert!(
            matches!(found.as_slice(), [(_, value)] if value.same_number(&Value::UnsignedInt(3))),
            "{how}: {found:?}"
        );
        for report in ["dialog.rule/invalid", "dialog.rule/quarantined"] {
            let listed = rows(branch, session, json!({ "the": report, "as": "text:" })).await?;
            assert!(listed.is_empty(), "{how}: {report}: {listed:?}");
        }
        Ok(())
    };
    let mut identities = BTreeSet::new();
    for order in orders {
        let how = format!("{order:?}");
        let repo = test_repo(session, peer).await;
        let branch = repo.branch("written").open().perform(session).await?;
        let rule = length(order)?;
        identities.insert(rule.this().to_string());
        let mut transaction = branch.transaction().assert(rule);
        for fact in thing()? {
            transaction = transaction.assert(fact);
        }
        transaction.commit().publish().perform(session).await?;
        holds(&branch, &format!("{how} committed")).await?;

        let opened = repo.branch("written").load().perform(session).await?;
        holds(&opened, &format!("{how} opened anew")).await?;

        let pulling = repo.branch("pulling").open().perform(session).await?;
        pulling.set_upstream(&opened).perform(session).await?;
        pulling
            .pull(crate::Download::MinimalRanges)
            .perform(session)
            .await?;
        holds(&pulling, &format!("{how} pulled")).await?;

        let upgraded = opened.migrate().perform(session).await?.rules;
        assert!(upgraded.undecodable.is_empty(), "{how}: {upgraded:?}");
        holds(&opened, &format!("{how} upgraded")).await?;
    }
    assert_eq!(identities.len(), 1, "one rule, however it is written");
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_reads_back_a_rule_committed_in_any_order_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    committed_and_reopened(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only, as the one below: the web run of
/// `it_reads_back_a_rule_committed_in_any_order_on_a_volatile_branch` pins
/// the same on IndexedDB and OPFS.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_back_a_rule_committed_in_any_order_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    committed_and_reopened(&session, &peer).await
}

/// What is set aside of a peer is refused here as it compiles.
#[dialog_common::test]
fn it_refuses_the_rule_it_sets_aside() -> Result<()> {
    let term = |name: &str| json!({ "?": { "name": name } });
    let descriptor: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "v": { "the": "x/v", "cardinality": "many" } } },
        "when": [
            {
                "assert": { "with": { "n": { "the": "x/n", "as": "natural:" } } },
                "where": { "this": term("this"), "n": term("n") }
            },
            { "assert": "math/sum", "where": { "of": 1, "with": 2, "is": term("s") } },
            { "assert": "math/product", "where": { "of": term("s"), "times": 1.5, "is": term("v") } }
        ]
    }))?;
    let refused = descriptor.compile().map(|rule| rule.this());
    assert!(
        matches!(&refused, Err(TypeError::TypeInference { .. })),
        "{refused:?}"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_reads_rules_stored_in_another_order_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_rules_stored_in_another_order_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_rules_stored_in_another_order_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
