//! What 0.5.1 stored of rules that read or write the entries of a collection,
//! and what it answered from them, replayed on this release.
//!
//! The facts, bodies and answers are captured from 0.5.1
//! (`fixtures/v0.5.1-collections.json`, as `fixtures/README.md` says).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::slice::from_ref;

use anyhow::{Context as _, Result, bail};
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptConclusion, ConceptQuery, InductiveRule, Parameters, Term};
use dialog_storage::provider::storage::VolatileSpace;
use serde_json::{Map, Value as Json, json};

use crate::Branch;
use crate::helpers::{arrive, test_repo};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

fn cases() -> Result<Map<String, Json>> {
    Ok(serde_json::from_str(include_str!(
        "fixtures/v0.5.1-collections.json"
    ))?)
}

/// Captured facts, each written under `cardinality`.
fn facts(rows: &[Json], cardinality: Cardinality) -> Result<Changes> {
    let mut changes = Changes::new();
    for row in rows {
        let (kind, held) = row[2]
            .as_object()
            .and_then(|map| map.iter().next())
            .context("a tagged value")?;
        let held = held.as_str().context("a value")?;
        let is = match kind.as_str() {
            "text:" => Value::String(held.into()),
            "entity:" => Value::Entity(held.parse()?),
            "bytes:" => Value::Bytes(
                (0..held.len())
                    .step_by(2)
                    .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
                    .collect::<Result<_, _>>()?,
            ),
            other => bail!("not captured: {other}"),
        };
        let the = row[0].as_str().context("a relation")?.parse()?;
        let of = row[1].as_str().context("an entity")?.parse()?;
        changes.associate(the, of, is, cardinality);
    }
    Ok(changes)
}

/// The identity this release gives the rule a case was captured from.
fn identity(rule: &Json) -> Result<Entity> {
    if rule.get("assert!").is_some() {
        return Ok(serde_json::from_value::<InductiveRule>(rule.clone())?.this());
    }
    let rule: DeductiveRuleDescriptor = serde_json::from_value(rule.clone())?;
    Ok(rule.compile()?.this())
}

/// What `branch` answers of `writes`, the relation or the collection the rule
/// of a case writes, under each of `keys`: `["doc.copy/a", "x"]`.
async fn answers(
    branch: &Branch,
    operator: &Operator,
    writes: &Json,
    keys: &[&str],
) -> Result<Vec<Json>> {
    let asked = match (writes["the"].as_str(), writes["the"]["domain"].as_str()) {
        (Some(the), _) => vec![(the.to_string(), None)],
        (_, Some(domain)) => (keys.iter())
            .map(|key| (format!("{domain}/{key}"), Some(*key)))
            .collect(),
        _ => bail!("neither a relation nor a collection: {writes}"),
    };
    let mut answers = Vec::new();
    for (the, key) in asked {
        let mut terms = Parameters::new();
        terms.insert("this".to_string(), Term::<Any>::var("this"));
        terms.insert("tag".to_string(), Term::<Any>::var("tag"));
        if let Some(key) = key {
            let key = Term::Constant(Value::String(key.into()));
            terms.insert("tag/key".to_string(), key);
        }
        let rows: Vec<ConceptConclusion> = branch
            .select(ConceptQuery {
                predicate: serde_json::from_value(json!({ "with": { "tag": writes } }))?,
                terms,
            })
            .perform(operator)
            .try_vec()
            .await?;
        for row in rows {
            answers.push(json!([the, row.get::<String>("tag")?]));
        }
    }
    answers.sort_by_key(Json::to_string);
    Ok(answers)
}

/// A rule 0.5.1 stored over the entries of a collection, a dictionary or a
/// sequence, of one value or of many, is moved by the upgrade wherever it
/// names the collection: in a premise, in the head, under `unless`, as the
/// trigger of an effect and in what an effect writes. It is stored under the
/// identity the same rule written today has, answers what it answered, and a
/// second upgrade finds nothing to do.
#[dialog_common::test]
async fn it_moves_the_rules_over_a_collection() -> Result<()> {
    let cases = cases()?;
    assert_eq!(cases.len(), 20);
    for (name, case) in &cases {
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let installed = case["installed"].as_array().context("rows")?;
        let was: Entity = installed[0][1].as_str().context("a rule")?.parse()?;
        arrive(&branch, &operator, facts(installed, Cardinality::Many)?).await?;
        branch.refresh(&operator).await?;

        let upgraded = branch.migrate().perform(&operator).await?.rules;
        branch.refresh(&operator).await?;
        let now = identity(&case["rule"])?;
        assert_eq!(upgraded.reinstalled, [(was, now)], "{name}: {upgraded:?}");
        assert!(upgraded.undecodable.is_empty(), "{name}: {upgraded:?}");
        assert!(upgraded.unmapped.is_empty(), "{name}: {upgraded:?}");
        assert!(upgraded.set_aside.is_empty(), "{name}: {upgraded:?}");

        let single = name.contains("-one-");
        for fact in case["facts"].as_array().context("facts")? {
            let of_one = single && fact[0] != "doc/text";
            let cardinality = match of_one {
                true => Cardinality::One,
                false => Cardinality::Many,
            };
            let written = facts(from_ref(fact), cardinality)?;
            let commit = branch.transaction().assert(written).commit().publish();
            commit.perform(&operator).await?;
            branch.refresh(&operator).await?;
        }
        let keys = match name.starts_with("sequence") {
            true => ["N1", "N2"],
            false => ["a", "b"],
        };
        let mut expected = case["answers"].as_array().context("answers")?.clone();
        if single && name.ends_with("-conclusion") {
            // 0.5.1 answered the newest of all the entries, and left out what
            // the other key holds.
            assert_eq!(expected.len(), 1, "{name}");
            expected.insert(0, json!([format!("doc.copy/{}", keys[0]), "y"]));
        }
        assert_eq!(
            answers(&branch, &operator, &case["writes"], &keys).await?,
            expected,
            "{name}"
        );

        let again = branch.migrate().perform(&operator).await?.rules;
        assert!(again.reinstalled.is_empty(), "{name}: {again:?}");
        assert!(again.rewritten.is_empty(), "{name}: {again:?}");
        assert!(again.undecodable.is_empty(), "{name}: {again:?}");
    }
    Ok(())
}
