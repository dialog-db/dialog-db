//! What 0.5.0 stored of rules that read or conclude a sized float
//! (`float:32`, `float:64`), and answered from them, replayed on this
//! release, where a float has no size.
//!
//! The facts, bodies and answers are captured from 0.5.0
//! (`fixtures/v0.5.0-sized-floats.json`, as `fixtures/README.md` says).

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Selector, Value, ValueView};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{
    AttributeStatement, Cardinality, ConceptConclusion, ConceptDescriptor, ConceptQuery,
    Parameters, Statement as _, Term,
};
use dialog_storage::provider::storage::VolatileSpace;
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
use crate::helpers::{arrive, test_repo};

type Operator = dialog_peer::Peer<VolatileSpace, dialog_peer::Session>;

fn fixture() -> Json {
    serde_json::from_str(include_str!("fixtures/v0.5.0-sized-floats.json"))
        .expect("the fixture parses")
}

/// A captured value: `{ "float:": "0.25" }` and its like.
fn value(json: &Json) -> Value {
    let (tag, held) = json
        .as_object()
        .and_then(|map| map.iter().next())
        .expect("a tagged value");
    let text = held
        .as_str()
        .map_or_else(|| held.to_string(), str::to_string);
    match tag.as_str() {
        "natural:" => Value::UnsignedInt(text.parse().expect("a natural")),
        "float:" => Value::Float(text.parse().expect("a float")),
        "boolean:" => Value::Boolean(text.parse().expect("a boolean")),
        "entity:" => Value::Entity(text.parse().expect("an entity")),
        "bytes:" => Value::Bytes(
            (0..text.len())
                .step_by(2)
                .map(|at| u8::from_str_radix(&text[at..at + 2], 16).expect("hex"))
                .collect(),
        ),
        other => panic!("not captured: {other}"),
    }
}

/// Land captured facts as they arrive from a replica of 0.5.0.
async fn land(
    branch: &Branch,
    operator: &Operator,
    facts: &Json,
    cardinality: Cardinality,
) -> Result<()> {
    let mut changes = Changes::new();
    for fact in facts.as_array().expect("facts") {
        AttributeStatement {
            the: fact[0].as_str().expect("a relation").parse()?,
            of: fact[1].as_str().expect("an entity").parse()?,
            is: value(&fact[2]),
            cardinality: Some(cardinality),
        }
        .assert(&mut changes);
    }
    arrive(branch, operator, changes).await?;
    branch.refresh(operator).await?;
    Ok(())
}

/// A row: its subject, and what each field holds, a number by what it is.
type Row = (String, Vec<(String, Option<String>)>);

fn number(value: &ValueView<'_>) -> String {
    match value {
        ValueView::Float(float) => format!("{float:?}"),
        ValueView::UnsignedInt(natural) => format!("{natural}.0"),
        ValueView::SignedInt(integer) => format!("{integer}.0"),
        other => panic!("no number: {other:?}"),
    }
}

/// What 0.5.0 answered.
fn answered(rows: &Json) -> BTreeSet<Row> {
    rows.as_array()
        .expect("rows")
        .iter()
        .map(|row| {
            let fields = row.as_object().expect("a row");
            let held = fields
                .iter()
                .filter(|(name, _)| *name != "this")
                .map(|(name, held)| {
                    let held = (!held.is_null()).then(|| number(&ValueView::from(&value(held))));
                    (name.clone(), held)
                })
                .collect();
            (fields["this"].as_str().expect("a subject").into(), held)
        })
        .collect()
}

/// What `branch` answers of `concept`, spelled as 0.5.0 spelled it.
async fn answers(branch: &Branch, operator: &Operator, concept: &Json) -> Result<BTreeSet<Row>> {
    let mut concept = concept.clone();
    let names: BTreeSet<String> = {
        let fields = concept["with"].as_object_mut().expect("fields");
        for field in fields.values_mut() {
            let field = field.as_object_mut().expect("a field");
            if field.remove("pick").is_some() {
                field.insert("cardinality".into(), "many".into());
            }
        }
        fields.keys().cloned().collect()
    };
    let predicate: ConceptDescriptor = serde_json::from_value(concept)?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    for name in &names {
        terms.insert(name.clone(), Term::<Any>::var(name));
    }
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    Ok(rows
        .iter()
        .map(|row| {
            let held = names
                .iter()
                .map(|name| {
                    let held = row.view(name).flatten().map(|view| number(&view));
                    (name.clone(), held)
                })
                .collect();
            (row.entity().to_string(), held)
        })
        .collect())
}

/// Whether `branch` holds `concept` for transient.
async fn is_transient(branch: &Branch, operator: &Operator, concept: &Entity) -> Result<bool> {
    let held: Vec<_> = branch
        .claims()
        .select(
            Selector::new()
                .the("dialog.concept/transient".parse()?)
                .of(concept.clone()),
        )
        .perform(operator)
        .await?
        .collect()
        .await;
    Ok(!held.is_empty())
}

/// The rules `dialog.rule/invalid` lists on `branch`.
async fn invalid(branch: &Branch, operator: &Operator) -> Result<BTreeSet<Entity>> {
    let predicate: ConceptDescriptor = serde_json::from_value(json!({ "with": {
        "reason": { "the": "dialog.rule/invalid", "as": "text:" }
    }}))?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("reason".to_string(), Term::<Any>::var("reason"));
    let rows: Vec<ConceptConclusion> = branch
        .select(ConceptQuery { predicate, terms })
        .perform(operator)
        .try_vec()
        .await?;
    rows.iter()
        .map(|row| Ok(row.get::<Entity>("this")?))
        .collect()
}

/// Every rule 0.5.0 stored under a sized float is inert until
/// `upgrade_rules` is run after it arrived, which moves it, and
/// `dialog.rule/invalid` lists it until then. Then a rule of `float:64` answers what it
/// answered on 0.5.0, and one of `float:32` what 0.5.0 answered with
/// `float:64` in its place: each number as it is stored, not rounded to the
/// nearest single, and one past the range of a single too. The upgrade names
/// each of `float:32`, and none of `float:64`. The facts are as they were, and a second upgrade finds nothing to do.
#[dialog_common::test]
async fn it_reads_the_rules_of_a_sized_float_as_rules_of_a_float() -> Result<()> {
    let fixture = fixture();
    let cases = fixture.as_object().expect("cases");
    assert_eq!(cases.len(), 18);
    for (name, case) in cases {
        let double = &cases[&name.replace("sized-32", "sized-64")];
        let (operator, profile) = test_session_with_peer().await;
        let repo = test_repo(&operator, &profile).await;
        let branch = repo.branch("main").open().perform(&operator).await?;
        // The branch is upgraded already when a peer's rule arrives.
        branch.upgrade_rules().perform(&operator).await?;
        land(&branch, &operator, &case["installed"], Cardinality::Many).await?;
        land(&branch, &operator, &case["facts"], Cardinality::One).await?;
        let asked = case["ask"].as_array().expect("queries");
        for concept in asked {
            let rows = answers(&branch, &operator, concept).await?;
            assert_eq!(rows, BTreeSet::new(), "{name}: inert before the upgrade");
        }
        assert_eq!(
            Some(invalid(&branch, &operator).await?.len() as u64),
            case["rules"].as_u64(),
            "{name}: each is reported"
        );

        let upgraded = branch.upgrade_rules().perform(&operator).await?;
        branch.refresh(&operator).await?;
        assert_eq!(
            Some(upgraded.reinstalled.len() as u64),
            case["rules"].as_u64(),
            "{name}: {upgraded:?}"
        );
        let moved: BTreeSet<&Entity> = upgraded.reinstalled.iter().map(|(was, _)| was).collect();
        let named: BTreeSet<&Entity> = upgraded.sized_floats.iter().collect();
        match name.starts_with("sized-32") {
            true => assert_eq!(named, moved, "{name}: each may answer other rows"),
            false => assert!(named.is_empty(), "{name}: {upgraded:?}"),
        }
        assert!(upgraded.undecodable.is_empty(), "{name}: {upgraded:?}");
        assert!(upgraded.unmapped.is_empty(), "{name}: {upgraded:?}");
        assert!(upgraded.set_aside.is_empty(), "{name}: {upgraded:?}");

        assert_eq!(
            invalid(&branch, &operator).await?,
            BTreeSet::new(),
            "{name}"
        );
        for (at, concept) in asked.iter().enumerate() {
            assert_eq!(
                answers(&branch, &operator, concept).await?,
                answered(&double["answers"][at]),
                "{name}: query {at}"
            );
        }
        for concept in case["transient"].as_array().into_iter().flatten() {
            let concept: ConceptDescriptor = serde_json::from_value(concept.clone())?;
            assert!(
                is_transient(&branch, &operator, &concept.this()).await?,
                "{name}: its marker moves to the identity it has now"
            );
        }

        let again = branch.upgrade_rules().perform(&operator).await?;
        assert!(again.reinstalled.is_empty(), "{name}: {again:?}");
        assert!(again.sized_floats.is_empty(), "{name}: {again:?}");
    }
    Ok(())
}
