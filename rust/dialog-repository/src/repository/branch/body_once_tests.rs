//! What a concept that rules derive answers, across the shapes of rule a
//! change to how a rule's body is evaluated must keep answering alike.
//!
//! A rule concluding a concept of several fields is resolved as one rule per
//! field, each over the same body, and a read of the concept joins the
//! fields on the entity. So a concept's answer is, for each entity, every
//! combination of the values each field is derived (or stored) with: a body
//! that gives one entity two rows answers the cross product of their fields,
//! not the two rows. These tests pin each shape's answer as it is, so an
//! evaluation that runs a body once instead of once per field answers the
//! same.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_query::attribute::AttributeStatement;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{Cardinality, ConceptConclusion, ConceptQuery, DeductiveRule};
use serde_json::{Value as Json, json};

use crate::Branch;
use crate::helpers::test_repo;

/// A variable named `name`.
fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn person(name: &str) -> Result<Entity> {
    Ok(format!("id:person-{name}").parse()?)
}

/// A fact under `cardinality`.
fn fact(the: &str, of: &Entity, is: Value, cardinality: Cardinality) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(cardinality),
    })
}

/// The facts every shape reads: `ann` has two tags, an age and two scores;
/// `bob` one tag and no age; `bob`'s parent is `ann` and `cy`'s is `bob`.
fn facts() -> Result<Vec<AttributeStatement>> {
    let (ann, bob, cy) = (person("ann")?, person("bob")?, person("cy")?);
    let text = |value: &str| Value::String(value.into());
    Ok(vec![
        fact("src/name", &ann, text("ann"), Cardinality::One)?,
        fact("src/name", &bob, text("bob"), Cardinality::One)?,
        fact("src/name", &cy, text("cy"), Cardinality::One)?,
        fact("src/tag", &ann, text("x"), Cardinality::Many)?,
        fact("src/tag", &ann, text("y"), Cardinality::Many)?,
        fact("src/tag", &bob, text("z"), Cardinality::Many)?,
        fact("src/age", &ann, Value::UnsignedInt(30), Cardinality::One)?,
        fact("src/parent", &bob, Value::Entity(ann), Cardinality::One)?,
        fact("src/parent", &cy, Value::Entity(bob), Cardinality::One)?,
    ])
}

fn rule(json: Json) -> Result<DeductiveRule> {
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(json)?.compile()?)
}

fn name() -> Json {
    json!({ "the": "src/name", "as": "text:" })
}

/// A read of `field` of `this` from a concept of one field `the`.
fn read(the: Json, this: &str, value: &str) -> Json {
    json!({
        "assert": { "with": { "value": the } },
        "where": { "this": var(this), "value": var(value) }
    })
}

/// One shape: the concept read, the rules that derive it, and what it
/// answers, each row its entity and its fields' values in field order.
struct Shape {
    name: &'static str,
    concept: Json,
    rules: Vec<Json>,
    answer: Vec<&'static str>,
}

fn shapes() -> Vec<Shape> {
    let tag_many = json!({ "the": "src/tag", "as": "text:", "pick": "all" });
    vec![
        Shape {
            name: "one row per entity",
            concept: json!({ "with": {
                "age": { "the": "view.one/age", "as": "natural:" },
                "name": { "the": "view.one/name", "as": "text:" }
            } }),
            rules: vec![json!({
                "deduce": { "with": {
                    "age": { "the": "view.one/age", "as": "natural:" },
                    "name": { "the": "view.one/name", "as": "text:" }
                } },
                "when": [
                    read(name(), "this", "name"),
                    read(json!({ "the": "src/age", "as": "natural:" }), "this", "age")
                ]
            })],
            answer: vec!["ann | 30 | ann"],
        },
        Shape {
            name: "two rows of one entity answer the cross product of their fields",
            concept: json!({ "with": {
                "left": { "the": "view.cross/left", "as": "text:", "cardinality": "many" },
                "right": { "the": "view.cross/right", "as": "text:", "cardinality": "many" }
            } }),
            rules: vec![json!({
                "deduce": { "with": {
                    "left": { "the": "view.cross/left", "as": "text:", "cardinality": "many" },
                    "right": { "the": "view.cross/right", "as": "text:", "cardinality": "many" }
                } },
                "when": [
                    read(tag_many.clone(), "this", "left"),
                    { "assert": "==", "where": { "this": var("right"), "is": var("left") } }
                ]
            })],
            answer: vec![
                "ann | x | x",
                "ann | x | y",
                "ann | y | x",
                "ann | y | y",
                "bob | z | z",
            ],
        },
        Shape {
            name: "two rules for one concept",
            concept: json!({ "with": {
                "label": { "the": "view.two/label", "as": "text:", "cardinality": "many" },
                "name": { "the": "view.two/name", "as": "text:" }
            } }),
            rules: vec![
                json!({
                    "deduce": { "with": {
                        "label": { "the": "view.two/label", "as": "text:", "cardinality": "many" },
                        "name": { "the": "view.two/name", "as": "text:" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(tag_many.clone(), "this", "label")
                    ]
                }),
                json!({
                    "deduce": { "with": {
                        "label": { "the": "view.two/label", "as": "text:", "cardinality": "many" },
                        "name": { "the": "view.two/name", "as": "text:" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(json!({ "the": "src/age", "as": "natural:" }), "this", "age"),
                        { "assert": "==", "where": { "this": var("label"), "is": "aged" } }
                    ]
                }),
            ],
            answer: vec![
                "ann | aged | ann",
                "ann | x | ann",
                "ann | y | ann",
                "bob | z | bob",
            ],
        },
        Shape {
            name: "an optional field",
            concept: json!({ "with": {
                "age": { "the": "view.opt/age", "as": "natural:", "optional": true },
                "name": { "the": "view.opt/name", "as": "text:" }
            } }),
            rules: vec![json!({
                "deduce": { "with": {
                    "age": { "the": "view.opt/age", "as": "natural:", "optional": true },
                    "name": { "the": "view.opt/name", "as": "text:" }
                } },
                "when": [
                    read(name(), "this", "name"),
                    {
                        "assert": { "with": {
                            "age": { "the": "src/age", "as": "natural:", "optional": true },
                            "name": { "the": "src/name", "as": "text:" }
                        } },
                        "where": { "this": var("this"), "age": var("age"), "name": var("name") }
                    }
                ]
            })],
            answer: vec!["ann | 30 | ann", "bob | - | bob", "cy | - | cy"],
        },
        Shape {
            name: "a recursive rule of one field",
            concept: json!({ "with": {
                "ancestor": { "the": "view.anc1/ancestor", "as": "entity:", "cardinality": "many" }
            } }),
            rules: vec![
                json!({
                    "deduce": { "with": {
                        "ancestor": { "the": "view.anc1/ancestor", "as": "entity:", "cardinality": "many" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(json!({ "the": "src/parent", "as": "entity:" }), "this", "ancestor")
                    ]
                }),
                json!({
                    "deduce": { "with": {
                        "ancestor": { "the": "view.anc1/ancestor", "as": "entity:", "cardinality": "many" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(json!({ "the": "src/parent", "as": "entity:" }), "this", "parent"),
                        {
                            "assert": { "with": {
                                "ancestor": { "the": "view.anc1/ancestor", "as": "entity:", "cardinality": "many" }
                            } },
                            "where": { "this": var("parent"), "ancestor": var("ancestor") }
                        }
                    ]
                }),
            ],
            answer: vec![
                "bob | id:person-ann",
                "cy | id:person-ann",
                "cy | id:person-bob",
            ],
        },
        Shape {
            // Today a recursion through a concept of two fields answers one
            // level only: `cy`'s ancestor `ann`, through `bob`, is missing,
            // which the rule of one field above answers. Pinned as it is, so a
            // change to how a body is evaluated shows here if it moves it.
            name: "a recursive rule of two fields",
            concept: json!({ "with": {
                "ancestor": { "the": "view.anc/ancestor", "as": "entity:", "cardinality": "many" },
                "name": { "the": "view.anc/name", "as": "text:" }
            } }),
            rules: vec![
                json!({
                    "deduce": { "with": {
                        "ancestor": { "the": "view.anc/ancestor", "as": "entity:", "cardinality": "many" },
                        "name": { "the": "view.anc/name", "as": "text:" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(json!({ "the": "src/parent", "as": "entity:" }), "this", "ancestor")
                    ]
                }),
                json!({
                    "deduce": { "with": {
                        "ancestor": { "the": "view.anc/ancestor", "as": "entity:", "cardinality": "many" },
                        "name": { "the": "view.anc/name", "as": "text:" }
                    } },
                    "when": [
                        read(name(), "this", "name"),
                        read(json!({ "the": "src/parent", "as": "entity:" }), "this", "parent"),
                        {
                            "assert": { "with": {
                                "ancestor": { "the": "view.anc/ancestor", "as": "entity:", "cardinality": "many" },
                                "name": { "the": "view.anc/name", "as": "text:" }
                            } },
                            "where": { "this": var("parent"), "ancestor": var("ancestor") }
                        }
                    ]
                }),
            ],
            answer: vec!["bob | id:person-ann | bob", "cy | id:person-bob | cy"],
        },
    ]
}

/// Each row of `rows` as its entity's name and its fields' values in
/// field order, `-` for an absent value, sorted.
fn spelled(rows: &[ConceptConclusion], fields: &[String]) -> Vec<String> {
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            let this = row.this_uri().trim_start_matches("id:person-").to_string();
            let mut parts = vec![this];
            for field in fields {
                parts.push(match row.view(field) {
                    Some(Some(value)) => match value.to_value().unwrap_or(Value::Boolean(false)) {
                        Value::String(text) => text,
                        Value::UnsignedInt(number) => number.to_string(),
                        Value::Entity(entity) => entity.to_string(),
                        other => format!("{other:?}"),
                    },
                    _ => "-".to_string(),
                });
            }
            parts.join(" | ")
        })
        .collect();
    spelled.sort();
    spelled
}

/// What `shape`'s concept answers over `facts()` on a fresh branch.
async fn answer(shape: &Shape) -> Result<Vec<String>> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch: Branch = repository.branch("main").open().perform(&session).await?;
    let mut transaction = branch.transaction();
    for fact in facts()? {
        transaction = transaction.assert(fact);
    }
    for json in &shape.rules {
        transaction = transaction.assert(rule(json.clone())?);
    }
    transaction.commit().publish().perform(&session).await?;

    let fields: Vec<String> = shape
        .concept
        .get("with")
        .and_then(Json::as_object)
        .map(|with| with.keys().cloned().collect())
        .unwrap_or_default();
    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), var("this"));
    for field in &fields {
        bound.insert(field.clone(), var(field));
    }
    let query: ConceptQuery = serde_json::from_value(json!({
        "assert": shape.concept,
        "where": bound
    }))?;
    let rows: Vec<ConceptConclusion> = branch
        .query()
        .select(query)
        .perform(&session)
        .try_vec()
        .await?;
    Ok(spelled(&rows, &fields))
}

/// Each shape answers what it answers today.
#[dialog_common::test]
async fn a_concept_that_rules_derive_answers_alike_in_every_shape() -> Result<()> {
    for shape in shapes() {
        let answered = answer(&shape).await;
        assert!(
            matches!(&answered, Ok(rows) if rows == &shape.answer),
            "{}: {answered:?}",
            shape.name
        );
    }
    Ok(())
}

/// The rows a poll of a subscription reads after one person's tag changes,
/// when the concept derives `fields` (`tag` alone, or `name` and `tag`)
/// from one body that reads both: `people` people with a name and a tag.
async fn maintained_reads(people: usize, fields: &[&str]) -> Result<(usize, usize)> {
    let (session, peer) = test_session_with_peer().await;
    let repository = test_repo(&session, &peer).await;
    let branch: Branch = repository.branch("main").open().perform(&session).await?;
    let head = |field: &str| match field {
        "name" => json!({ "the": "view.pair/name", "as": "text:" }),
        _ => json!({ "the": "view.pair/tag", "as": "text:", "cardinality": "many" }),
    };
    let mut with = serde_json::Map::new();
    for field in fields {
        with.insert((*field).into(), head(field));
    }
    let concept = json!({ "with": with });
    let derive = rule(json!({
        "deduce": concept,
        "when": [
            read(name(), "this", "name"),
            read(
                json!({ "the": "src/tag", "as": "text:", "pick": "all" }),
                "this",
                "tag"
            )
        ]
    }))?;
    let mut transaction = branch.transaction().assert(derive);
    for index in 0..people {
        let this = person(&index.to_string())?;
        transaction = transaction
            .assert(fact(
                "src/name",
                &this,
                Value::String(format!("n{index}")),
                Cardinality::One,
            )?)
            .assert(fact(
                "src/tag",
                &this,
                Value::String("old".into()),
                Cardinality::Many,
            )?)
            .assert(fact(
                "src/tag",
                &this,
                Value::String("kept".into()),
                Cardinality::Many,
            )?);
    }
    transaction.commit().publish().perform(&session).await?;

    let mut bound = serde_json::Map::new();
    bound.insert("this".into(), var("this"));
    for field in fields {
        bound.insert((*field).into(), var(field));
    }
    let query: ConceptQuery = serde_json::from_value(json!({ "assert": concept, "where": bound }))?;
    let mut subscription = branch.subscribe(query).counting();
    subscription.poll(&session).await?;
    let read = |subscription: &crate::Subscription<ConceptQuery>| {
        subscription
            .rows_read()
            .ok_or_else(|| anyhow::anyhow!("a counting subscription counts"))
    };
    let first = read(&subscription)?;

    let changed = person("0")?;
    branch
        .transaction()
        .assert(fact(
            "src/tag",
            &changed,
            Value::String("new".into()),
            Cardinality::Many,
        )?)
        .commit()
        .publish()
        .perform(&session)
        .await?;
    subscription.poll(&session).await?;
    Ok((first, read(&subscription)? - first))
}

/// A concept of two fields that one body derives reads, at its first poll
/// and at a maintained poll after one fact changes, what the same body
/// deriving one field reads, plus the second field's lookup of each row:
/// the body runs once for the rule, not once for each field.
#[dialog_common::test]
async fn a_rule_of_two_fields_reads_its_body_once() -> Result<()> {
    const PEOPLE: usize = 64;
    let one = maintained_reads(PEOPLE, &["tag"]).await?;
    let two = maintained_reads(PEOPLE, &["name", "tag"]).await?;
    eprintln!("READS one field {one:?}, two fields {two:?}");
    assert!(
        two.0 <= one.0 + PEOPLE && two.1 <= one.1 + 2,
        "rows read at the first poll and at a maintained poll, one field {one:?}, two fields {two:?}"
    );
    Ok(())
}
