//! A number stored under a claim that reads it as another, a `1.5` under
//! `natural`, held in several layers: a read binding the layer answers each
//! layer's own claims, one naming a layer that layer's, across the layers the newest claim is read, and a
//! concept on a cycle of rules, which binds a number as it is stored, answers
//! as the concept on none does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::concept::descriptor::ConceptDescriptor;
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::type_system::Type as Kind;
use dialog_query::types::Any;
use dialog_query::{
    AttributeQuery, AttributeStatement, Cardinality, DeductiveRule, Parameters, Premise,
    Proposition, Term, Type,
};
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Stack};

const LAYERS: [&str; 3] = ["memory:", "memory:a", "memory:z"];

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// The distinct rows `premise` answers, each its value and layer: a cycle of
/// rules answers a row once. A row of a read that binds no layer is given
/// `layer`.
async fn rows<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    premise: Proposition,
    selected: &[&str],
    layer: &str,
) -> Result<Vec<String>> {
    rows_of(stack, env, vec![premise], selected, layer).await
}

/// The same of `premises` together.
async fn rows_of<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    premises: Vec<Proposition>,
    selected: &[&str],
    layer: &str,
) -> Result<Vec<String>> {
    // The entity is always selected, so a read of constants selects too.
    let query = PremiseQuery::new(
        premises
            .into_iter()
            .map(Premise::Assert)
            .collect::<Vec<_>>(),
        ["this"].iter().chain(selected).copied(),
    )?;
    let found: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    let mut rows: Vec<String> = found
        .iter()
        .map(|row| {
            let layer = match row.get("layer") {
                Some(Value::Entity(layer)) => layer.to_string(),
                _ => layer.to_string(),
            };
            format!("{:?} in {layer}", row.get("value"))
        })
        .collect();
    rows.sort();
    rows.dedup();
    Ok(rows)
}

/// `cell/value` read as `natural`, in `layer`.
fn attribute(
    cardinality: Cardinality,
    value: &Term<Any>,
    layer: Term<Entity>,
) -> Result<Proposition> {
    Ok(Proposition::from(
        AttributeQuery::new(
            Term::<Relation>::from(Relation::from(
                "cell/value".parse::<dialog_corpus::Relation>()?,
            )),
            Term::var("this"),
            value.clone(),
            Term::blank(),
            Some(cardinality),
        )
        .with_layer(layer),
    ))
}

/// `{mark, value}`, its number read in `layer`, where one is given.
fn pair(cardinality: &str, layer: Option<Json>) -> Result<ConceptDescriptor> {
    let mut value = json!({ "the": "cell/value", "as": "natural:", "cardinality": cardinality });
    if let Some(layer) = layer {
        value["in"] = layer;
    }
    Ok(serde_json::from_value(json!({ "with": {
        "mark": { "the": "mark/value", "as": "boolean:", "cardinality": "many" },
        "value": value
    } }))?)
}

/// A read of [`pair`], binding the layer to `layer` where `free`.
fn concept(predicate: ConceptDescriptor, value: &Term<Any>, free: bool) -> Proposition {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("mark".into(), Term::var("mark"));
    terms.insert("value".into(), value.clone());
    if free {
        terms.insert("layer".into(), Term::var("layer"));
    }
    Proposition::Concept(ConceptQuery { predicate, terms })
}

/// The rule that puts `pair` on a cycle through its mark. No `none/next` is
/// stored, so it concludes nothing and changes no answer.
fn cycling(pair: &ConceptDescriptor) -> Result<DeductiveRule> {
    let pair = serde_json::to_value(pair)?;
    let rule: DeductiveRuleDescriptor = serde_json::from_value(json!({
        "deduce": { "with": { "mark": pair["with"]["mark"].clone() } },
        "when": [
            {
                "assert": { "with": { "next": { "the": "none/next", "as": "entity:" } } },
                "where": { "this": var("this"), "next": var("next") }
            },
            {
                "assert": pair,
                "where": { "this": var("next"), "mark": var("mark"), "value": var("value") }
            },
        ]
    }))?;
    Ok(rule.compile()?)
}

/// A stack whose primary declares the other layers of [`LAYERS`], holding
/// `claims` of one cell, each in its layer, the last the newest.
async fn holding<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    claims: &[(Value, &str)],
    rule: Option<DeductiveRule>,
) -> Result<Stack> {
    let env = &peers.0;
    let repo = test_repo(&peers.0, &peers.1).await;
    let branch = repo.branch("main").open().perform(env).await?;
    let mut transaction = branch.transaction().assert(
        dialog_query::the!("mark/value")
            .of(entity("doc:1"))
            .is(true),
    );
    for layer in &LAYERS[1..] {
        transaction = transaction.assert(LayerDeclaration::new(entity(layer), LayerType::Branch));
    }
    if let Some(rule) = rule {
        transaction = transaction.assert(rule);
    }
    transaction.commit().publish().perform(env).await?;
    let stack = branch.stack().perform(env).await?;
    for (at, (value, layer)) in claims.iter().enumerate() {
        // Writes of its own first, so each claim is newer than the last
        // whichever layers they lie in, the primary's setup counted.
        for pad in 0..=at * 8 {
            let mut changes = Changes::new();
            dialog_query::the!("doc/pad")
                .of(entity("doc:1"))
                .is(format!("{at}/{pad}"))
                .at(entity(layer))
                .assert(&mut changes);
            stack.assert(changes).perform(env).await?;
        }
        let mut changes = Changes::new();
        AttributeStatement {
            the: dialog_query::the!("cell/value"),
            of: entity("doc:1"),
            is: value.clone(),
            // Many, so that a claim of an equal number retracts none.
            cardinality: Some(Cardinality::Many),
        }
        .at(entity(layer))
        .assert(&mut changes);
        stack.assert(changes).perform(env).await?;
    }
    stack.settle(env).await?;
    Ok(stack)
}

/// A number of another type beside a natural in two layers, one claim held
/// by both at two versions, and a claim `natural` does not read.
fn cells() -> Vec<Vec<(Value, &'static str)>> {
    use Value::{Float, SignedInt, UnsignedInt};
    vec![
        vec![(Float(1.5), "memory:a"), (UnsignedInt(1), "memory:z")],
        vec![(UnsignedInt(1), "memory:z"), (Float(1.5), "memory:a")],
        vec![(Float(1.5), "memory:"), (UnsignedInt(2), "memory:a")],
        vec![
            (Float(1.5), "memory:a"),
            (UnsignedInt(2), "memory:z"),
            (Float(1.5), "memory:z"),
        ],
        vec![
            (Float(1.5), "memory:z"),
            (UnsignedInt(2), "memory:a"),
            (Float(1.5), "memory:a"),
        ],
        vec![
            (Float(1.5), "memory:a"),
            (Float(1.5), "memory:z"),
            (SignedInt(-3), "memory:z"),
        ],
    ]
}

/// The rows a read of `value` gives of `claims`, oldest first, by the
/// definition alone: of those that `natural` reads, the newest under `one`,
/// each its number as read, or met by it where `value` is a constant
/// (#1592). Every claim takes part in a read that is not `typed`, as it is
/// stored.
fn answered(
    claims: &[&(Value, &str)],
    one: bool,
    value: &Term<Any>,
    layer: &str,
    typed: bool,
) -> Vec<String> {
    let read = |stored: &Value| stored.clone().viewed_as(Type::UnsignedInt);
    let mut standing: Vec<&Value> = claims
        .iter()
        .map(|(stored, _)| stored)
        .filter(|stored| !typed || read(stored).is_some())
        .collect();
    if one {
        standing.drain(..standing.len().saturating_sub(1));
    }
    standing
        .into_iter()
        .filter_map(|stored| match value {
            Term::Constant(asked) => {
                let met = match typed {
                    true => read(stored).is_some_and(|read| read.same_number(asked)),
                    false => stored.same_number(asked),
                };
                met.then_some(None)
            }
            _ => Some(read(stored)),
        })
        .map(|value| format!("{value:?} in {layer}"))
        .collect()
}

/// The read that binds `value` to the number `doc:2` holds.
fn ask() -> Result<AttributeQuery> {
    Ok(AttributeQuery::new(
        Term::<Relation>::from(Relation::from(
            "ask/value".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(entity("doc:2")),
        Term::var("value"),
        Term::blank(),
        Some(Cardinality::Many),
    ))
}

/// A number an earlier read binds, met in a free layer, in each layer named
/// and across them all, by a read of a type that rounds (`natural`), one of a
/// type that does not (`any`) and a concept's field: a row for each layer that
/// holds what the read reads as it, under that layer (#1806). The earlier read
/// names its entity, so it runs first and the other is looked up by the number.
/// A third read in the same free layer then finds what that layer holds.
async fn joined<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let mut wrong = Vec::new();
    let one_twice = vec![
        (Value::UnsignedInt(1), "memory:a"),
        (Value::UnsignedInt(1), "memory:z"),
    ];
    for claims in cells().into_iter().chain([one_twice]) {
        let stack = holding(&peers, &claims, None).await?;
        let mut changes = Changes::new();
        dialog_query::the!("ask/value")
            .of(entity("doc:2"))
            .is(1u32)
            .at(entity("memory:"))
            .assert(&mut changes);
        for layer in LAYERS {
            dialog_query::the!("side/value")
                .of(entity("doc:1"))
                .is(format!("held in {layer}"))
                .at(entity(layer))
                .assert(&mut changes);
        }
        stack.assert(changes).perform(env).await?;
        stack.settle(env).await?;
        for (cardinality, spelled) in [(Cardinality::One, "one"), (Cardinality::Many, "many")] {
            let one = cardinality == Cardinality::One;
            let natural = Term::typed_var("value", Kind::from(Type::UnsignedInt));
            let any = Term::<Any>::var("value");
            let met = |held: &[&(Value, &str)], layer: &str, typed: bool| {
                let met = format!("{:?} in {layer}", Some(Value::UnsignedInt(1)));
                let found = match typed {
                    true => answered(held, one, &natural, layer, true).contains(&met),
                    false => {
                        let asked = Term::Constant(Value::UnsignedInt(1));
                        !answered(held, one, &asked, layer, false).is_empty()
                    }
                };
                found.then_some(met).into_iter().collect::<Vec<_>>()
            };
            let within = |layer: &str| -> Vec<&(Value, &str)> {
                claims.iter().filter(|(_, at)| *at == layer).collect()
            };
            let each = |typed: bool| -> Vec<String> {
                LAYERS
                    .iter()
                    .flat_map(|layer| met(&within(layer), layer, typed))
                    .collect()
            };
            let all: Vec<_> = claims.iter().collect();
            let mut reads = vec![
                (
                    "the pair in a free layer".to_string(),
                    concept(pair(spelled, Some(var("layer")))?, &natural, true),
                    "",
                    each(true),
                ),
                (
                    "the pair across the layers".to_string(),
                    concept(pair(spelled, None)?, &natural, false),
                    "any",
                    met(&all, "any", true),
                ),
            ];
            for (kind, value, typed) in [("natural", &natural, true), ("any", &any, false)] {
                reads.push((
                    format!("{kind} in a free layer"),
                    attribute(cardinality, value, Term::var("layer"))?,
                    "",
                    each(typed),
                ));
                reads.push((
                    format!("{kind} across the layers"),
                    attribute(cardinality, value, Term::blank())?,
                    "any",
                    met(&all, "any", typed),
                ));
                for layer in LAYERS {
                    reads.push((
                        format!("{kind} in {layer}"),
                        attribute(cardinality, value, Term::from(entity(layer)))?,
                        layer,
                        met(&within(layer), layer, typed),
                    ));
                }
            }
            for (kind, value, typed) in [("natural", &natural, true), ("any", &any, false)] {
                let side = AttributeQuery::new(
                    Term::<Relation>::from(Relation::from(
                        "side/value".parse::<dialog_corpus::Relation>()?,
                    )),
                    Term::var("this"),
                    Term::<Any>::var("side"),
                    Term::blank(),
                    Some(Cardinality::Many),
                )
                .with_layer(Term::var("layer"));
                let premises = vec![
                    Proposition::from(ask()?),
                    attribute(cardinality, value, Term::var("layer"))?,
                    Proposition::from(side),
                ];
                let query = PremiseQuery::new(
                    premises
                        .into_iter()
                        .map(Premise::Assert)
                        .collect::<Vec<_>>(),
                    ["this", "side"],
                )?;
                let found: Vec<PremiseRow> =
                    stack.query().select(query).perform(env).try_vec().await?;
                let found: BTreeSet<String> = found
                    .iter()
                    .map(|row| format!("{:?}", row.get("side")))
                    .collect();
                let expected: BTreeSet<String> = LAYERS
                    .iter()
                    .filter(|layer| !met(&within(layer), layer, typed).is_empty())
                    .map(|layer| format!("{:?}", Some(Value::String(format!("held in {layer}")))))
                    .collect();
                if found != expected {
                    wrong.push(format!(
                        "{claims:?} {spelled}, a read after {kind}: {found:?}, not {expected:?}"
                    ));
                }
            }
            for (what, read, layer, expected) in reads {
                let premises = vec![Proposition::from(ask()?), read];
                let selected: &[&str] = match layer {
                    "" => &["value", "layer"],
                    _ => &["value"],
                };
                let found = rows_of(&stack, env, premises, selected, layer).await?;
                if found != expected {
                    wrong.push(format!(
                        "{claims:?} {spelled}, {what}: {found:?}, not {expected:?}"
                    ));
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

async fn scenario<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let asked = [
        Term::typed_var("value", Kind::from(Type::UnsignedInt)),
        Term::Constant(Value::UnsignedInt(1)),
        Term::Constant(Value::Float(1.5)),
        Term::Constant(Value::UnsignedInt(2)),
    ];
    let mut wrong = Vec::new();
    for claims in cells() {
        let off = holding(&peers, &claims, None).await?;
        for (cardinality, spelled) in [(Cardinality::One, "one"), (Cardinality::Many, "many")] {
            let one = cardinality == Cardinality::One;
            let across = pair(spelled, None)?;
            let on = holding(&peers, &claims, Some(cycling(&across)?)).await?;
            for value in &asked {
                let mut check = |what: &str, found: Vec<String>, mut expected: Vec<String>| {
                    expected.sort();
                    expected.dedup();
                    if found != expected {
                        wrong.push(format!(
                            "{claims:?} {spelled} {value:?}, {what}: {found:?}, not {expected:?}"
                        ));
                    }
                };
                let selected: &[&str] = match value {
                    Term::Constant(_) => &[],
                    _ => &["value"],
                };
                let with_layer = [selected, &["layer"]].concat();

                let each = |typed: bool| {
                    let mut each = Vec::new();
                    for layer in LAYERS {
                        let held: Vec<_> = claims.iter().filter(|(_, at)| *at == layer).collect();
                        each.extend(answered(&held, one, value, layer, typed));
                    }
                    each
                };
                let read = attribute(cardinality, value, Term::var("layer"))?;
                let free = rows(&off, env, read, &with_layer, "").await?;
                // The term holds the type here, and a constant has none.
                check("a free layer", free, each(!value.is_constant()));
                let read = concept(pair(spelled, Some(var("layer")))?, value, true);
                let free = rows(&off, env, read, &with_layer, "").await?;
                check("the pair in a free layer", free, each(true));

                // Of the layer named alone, whatever another holds (#1260).
                for layer in LAYERS {
                    let held: Vec<_> = claims.iter().filter(|(_, at)| *at == layer).collect();
                    let read = attribute(cardinality, value, Term::from(entity(layer)))?;
                    let found = rows(&off, env, read, selected, layer).await?;
                    check(
                        &format!("{layer} named"),
                        found,
                        answered(&held, one, value, layer, !value.is_constant()),
                    );
                    let read = concept(pair(spelled, Some(json!(layer)))?, value, false);
                    let found = rows(&off, env, read, selected, layer).await?;
                    check(
                        &format!("the pair in {layer}"),
                        found,
                        answered(&held, one, value, layer, true),
                    );
                }

                let all: Vec<_> = claims.iter().collect();
                for (what, stack) in [("off", &off), ("on", &on)] {
                    let read = concept(across.clone(), value, false);
                    let found = rows(stack, env, read, selected, "any").await?;
                    check(
                        &format!("the pair across the layers {what} a cycle"),
                        found,
                        answered(&all, one, value, "any", true),
                    );
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_number_in_each_layer_as_its_type_does() -> Result<()> {
    scenario(test_session_with_peer().await).await
}

/// The same on the filesystem provider. A wasm build has no filesystem:
/// there `it_reads_a_number_in_each_layer_as_its_type_does` asks it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_number_in_each_layer_as_its_type_does_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    scenario(filesystem_session_with_peer(root.path()).await?).await
}

#[dialog_common::test]
async fn it_joins_a_number_in_the_layer_that_holds_it() -> Result<()> {
    joined(test_session_with_peer().await).await
}

/// The same on the filesystem provider. A wasm build has no filesystem:
/// there `it_joins_a_number_in_the_layer_that_holds_it` asks it.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_joins_a_number_in_the_layer_that_holds_it_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    joined(filesystem_session_with_peer(root.path()).await?).await
}
