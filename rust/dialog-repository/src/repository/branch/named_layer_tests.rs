//! A one-valued read naming a layer elects among that layer's claims,
//! whether the subject is bound or found by the read (#1260). A read that
//! finds its subject by the value, by a range of it or by an entry of a
//! keyed relation elected each cell again across every layer, so a value
//! another layer overruled was no answer in its own.
//!
//! Each runs on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Relation as CorpusRelation, Statement as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::{Output as _, PremiseQuery};
use dialog_query::{AttributeStatement, Cardinality, Premise, Proposition, Relation};
use serde_json::{Value as Json, json};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Stack, memory_layer, session_layer};

const RANK: &str = "probe.named/rank";
const ENTRIES: &str = "probe.named-entry";
const KEYS: [&str; 2] = ["k", "l"];
const SUBJECTS: usize = 4;
const RANKS: u64 = 4;

/// What one read asks of the value, and the values it takes.
type Asked = (&'static str, fn(u64) -> bool, fn() -> Vec<Json>);

/// Each way a read finds a subject by more than the relation.
const ASKED: [Asked; 3] = [
    ("any", |_| true, Vec::new),
    ("the value 2", |value| value == 2, Vec::new),
    (
        "below 2",
        |value| value < 2,
        || vec![json!({ "assert": "<", "where": { "of": variable("is"), "with": 2 } })],
    ),
];

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn subject(at: usize) -> Entity {
    format!("id:{at}").parse().expect("an entity")
}

/// The four layers the facts lie in.
fn layers() -> Result<[Entity; 4]> {
    Ok([
        memory_layer(),
        session_layer(),
        "memory:a".parse()?,
        "memory:b".parse()?,
    ])
}

/// The read of the relation or of an entry of the keyed one, `of` a
/// subject or a variable, in `layer`, its value asked as `asked`.
fn read(keyed: Option<Json>, of: Json, layer: Json, asked: &Asked) -> Result<Vec<Premise>> {
    let mut found = json!({ "of": of, "is": variable("is"), "in": layer });
    let the = match keyed {
        Some(key) => {
            found["key"] = key;
            json!({ "domain": ENTRIES, "keyed": "dictionary" })
        }
        None => json!({ "symbol:": RANK }),
    };
    let mut premises = asked.2();
    // The value written out is a constant of the read, not a premise.
    if asked.0 == "the value 2" {
        found["is"] = json!(2);
    }
    premises.insert(
        0,
        json!({ "assert": { "the": the, "cardinality": "one" }, "where": found }),
    );
    premises
        .into_iter()
        .map(|premise| {
            Ok(Premise::Assert(serde_json::from_value::<Proposition>(
                premise,
            )?))
        })
        .collect()
}

/// The rows `premises` answer, each the values of `select`, sorted.
async fn answered<S: PeerSpace>(
    stack: &Stack,
    session: &Peer<S, Session>,
    premises: Vec<Premise>,
    select: &[&str],
) -> Result<Vec<String>> {
    let rows = stack
        .query()
        .select(PremiseQuery::new(premises, select.iter().copied())?)
        .perform(session)
        .try_vec()
        .await?;
    let mut spelled: Vec<String> = rows
        .iter()
        .map(|row| {
            select
                .iter()
                .map(|name| match row.get(name) {
                    Some(Value::Entity(entity)) => entity.to_string(),
                    Some(other) => format!("{other:?}"),
                    None => "-".into(),
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    spelled.sort();
    Ok(spelled)
}

/// Over ranks and entries placed in four layers by a fixed sequence, each
/// written in its own order, a read with the subject free answers what the
/// same read answers for each subject bound, in each layer named, in none
/// and in `?where`; and a read naming a layer finds each subject that
/// holds what is asked in that layer.
async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let mut next = 7u64;
    let mut draw = |below: u64| {
        next = next.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (next >> 33) % below
    };
    for round in 0..3 {
        let branch = repo
            .branch(format!("round-{round}").as_str())
            .open()
            .perform(session)
            .await?;
        let layers = layers()?;
        branch
            .transaction()
            .assert(LayerDeclaration::new(layers[2].clone(), LayerType::Branch))
            .assert(LayerDeclaration::new(layers[3].clone(), LayerType::Branch))
            .commit()
            .publish()
            .perform(session)
            .await?;
        branch.refresh(session).await?;
        let stack = branch.stack().perform(session).await?;
        let relations = [
            RANK.to_string(),
            format!("{ENTRIES}/{}", KEYS[0]),
            format!("{ENTRIES}/{}", KEYS[1]),
        ];
        // Whether `layers[l]` holds `relations[r]` of `subject(s)`, and what.
        let mut held = Vec::new();
        for (l, _) in layers.iter().enumerate() {
            for (r, _) in relations.iter().enumerate() {
                for s in 0..SUBJECTS {
                    if draw(3) > 0 {
                        held.push((l, r, s, draw(RANKS)));
                    }
                }
            }
        }
        for at in (1..held.len()).rev() {
            held.swap(at, draw(at as u64 + 1) as usize);
        }
        for &(l, r, s, value) in &held {
            stack
                .transaction()
                .assert(
                    AttributeStatement {
                        the: Relation::from(relations[r].parse::<CorpusRelation>()?),
                        of: subject(s),
                        is: Value::UnsignedInt(value.into()),
                        cardinality: Some(Cardinality::One),
                    }
                    .at(layers[l].clone()),
                )
                .commit()
                .publish()
                .perform(session)
                .await?;
        }
        let named = layers.iter().map(|layer| Some(layer.clone()));
        for layer in named.chain([None]) {
            let spelled = match &layer {
                Some(layer) => json!(layer.to_string()),
                None => json!({ "?": {} }),
            };
            for asked in &ASKED {
                for keyed in [None, Some(json!(KEYS[0])), Some(variable("key"))] {
                    let select: &[&str] = match &keyed {
                        Some(Json::Object(_)) => &["of", "is", "key"],
                        _ => &["of", "is"],
                    };
                    let said = format!(
                        "round {round}, {asked:?} of {keyed:?} in {spelled}",
                        asked = asked.0
                    );
                    // A value written out binds no `is`.
                    let select: Vec<&str> = select
                        .iter()
                        .copied()
                        .filter(|name| *name != "is" || asked.0 != "the value 2")
                        .collect();
                    let free = answered(
                        &stack,
                        session,
                        read(keyed.clone(), variable("of"), spelled.clone(), asked)?,
                        &select,
                    )
                    .await?;
                    let mut bound = Vec::new();
                    for s in 0..SUBJECTS {
                        let rest: Vec<&str> = select
                            .iter()
                            .copied()
                            .filter(|name| *name != "of")
                            .collect();
                        let of = json!(subject(s).to_string());
                        let mut premises = read(keyed.clone(), of, spelled.clone(), asked)?;
                        // Something to select where nothing else is bound.
                        let rest = match rest.is_empty() {
                            true => {
                                let mut one = read(
                                    keyed.clone(),
                                    json!(subject(s).to_string()),
                                    spelled.clone(),
                                    &ASKED[0],
                                )?;
                                premises.append(&mut one);
                                vec!["is"]
                            }
                            false => rest,
                        };
                        for row in answered(&stack, session, premises, &rest).await? {
                            bound.push(match rest == ["is"] && !select.contains(&"is") {
                                true => subject(s).to_string(),
                                false => format!("{} {row}", subject(s)),
                            });
                        }
                    }
                    bound.sort();
                    assert_eq!(free, bound, "{said}: a free subject answers as a bound one");
                    let Some(layer) = &layer else { continue };
                    let expected = held
                        .iter()
                        .filter(|(l, r, _, value)| {
                            layers[*l] == *layer
                                && asked.1(*value)
                                && match &keyed {
                                    None => *r == 0,
                                    Some(Json::Object(_)) => *r > 0,
                                    Some(_) => *r == 1,
                                }
                        })
                        .count();
                    assert_eq!(free.len(), expected, "{said}: {free:?}");
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_elects_in_the_layer_named_with_a_free_subject_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one; the web run of
/// `it_elects_in_the_layer_named_with_a_free_subject_on_a_volatile_branch`
/// pins the scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_in_the_layer_named_with_a_free_subject_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
