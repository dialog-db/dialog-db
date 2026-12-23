//! A single-valued write replaces what a reader of the written value's
//! type reads, and nothing else, in every layer alike: a number written
//! through one claim of a relation leaves the text written through
//! another. The primary, a durable layer, the stack's session, a session
//! layer and a branch's overlay all answer what the primary does.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, Cardinality as Read, Premise, Proposition, Term};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{LayerDeclaration, LayerType, Stack};

/// The layers beside the primary, which answer as it does.
const LAYERS: [&str; 3] = ["memory:notes", "session:", "session:state"];

/// The types the cell is read as, each a claim of the one relation.
const TYPES: [&str; 4] = ["text", "integer", "float", "entity"];

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

fn text(text: &str) -> Value {
    Value::String(text.into())
}

/// One write of the cell: a value under cardinality one, or a retraction.
#[derive(Clone, Debug)]
enum Write {
    Put(Value),
    Take(Value),
}
use Write::{Put, Take};

/// The programs, each a run of writes of the one cell, and what the text,
/// integer, float and entity claims of it then read.
fn programs() -> Vec<(Vec<Write>, [Vec<Value>; 4])> {
    let int = |number: i64| Value::SignedInt(number.into());
    let case = |name: &str| Value::Entity(entity(name));
    let none = Vec::new;
    vec![
        // A text and a number, in both orders, and the second taken back.
        (
            vec![Put(text("v")), Put(int(-7))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![Value::Float(-7.0)],
                none(),
            ],
        ),
        (
            vec![Put(int(-7)), Put(text("v"))],
            [
                vec![text("v")],
                vec![int(-7)],
                vec![Value::Float(-7.0)],
                none(),
            ],
        ),
        (
            vec![Put(text("v")), Put(int(-7)), Take(int(-7))],
            [vec![text("v")], none(), none(), none()],
        ),
        (
            vec![Put(int(-7)), Put(text("v")), Take(text("v"))],
            [none(), vec![int(-7)], vec![Value::Float(-7.0)], none()],
        ),
        // Each still replaces the value of its own type.
        (
            vec![Put(text("v")), Put(int(-7)), Put(text("w")), Put(int(-8))],
            [
                vec![text("w")],
                vec![int(-8)],
                vec![Value::Float(-8.0)],
                none(),
            ],
        ),
        // A case of a listing beside a text, and a case replacing another.
        (
            vec![Put(text("v")), Put(case("case:a")), Put(case("case:b"))],
            [vec![text("v")], none(), none(), vec![case("case:b")]],
        ),
        // Numbers are one kind, whichever claim writes them: one replaces
        // another, unless the cell reads as the written one already.
        (
            vec![Put(Value::Float(-4.5)), Put(int(-7))],
            [none(), vec![int(-7)], vec![Value::Float(-7.0)], none()],
        ),
        (
            vec![Put(Value::Float(-4.5)), Put(int(-5))],
            [none(), vec![int(-5)], vec![Value::Float(-4.5)], none()],
        ),
    ]
}

/// The cell read as `kind` in `layer`, or in every layer of a branch.
fn read(kind: &str, layer: Option<&str>) -> Result<PremiseQuery> {
    let value: Term<Any> = match kind {
        "text" => Term::<Any>::from(&Term::<String>::var("value")),
        "integer" => Term::<Any>::from(&Term::<i64>::var("value")),
        "float" => Term::<Any>::from(&Term::<f64>::var("value")),
        _ => Term::<Any>::from(&Term::<Entity>::var("value")),
    };
    let mut query = AttributeQuery::new(
        Term::<Relation>::from(Relation::from("p/x".parse::<dialog_corpus::Relation>()?)),
        Term::from(entity("t:0")),
        value,
        Term::blank(),
        Some(Read::One),
    );
    if let Some(layer) = layer {
        query = query.with_layer(Term::Constant(Value::Entity(entity(layer))));
    }
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::from(query))],
        ["value"],
    )?)
}

fn values(rows: &[PremiseRow]) -> Vec<Value> {
    rows.iter()
        .filter_map(|row| row.get("value").cloned())
        .collect()
}

/// `write` of the cell in `layer`, added to `changes`.
fn put(changes: &mut Changes, write: &Write, layer: &str) -> Result<()> {
    let the = "p/x".parse()?;
    let of = entity("t:0");
    match (write.clone(), layer) {
        (Put(value), "memory:") => changes.associate(the, of, value, Cardinality::One),
        (Take(value), "memory:") => changes.dissociate(the, of, value),
        (Put(value), _) => {
            changes.associate_in(entity(layer), the, of, value, Cardinality::One);
        }
        (Take(value), _) => changes.dissociate_in(entity(layer), the, of, value),
    }
    Ok(())
}

/// A stack on a fresh repository whose primary declares `memory:notes`.
async fn stack<S: PeerSpace>((session, peer): &(Peer<S, Session>, Peer<S>)) -> Result<Stack> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(
            entity("memory:notes"),
            LayerType::Branch,
        ))
        .commit()
        .publish()
        .perform(session)
        .await?;
    Ok(branch.stack().perform(session).await?)
}

/// Every program in every layer, its writes one by one and in one
/// transaction: each claim reads what it reads in the primary, asked anew
/// and kept live.
async fn writes_alike<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (program, expected) in programs() {
        for layer in ["memory:"].iter().chain(&LAYERS) {
            for together in [false, true] {
                // One transaction holds the last of its own numbers for a
                // cell, whatever the ones before it read as.
                if together && matches!(program[0], Put(Value::Float(_))) {
                    continue;
                }
                let stack = stack(peers).await?;
                let mut readers = Vec::new();
                for kind in TYPES {
                    readers.push(stack.subscribe(read(kind, Some(layer))?));
                }
                stack.settle(env).await?;
                let mut batches = vec![Changes::new()];
                for write in &program {
                    put(batches.last_mut().expect("a batch"), write, layer)?;
                    if !together {
                        batches.push(Changes::new());
                    }
                }
                let mut live: Vec<Vec<Value>> = vec![Vec::new(); TYPES.len()];
                for batch in batches {
                    stack.assert(batch).perform(env).await?;
                    stack.settle(env).await?;
                    for (held, reader) in live.iter_mut().zip(&mut readers) {
                        for delta in reader.poll() {
                            for gone in values(&delta.retracted) {
                                held.retain(|value| *value != gone);
                            }
                            held.extend(values(&delta.asserted));
                        }
                    }
                }
                for (at, kind) in TYPES.iter().enumerate() {
                    let said = format!("{program:?} in {layer} as {kind}, together: {together}");
                    let rows: Vec<PremiseRow> = stack
                        .query()
                        .select(read(kind, Some(layer))?)
                        .perform(env)
                        .try_vec()
                        .await?;
                    assert_eq!(values(&rows), expected[at], "asked anew: {said}");
                    assert_eq!(live[at], expected[at], "live: {said}");
                }
            }
        }
    }
    Ok(())
}

/// The same programs written into a branch's overlay.
async fn overlays_alike<S: PeerSpace>(peers: &(Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    for (program, expected) in programs() {
        let repo = test_repo(env, &peers.1).await;
        let branch = repo.branch("main").open().perform(env).await?;
        for write in &program {
            let mut changes = Changes::new();
            put(&mut changes, write, "memory:")?;
            branch.overlay().apply(changes)?;
        }
        for (at, kind) in TYPES.iter().enumerate() {
            let rows: Vec<PremiseRow> = branch
                .query()
                .select(read(kind, None)?)
                .perform(env)
                .try_vec()
                .await?;
            assert_eq!(values(&rows), expected[at], "{program:?} as {kind}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_in_every_layer() -> Result<()> {
    writes_alike(&test_session_with_peer().await).await
}

#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_in_an_overlay() -> Result<()> {
    overlays_alike(&test_session_with_peer().await).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// the two tests above run the same programs on the volatile provider.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_replaces_a_value_of_the_written_type_alone_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    writes_alike(&peers).await?;
    overlays_alike(&peers).await
}
