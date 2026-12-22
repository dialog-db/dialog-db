//! A read whose `in` is a variable nothing binds answers for each layer
//! what the read naming that layer answers: a many-valued one a row a
//! claim and layer, a single-valued one a row a layer. Which layer was
//! written first, and which claims another layer holds, changes none of
//! it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Changes, Entity, Statement as _, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::{Output as _, PremiseQuery, PremiseRow};
use dialog_query::types::Any;
use dialog_query::{AttributeQuery, Cardinality, Premise, Proposition, Term};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{LayerDeclaration, LayerType, Stack, memory_layer};

fn entity(text: &str) -> Entity {
    text.parse().expect("an entity")
}

/// The layers the tests write into, the primary first.
fn layers() -> Vec<Entity> {
    vec![
        memory_layer(),
        entity("memory:notes"),
        entity("session:a"),
        entity("session:b"),
    ]
}

/// `doc/tag` of `doc:1`, with the value and the layer variables, read as
/// `cardinality`, in `layer`: a constant one binds no variable to select.
fn tags(cardinality: Cardinality, layer: Term<Entity>) -> Result<PremiseQuery> {
    let read = AttributeQuery::new(
        Term::<Relation>::from(Relation::from(
            "doc/tag".parse::<dialog_corpus::Relation>()?,
        )),
        Term::from(entity("doc:1")),
        Term::<Any>::from(&Term::<String>::var("tag")),
        Term::blank(),
        Some(cardinality),
    )
    .with_layer(layer.clone());
    let selected: &[&str] = match layer {
        Term::Constant(_) => &["tag"],
        _ => &["tag", "layer"],
    };
    Ok(PremiseQuery::new(
        vec![Premise::Assert(Proposition::from(read))],
        selected.iter().copied(),
    )?)
}

/// `rows`, each as `tag/layer`, sorted. A row of a read naming its layer
/// binds no variable for it, and is given `layer`.
fn spelled(rows: &[PremiseRow], layer: Option<&Entity>) -> Vec<String> {
    let mut rows: Vec<String> = rows
        .iter()
        .map(|row| {
            let tag = match row.get("tag") {
                Some(Value::String(tag)) => tag.clone(),
                other => format!("{other:?}"),
            };
            let layer = match (layer, row.get("layer")) {
                (Some(layer), _) => layer.to_string(),
                (None, Some(Value::Entity(layer))) => layer.to_string(),
                (None, other) => format!("{other:?}"),
            };
            format!("{tag}/{layer}")
        })
        .collect();
    rows.sort();
    rows
}

/// What the read binding each row's layer answers.
async fn free<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    cardinality: Cardinality,
) -> Result<Vec<String>> {
    let query = tags(cardinality, Term::var("layer"))?;
    let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
    Ok(spelled(&rows, None))
}

/// What a read naming each layer in turn answers, together.
async fn named<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    cardinality: Cardinality,
) -> Result<Vec<String>> {
    let mut answers = Vec::new();
    for layer in layers() {
        let query = tags(cardinality, Term::Constant(Value::Entity(layer.clone())))?;
        let rows: Vec<PremiseRow> = stack.query().select(query).perform(env).try_vec().await?;
        answers.extend(spelled(&rows, Some(&layer)));
    }
    answers.sort();
    Ok(answers)
}

/// `doc/tag` of `doc:1` as `tag`, asserted into `layer` or retracted from
/// it.
fn tagged(tag: &str, layer: &str, asserted: bool) -> Changes {
    let mut changes = Changes::new();
    let row = dialog_query::the!("doc/tag")
        .of(entity("doc:1"))
        .is(tag.to_string())
        .at(entity(layer));
    if asserted {
        row.assert(&mut changes);
    } else {
        row.retract(&mut changes);
    }
    changes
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

/// A claim held by several layers is a row of each, whichever layer was
/// written first, and a subscription is told of each row as it comes and
/// goes: taken out of one layer, the row of the other stands.
async fn a_row_a_claim_and_layer<S: PeerSpace>(
    peers: [(Peer<S, Session>, Peer<S>); 2],
) -> Result<()> {
    let writes = [
        ("w", "memory:"),
        ("x", "session:a"),
        ("y", "session:a"),
        ("y", "session:b"),
        ("z", "session:b"),
        ("y", "memory:notes"),
        ("w", "memory:notes"),
    ];
    let mut expected: Vec<String> = writes
        .iter()
        .map(|(tag, layer)| format!("{tag}/{layer}"))
        .collect();
    expected.sort();
    for (turn, peers) in peers.iter().enumerate() {
        let env = &peers.0;
        let stack = stack(peers).await?;
        let mut order = writes.to_vec();
        if turn == 1 {
            order.reverse();
        }
        for (tag, layer) in order {
            stack.assert(tagged(tag, layer, true)).perform(env).await?;
        }
        assert_eq!(free(&stack, env, Cardinality::Many).await?, expected);
        assert_eq!(named(&stack, env, Cardinality::Many).await?, expected);

        let mut reader = stack.subscribe(tags(Cardinality::Many, Term::var("layer"))?);
        stack.settle(env).await?;
        let first = reader.poll();
        assert_eq!(first.len(), 1);
        assert_eq!(spelled(&first[0].asserted, None), expected);
        for asserted in [false, true] {
            for layer in ["session:a", "memory:notes", "session:b"] {
                stack
                    .assert(tagged("y", layer, asserted))
                    .perform(env)
                    .await?;
                stack.settle(env).await?;
                let deltas = reader.poll();
                assert_eq!(deltas.len(), 1, "{asserted} {layer}");
                let row = vec![format!("y/{layer}")];
                let (came, went) = match asserted {
                    true => (row, Vec::new()),
                    false => (Vec::new(), row),
                };
                assert_eq!(spelled(&deltas[0].asserted, None), came, "{layer}");
                assert_eq!(spelled(&deltas[0].retracted, None), went, "{layer}");
            }
        }
        assert_eq!(free(&stack, env, Cardinality::Many).await?, expected);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_claim_in_every_layer_holding_it() -> Result<()> {
    a_row_a_claim_and_layer([
        test_session_with_peer().await,
        test_session_with_peer().await,
    ])
    .await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_claim_in_every_layer_holding_it_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    a_row_a_claim_and_layer([
        filesystem_session_with_peer(&root.path().join("one")).await?,
        filesystem_session_with_peer(&root.path().join("two")).await?,
    ])
    .await
}

/// A single-valued read elects one claim in each layer. The primary holds
/// two claims of the cell, as a pull of a peer's concurrent write leaves
/// it, and another layer a value between them: the primary answers its
/// newest alone, and a value two layers hold is a row of each.
async fn a_row_a_layer<S: PeerSpace>(peers: (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let env = &peers.0;
    let stack = stack(&peers).await?;
    for tag in ["c", "a"] {
        let mut arriving = Changes::new();
        arriving.associate(
            "doc/tag".parse()?,
            entity("doc:1"),
            Value::String(tag.into()),
            dialog_corpus::Cardinality::Many,
        );
        arrive(stack.primary(), env, arriving).await?;
    }
    for (tag, layer) in [("b", "session:a"), ("b", "session:b")] {
        stack.assert(tagged(tag, layer, true)).perform(env).await?;
    }
    let expected = vec!["a/memory:", "b/session:a", "b/session:b"];
    assert_eq!(named(&stack, env, Cardinality::One).await?, expected);
    assert_eq!(free(&stack, env, Cardinality::One).await?, expected);
    Ok(())
}

#[dialog_common::test]
async fn it_elects_one_claim_in_each_layer() -> Result<()> {
    a_row_a_layer(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_elects_one_claim_in_each_layer_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    a_row_a_layer(filesystem_session_with_peer(root.path()).await?).await
}
