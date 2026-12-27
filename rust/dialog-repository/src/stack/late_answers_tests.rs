//! A write through a stack is answered after a write another caller made
//! of the same stack on top of it: the stack stands where the later one
//! left it, and a read of it finds both (dialog-db/dialog-db#1387). Run on
//! the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Statement, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::Relation;
use dialog_query::query::Output as _;
use dialog_query::{AttributeQuery, Term, the};

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::placement::revision_entity;
use crate::repository::answers_tests::Late;
use crate::{LayerDeclaration, LayerType, Stack, memory_layer, session_layer};

/// `doc/note` of `doc` in the durable layer, and in the primary.
fn note(doc: &str) -> Result<(impl Statement, impl Statement)> {
    let of: Entity = doc.parse()?;
    let note = the!("doc/note").of(of.clone()).is(doc.to_string());
    Ok((note.clone().at("memory:notes".parse::<Entity>()?), note))
}

/// The values of `the`, of `of` or any entity, in `layer`, sorted.
async fn values<S: PeerSpace>(
    stack: &Stack,
    env: &Peer<S, Session>,
    the: &str,
    of: Option<Entity>,
    layer: Entity,
) -> Result<Vec<String>> {
    let the = Relation::from(the.parse::<dialog_corpus::Relation>()?);
    let of = of.map_or_else(|| Term::var("of"), Term::from);
    let query = AttributeQuery::new(
        Term::from(the),
        of,
        Term::var("is"),
        Term::blank(),
        Some(dialog_query::Cardinality::Many),
    )
    .with_layer(Term::Constant(Value::Entity(layer)));
    let claims = stack.query().select(query).perform(env).try_vec().await?;
    let mut values: Vec<String> = claims
        .into_iter()
        .map(|claim| match claim.is {
            Value::String(text) => text,
            Value::Entity(entity) => entity.to_string(),
            other => format!("{other:?}"),
        })
        .collect();
    values.sort();
    Ok(values)
}

async fn answered_last<S: PeerSpace>((session, peer): (Peer<S, Session>, Peer<S>)) -> Result<()> {
    let repo = test_repo(&session, &peer).await;
    let branch = repo.branch("main").open().perform(&session).await?;
    let notes: Entity = "memory:notes".parse()?;
    branch
        .transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(&session)
        .await?;
    branch.refresh(&session).await?;
    let stack = branch.stack().perform(&session).await?;

    let late = Late::of(session.clone(), "revision");
    let (noted, held) = note("doc:first")?;
    let mut first = Box::pin(stack.assert(noted).assert(held).perform(&late));
    late.published(&mut first).await;

    let (noted, held) = note("doc:second")?;
    stack.assert(noted).assert(held).perform(&session).await?;
    let head = stack.primary().revision().expect("a head");
    let pointed = stack.pointed(&notes);

    for request in late.waiting() {
        late.answer(request);
    }
    first.await?;

    assert_eq!(stack.primary().revision().as_ref(), Some(&head));
    assert_eq!(stack.pointed(&notes), pointed, "the layer stands");
    let both = vec!["doc:first".to_string(), "doc:second".to_string()];
    for layer in [notes, memory_layer()] {
        let read = values(&stack, &session, "doc/note", None, layer.clone()).await?;
        assert_eq!(read, both, "{layer} holds what both wrote");
    }
    let primary = stack.branch_of(&memory_layer()).expect("the primary");
    let recorded = values(
        &stack,
        &session,
        "dialog.branch/revision",
        Some(primary.clone()),
        session_layer(),
    )
    .await?;
    let Value::Entity(head) = revision_entity(&head) else {
        anyhow::bail!("a revision is named by an entity");
    };
    assert_eq!(
        recorded,
        vec![head.to_string()],
        "the stack records the head it stands at"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_write_answered_before_the_one_it_builds_on() -> Result<()> {
    answered_last(test_session_with_peer().await).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_write_answered_before_the_one_it_builds_on_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    answered_last(filesystem_session_with_peer(root.path()).await?).await
}
