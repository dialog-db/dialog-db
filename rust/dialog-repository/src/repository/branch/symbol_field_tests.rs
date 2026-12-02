//! What a field declared `symbol:` reads and writes when its attribute
//! also holds text an untyped write stored, as a replica written by the
//! release before could hold it: `"admin"` beside the symbol `admin`.
//!
//! A typed write never conforms its value: it refuses text in a symbol
//! field. A typed read answers values of its type only. Conforming a
//! read's constant to the field's type (text that is a symbol becomes
//! the symbol) changes which symbol rows it finds, never which text rows:
//! no text row is an answer to a read of a symbol field, before or after.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::concept::descriptor::{Builder, ConceptDescriptor};
use dialog_query::concept::query::ConceptQuery;
use dialog_query::query::Output as _;
use dialog_query::types::Any;
use dialog_query::{AttributeStatement, Parameters, Term, TypeError, the};

use crate::Branch;
use crate::helpers::test_repo;

fn kinds() -> Result<ConceptDescriptor> {
    Ok(serde_json::from_value(serde_json::json!({
        "with": { "kind": { "the": "x/kind", "as": "symbol:", "cardinality": "many" } }
    }))?)
}

/// The rows a read of the `symbol:` field answers, `kind` given or a
/// variable, each as its entity and value.
async fn read<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    kind: Term<Any>,
) -> Result<Vec<(Entity, Value)>> {
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.insert("kind".into(), kind.clone());
    let rows = branch
        .query()
        .select(ConceptQuery {
            predicate: kinds()?,
            terms,
        })
        .perform(session)
        .try_vec()
        .await?;
    let mut read: Vec<(Entity, Value)> = rows
        .iter()
        .map(|row| {
            let value = match &kind {
                Term::Constant(value) => value.clone(),
                _ => row
                    .source()
                    .value_of("kind")
                    .cloned()
                    .expect("the kind is bound"),
            };
            (row.entity().clone(), value)
        })
        .collect();
    read.sort_by_key(|(entity, _)| entity.to_string());
    Ok(read)
}

async fn reads_and_writes_beside_text<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let text: Entity = "item:text".parse()?;
    let symbol: Entity = "item:symbol".parse()?;
    let admin: dialog_corpus::Symbol = "admin".parse()?;
    branch
        .transaction()
        .assert(AttributeStatement {
            the: the!("x/kind"),
            of: text.clone(),
            is: Value::String("admin".into()),
            cause: None,
            cardinality: None,
        })
        .assert(AttributeStatement {
            the: the!("x/kind"),
            of: symbol.clone(),
            is: Value::Symbol(admin.clone()),
            cause: None,
            cardinality: None,
        })
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;

    assert_eq!(
        read(&branch, session, Term::var("kind")).await?,
        vec![(symbol.clone(), Value::Symbol(admin.clone()))],
        "a read of the symbol field answers the symbol, not the text"
    );
    let found: Vec<Entity> = read(&branch, session, Term::constant("admin".to_string()))
        .await?
        .into_iter()
        .map(|(entity, _)| entity)
        .collect();
    assert_eq!(
        found,
        vec![symbol.clone()],
        "the text constant is the symbol `admin`, and finds the symbol only"
    );

    let descriptor = kinds()?;
    let refused = Builder::new(&descriptor)
        .with("kind", "admin".to_string())
        .build();
    assert!(
        matches!(&refused, Err(TypeError::TypeMismatch { binding, .. }) if binding == "kind"),
        "a typed write refuses text in a symbol field: {refused:?}"
    );
    Ok(())
}

/// On the volatile provider.
#[dialog_common::test]
async fn it_reads_and_writes_a_symbol_field_beside_text_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    reads_and_writes_beside_text(&session, &peer).await
}

/// On the filesystem provider. Native only: in the browser a branch is
/// kept in IndexedDB and OPFS, and the web run of
/// `it_reads_and_writes_a_symbol_field_beside_text_on_a_volatile_branch`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_and_writes_a_symbol_field_beside_text_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    reads_and_writes_beside_text(&session, &peer).await
}
