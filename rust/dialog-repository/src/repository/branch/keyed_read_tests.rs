//! An inductive rule reading a keyed collection's entries by key is
//! woken by a write of an entry, and binds the entry's key: the rule
//! reaches the collection, though the premises it runs as read a
//! relation a variable names. Run on the volatile and the filesystem
//! providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Fact, Relation as CorpusRelation, Selector, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::InduceDescriptor;
use dialog_query::{AttributeStatement, Cardinality, InductiveRule, Relation};
use futures_util::TryStreamExt as _;
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

const LISTED: &str = "probe/listed";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// On an entry of a `probe.list` dictionary: say the entry's item is
/// listed under its key.
fn listed() -> Result<InductiveRule> {
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "the": { "domain": "probe.list", "keyed": "dictionary" }, "cardinality": "many" },
            "where": { "of": variable("list"), "is": variable("item"), "key": variable("key") }
        }],
        "induce": {
            "assert": [{
                "attribute": { "the": LISTED, "as": "text:", "cardinality": "many" },
                "of": variable("item"),
                "is": variable("key")
            }]
        }
    }))?;
    Ok(descriptor.compile()?)
}

fn claim(the: &str, of: &Entity, is: Value) -> AttributeStatement {
    AttributeStatement {
        the: Relation::from(the.parse::<CorpusRelation>().expect("a relation")),
        of: of.clone(),
        is,
        cause: None,
        cardinality: Some(Cardinality::Many),
    }
}

async fn claims_of<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(LISTED.parse()?).of(of.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    Ok(facts.into_iter().map(|fact| fact.is).collect())
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(&listed()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let list = Entity::new()?;
    let milk = Entity::new()?;
    let bread = Entity::new()?;
    branch
        .transaction()
        .assert(claim("probe.list/a", &list, Value::Entity(milk.clone())))
        .assert(claim("probe.list/b", &list, Value::Entity(bread.clone())))
        .assert(claim("probe/other", &list, Value::Entity(bread.clone())))
        .commit()
        .publish()
        .perform(session)
        .await?;
    assert_eq!(
        claims_of(&branch, session, &milk).await?,
        vec![Value::String("a".into())]
    );
    assert_eq!(
        claims_of(&branch, session, &bread).await?,
        vec![Value::String("b".into())],
        "a relation of another domain is no entry"
    );
    Ok(())
}

#[dialog_common::test]
async fn it_wakes_a_rule_reading_a_collection_by_key_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_wakes_a_rule_reading_a_collection_by_key_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_wakes_a_rule_reading_a_collection_by_key_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
