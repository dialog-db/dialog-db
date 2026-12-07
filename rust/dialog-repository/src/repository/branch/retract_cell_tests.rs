//! A retraction whose value is a blank retracts whatever its cell holds:
//! every claim of the relation about the entity the match names, and
//! nothing else. A cell holding nothing is retracted by doing nothing,
//! and the match's other writes are made. The rule holds no read of the
//! cell: its stored body is the one premise and the two writes it was
//! written with. Run on the volatile and the filesystem providers.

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

const CLEAR: &str = "probe.clear/target";
const TAG: &str = "probe/tag";
const NAME: &str = "probe/name";
const CLEARED: &str = "probe/cleared";

fn variable(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

/// On a command naming an entity: retract every tag it holds, and say
/// it was cleared.
fn clear() -> Result<InductiveRule> {
    let descriptor: InduceDescriptor = serde_json::from_value(json!({
        "when": [{
            "assert": { "with": { "target": { "the": CLEAR, "as": "entity:", "in": "control:" } } },
            "where": { "this": { "?": {} }, "target": variable("x") }
        }],
        "induce": {
            "retract": [{
                "attribute": { "the": TAG, "as": "text:", "cardinality": "many" },
                "of": variable("x"),
                "is": { "?": {} }
            }],
            "assert": [{
                "attribute": { "the": CLEARED, "as": "boolean:", "cardinality": "many" },
                "of": variable("x"),
                "is": true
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
    the: &str,
    of: &Entity,
) -> Result<Vec<Value>> {
    let facts: Vec<Fact> = branch
        .claims()
        .select(Selector::new().the(the.parse()?).of(of.clone()))
        .to_owned()
        .perform(session)
        .await?
        .try_collect()
        .await?;
    let mut values: Vec<Value> = facts.into_iter().map(|fact| fact.is).collect();
    values.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    Ok(values)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    let rule = clear()?;
    assert_eq!(
        rule.descriptor().induce.when.len(),
        1,
        "the rule reads nothing it was not written with"
    );
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let tagged = Entity::new()?;
    let bare = Entity::new()?;
    let other = Entity::new()?;
    let text = |value: &str| Value::String(value.into());
    branch
        .transaction()
        .assert(&rule)
        .assert(claim(TAG, &tagged, text("red")))
        .assert(claim(TAG, &tagged, text("blue")))
        .assert(claim(NAME, &tagged, text("kept")))
        .assert(claim(TAG, &other, text("green")))
        .assert(claim(NAME, &bare, text("bare")))
        .commit()
        .publish()
        .perform(session)
        .await?;

    for target in [&tagged, &bare] {
        let this = Entity::new()?;
        branch
            .transaction()
            .dispatch(claim(CLEAR, &this, Value::Entity(target.clone())))
            .commit()
            .publish()
            .perform(session)
            .await?;
    }

    assert_eq!(
        claims_of(&branch, session, TAG, &tagged).await?,
        Vec::<Value>::new(),
        "every value of the cell is retracted"
    );
    assert_eq!(
        claims_of(&branch, session, NAME, &tagged).await?,
        vec![text("kept")],
        "another relation of the entity is untouched"
    );
    assert_eq!(
        claims_of(&branch, session, TAG, &other).await?,
        vec![text("green")],
        "the cell of an entity no match names is untouched"
    );
    assert_eq!(
        claims_of(&branch, session, TAG, &bare).await?,
        Vec::<Value>::new(),
        "an empty cell stays empty"
    );
    assert_eq!(
        claims_of(&branch, session, NAME, &bare).await?,
        vec![text("bare")],
    );
    for target in [&tagged, &bare] {
        assert_eq!(
            claims_of(&branch, session, CLEARED, target).await?,
            vec![Value::Boolean(true)],
            "the match's other write is made, the cell empty or not"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_retracts_whatever_a_cell_holds_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_retracts_whatever_a_cell_holds_on_a_volatile_branch` pins the
/// same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_retracts_whatever_a_cell_holds_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
