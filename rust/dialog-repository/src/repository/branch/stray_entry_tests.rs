//! A rule that negates a concept whose own rule reads a keyed
//! collection twice, through two entity variables nothing else names,
//! answers whatever the negated rule's body relates.
//!
//! A notebook holds its blocks as a sequence. A block is a stray entry
//! at a key when some notebook holds it at an earlier key; a block's
//! position is the key it sits at, unless it is a stray entry there:
//!
//! ```text
//! doc.stray { this: ?this, at: ?at }
//!   when { this: ?notebook, block: { ?at: ?this } }
//!        { this: ?other, block: { ?first: ?this } }
//!        ?first < ?at
//!
//! doc.position { this: ?this, at: ?at }
//!   when { this: ?notebook, block: { ?key: ?this } }
//!        ?at == ?key
//!   unless doc.stray { this: ?this, at: ?at }
//! ```
//!
//! `?notebook` and `?other` each occur once in the stray rule, and every
//! variable of both rules is bound by a positive premise. A notebook
//! holding one block at `N1` has no stray entry, so the block's position
//! is `N1`, read by a query and read again by a commit that claims a
//! position for another block, as `doc.position/at` is of cardinality
//! one.
//!
//! The `unless` reads a derived relation with its entity and its value
//! both given. Such a read tests the value against what the relation's
//! cardinality keeps, and the value does not seed the rule's body. Until
//! [#827](https://github.com/dialog-db/dialog-db/pull/827) the body was
//! planned as if it did, so the keyed read binding `?at` could be
//! ordered after a premise needing it, and the read failed with
//! `Unbound variable "is"`, depending on which premises the planner put
//! first. The query of 0.5.0 fails this way; the scenario pins that it
//! does not come back.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Branch;
use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn stray() -> Json {
    json!({ "with": { "at": { "the": "doc.block/stray-at", "as": "text:", "pick": "all" } } })
}

fn position() -> Json {
    json!({ "with": { "at": { "the": "doc.block/at", "as": "text:" } } })
}

/// A read of a notebook's blocks: the notebook `this`, the key `key`,
/// the block `?this`.
fn blocks(this: &str, key: &str) -> Json {
    json!({
        "assert": { "with": { "block": {
            "the": { "domain": "doc.notebook", "keyed": "sequence" },
            "as": "entity:"
        } } },
        "where": { "this": var(this), "block": { "the": var(key), "is": var("this") } }
    })
}

/// The stray rule, its second read naming the notebook `other`.
fn stray_rule(other: &str) -> Json {
    json!({
        "deduce": stray(),
        "when": [
            blocks("notebook", "at"),
            blocks(other, "first"),
            { "assert": "<", "where": { "of": var("first"), "with": var("at") } }
        ]
    })
}

fn position_rule() -> Json {
    json!({
        "deduce": position(),
        "when": [
            blocks("notebook", "key"),
            { "assert": "==", "where": { "this": var("at"), "is": var("key") } }
        ],
        "unless": [
            { "assert": stray(), "where": { "this": var("this"), "at": var("at") } }
        ]
    })
}

fn block(at: usize) -> Result<Entity> {
    Ok(format!("block:{at}").parse()?)
}

/// What the two reads of `doc.position` answer, once the stray rule
/// names its second notebook `other`: the positions a query reads for
/// the first block, and whether a commit claiming a position for a
/// second block settles.
async fn positions<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    other: &str,
) -> Result<(Result<Vec<String>>, Result<()>)> {
    let repository = test_repo(session, peer).await;
    let branch: Branch = repository.branch("main").open().perform(session).await?;
    branch
        .transaction()
        .assert(serde_json::from_value::<DeductiveRuleDescriptor>(stray_rule(other))?.compile()?)
        .assert(serde_json::from_value::<DeductiveRuleDescriptor>(position_rule())?.compile()?)
        .commit()
        .publish()
        .perform(session)
        .await?;
    let notebook: Entity = "notebook:0".parse()?;
    let member: dialog_corpus::Relation = "doc.notebook/N1".parse()?;
    branch
        .transaction()
        .assert(
            dialog_query::Relation::from(member)
                .of(notebook)
                .is(block(1)?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;

    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::constant(block(1)?));
    terms.insert("at".to_string(), Term::<Any>::var("at"));
    let mut subscription = branch.subscribe(ConceptQuery {
        terms,
        predicate: serde_json::from_value::<ConceptDescriptor>(position())?,
    });
    let read = async {
        subscription.poll(session).await?;
        subscription
            .results()
            .iter()
            .map(|answer| Ok(answer.get::<String>("at")?))
            .collect::<Result<Vec<_>>>()
    }
    .await;

    let claimed = branch
        .transaction()
        .assert(
            dialog_query::the!("doc.block/at")
                .of(block(2)?)
                .is("N2".to_string()),
        )
        .commit()
        .publish()
        .perform(session)
        .await
        .map(|_| ())
        .map_err(anyhow::Error::from);
    Ok((read, claimed))
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for other in ["other", "notebook"] {
        let (read, claimed) = positions(session, peer, other).await?;
        assert!(
            matches!(&read, Ok(at) if at == &["N1".to_string()]),
            "the block sits at N1 and strays from no earlier key, the second read \
             naming ?{other}: {read:?}"
        );
        assert!(
            claimed.is_ok(),
            "a commit claiming a position settles, the second read naming ?{other}: {claimed:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_negates_a_concept_read_through_two_unrelated_entries_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_negates_a_concept_read_through_two_unrelated_entries_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_negates_a_concept_read_through_two_unrelated_entries_on_a_filesystem_branch()
-> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
