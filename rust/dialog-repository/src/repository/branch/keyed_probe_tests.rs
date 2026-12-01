//! A rule that probes one entry of a keyed collection, its entity and
//! its value both bound, reads the same wherever the collection's facts
//! are held.
//!
//! A notebook holds its blocks as a sequence (`doc.block/<position>`),
//! and a pin names a block and its notebook. A rule finds the position
//! the pinned block sits at:
//!
//! ```text
//! doc.slot { this: ?this, key: ?key }
//!   when doc.pin { block: ?this, notebook: ?nb }
//!        { this: ?nb, block: { ?key: ?this } }
//! ```
//!
//! The second premise is read with `?nb` and `?this` bound: an exact
//! entity, an exact value and the attribute only as the domain's prefix.
//! The range of that read holds the notebook's other entries too; a scan
//! of a tree checks each entry against the selector, and an in-memory
//! store (the session overlay, a transaction's staged writes) must too,
//! or the other entries reach the query with a value that contradicts
//! the bound one. Another notebook holds the pinned block as well, so a
//! read by the value finds that notebook's entry in its range too.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Branch;
use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::attribute::expression::DynamicAttributeExpression;
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptConclusion, ConceptDescriptor, ConceptQuery, Parameters, Term};
use serde_json::{Value as Json, json};

/// Blocks in the notebook.
const BLOCKS: usize = 8;

/// The block the pin names.
const PINNED: usize = 3;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn slot() -> Json {
    json!({ "with": { "key": { "the": "doc.slot/key", "as": "text:", "cardinality": "many" } } })
}

fn block(at: usize) -> Result<Entity> {
    Ok(format!("block:{at}").parse()?)
}

/// Where the collection and the pin are written.
#[derive(Debug, Clone, Copy)]
enum Held {
    /// Committed to the branch's tree.
    Committed,
    /// Asserted into the branch's session overlay.
    Overlay,
    /// Staged in a transaction the query reads through.
    Staged,
}

/// A fact of the module docs.
type Statement = DynamicAttributeExpression<dialog_query::Relation, Entity, Entity>;

fn facts() -> Result<Vec<Statement>> {
    let notebook: Entity = "notebook:0".parse()?;
    let pin: Entity = "pin:0".parse()?;
    let mut facts = Vec::new();
    for at in 0..BLOCKS {
        let member: dialog_corpus::Relation = format!("doc.block/N{at:05}").parse()?;
        facts.push(
            dialog_query::Relation::from(member)
                .of(notebook.clone())
                .is(block(at)?),
        );
    }
    // Another notebook holds the pinned block too, at a key of its own:
    // a read of the pin's notebook must not answer it.
    let other: Entity = "notebook:1".parse()?;
    let member: dialog_corpus::Relation = "doc.block/N00099".parse()?;
    facts.push(
        dialog_query::Relation::from(member)
            .of(other)
            .is(block(PINNED)?),
    );
    facts.push(
        dialog_query::the!("doc.pin/block")
            .of(pin.clone())
            .is(block(PINNED)?),
    );
    facts.push(dialog_query::the!("doc.pin/notebook").of(pin).is(notebook));
    Ok(facts)
}

/// The keys `doc.slot` answers with the facts held as `held`.
async fn answers<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    held: Held,
) -> Result<Vec<String>> {
    let repository = test_repo(session, peer).await;
    let branch: Branch = repository.branch("main").open().perform(session).await?;
    let rule = serde_json::from_value::<DeductiveRuleDescriptor>(json!({
        "deduce": slot(),
        "when": [
            {
                "assert": { "with": {
                    "block": { "the": "doc.pin/block", "as": "entity:" },
                    "notebook": { "the": "doc.pin/notebook", "as": "entity:" }
                } },
                "where": { "block": var("this"), "notebook": var("nb") }
            },
            {
                "assert": { "with": { "block": {
                    "the": { "domain": "doc.block", "keyed": "sequence" },
                    "cardinality": "many",
                    "as": "entity:"
                } } },
                "where": { "this": var("nb"), "block": { "the": var("key"), "is": var("this") } }
            }
        ]
    }))?
    .compile()?;
    branch
        .transaction()
        .assert(rule)
        .commit()
        .publish()
        .perform(session)
        .await?;

    let descriptor: ConceptDescriptor = serde_json::from_value(slot())?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("key".to_string(), Term::<Any>::var("key"));
    let query = ConceptQuery {
        terms,
        predicate: descriptor,
    };

    match held {
        Held::Committed => {
            let mut transaction = branch.transaction();
            for fact in facts()? {
                transaction = transaction.assert(fact);
            }
            transaction.commit().publish().perform(session).await?;
        }
        Held::Overlay => {
            for fact in facts()? {
                branch.overlay().assert(fact)?;
            }
        }
        Held::Staged => {
            let mut transaction = branch.transaction();
            for fact in facts()? {
                transaction = transaction.assert(fact);
            }
            let answers = transaction
                .query()
                .select(query)
                .perform(session)
                .try_vec()
                .await?;
            return keys(&answers);
        }
    }
    let mut subscription = branch.subscribe(query);
    subscription.poll(session).await?;
    keys(subscription.results())
}

/// The `key` of each answer.
fn keys(answers: &[ConceptConclusion]) -> Result<Vec<String>> {
    Ok(answers
        .iter()
        .map(|answer| answer.get::<String>("key"))
        .collect::<Result<_, _>>()?)
}

async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for held in [Held::Committed, Held::Overlay, Held::Staged] {
        let answered = answers(session, peer, held).await;
        assert!(
            matches!(&answered, Ok(keys) if keys == &[format!("N{PINNED:05}")]),
            "the pinned block sits at its one position in the pin's notebook, the \
             facts {held:?}: {answered:?}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_probes_a_keyed_entry_wherever_the_collection_is_held_on_a_volatile_branch() -> Result<()>
{
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_probes_a_keyed_entry_wherever_the_collection_is_held_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_probes_a_keyed_entry_wherever_the_collection_is_held_on_a_filesystem_branch()
-> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
