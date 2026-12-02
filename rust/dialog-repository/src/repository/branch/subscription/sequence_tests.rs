//! A subscription to one entity's sequence compares a poll's rows with
//! the kept ones in comparisons that grow with the rows.
//!
//! A notebook holds its blocks as a sequence (`doc.block/<position>`),
//! read pick-all, so every row of the subscription is about the
//! notebook: the shape whose polls compared every row with every other.
//! These tests add a block at the end, insert one between two by
//! position, and remove one, and pin the cost of each poll in that
//! shape: it reports the one row, and compares a few times the rows,
//! not their square. They pin a cost, not an order: no poll is owed the
//! order the rows were kept in, and the rows of a concept give
//! fingerprints, which `Kept` compares in any order (see
//! `Kept::replace`).
//!
//! A position drops its trailing `0` digits (`N00010` is `N0001`), so
//! positions written with a fixed width collide unless each ends in
//! another digit.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::Branch;
use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::ConceptQuery;
use dialog_query::attribute::expression::DynamicAttributeExpression;
use serde_json::json;

/// The notebook every block belongs to.
fn notebook() -> Result<Entity> {
    Ok("notebook:0".parse()?)
}

fn block(at: &str) -> Result<Entity> {
    Ok(format!("block:{at}").parse()?)
}

/// A fact naming one of the notebook's blocks.
type Entry = DynamicAttributeExpression<dialog_query::Relation, Entity, Entity>;

/// The notebook's entry at `position`, naming the block of that name.
fn entry(position: &str) -> Result<Entry> {
    let member: dialog_corpus::Relation = format!("doc.block/{position}").parse()?;
    Ok(dialog_query::Relation::from(member)
        .of(notebook()?)
        .is(block(position)?))
}

/// The position of the `index`th block the notebook starts with. A
/// position drops its trailing `0` digits, so each ends in another.
fn position(index: usize) -> String {
    format!("N{index:05}V")
}

/// Every block of the notebook, with its position, read pick-all.
fn blocks() -> Result<ConceptQuery> {
    Ok(serde_json::from_value(json!({
        "assert": { "with": { "block": {
            "the": { "domain": "doc.block", "keyed": "sequence" },
            "as": "entity:",
            "pick": "all"
        } } },
        "where": {
            "this": Value::Entity(notebook()?),
            "block": { "the": { "?": { "name": "at" } }, "is": { "?": { "name": "block" } } }
        }
    }))?)
}

/// What a commit does to the notebook.
#[derive(Debug, Clone, Copy)]
enum Change {
    /// A block after the last.
    Append,
    /// A block between the middle two, by position.
    Insert,
    /// The first block's removal.
    Remove,
}

/// Seed `n` blocks, subscribe, and make each change in turn: after each
/// poll the delta is the one block changed, and the kept rows were
/// compared a few times each, not each with every other.
async fn scenario<S: PeerSpace>(session: &Peer<S, Session>, peer: &Peer<S>) -> Result<()> {
    for n in [128, 512] {
        let repository = test_repo(session, peer).await;
        let branch: Branch = repository.branch("main").open().perform(session).await?;
        let mut seed = branch.transaction();
        for index in 0..n {
            seed = seed.assert(entry(&position(index))?);
        }
        seed.commit().publish().perform(session).await?;

        let mut subscription = branch.subscribe(blocks()?);
        let initial = subscription.poll(session).await?.expect("initial");
        assert_eq!(initial.asserted.len(), n);

        let mut rows = n;
        for change in [Change::Append, Change::Insert, Change::Remove] {
            let (transaction, block, asserted) = match change {
                Change::Append => {
                    let at = position(n);
                    (branch.transaction().assert(entry(&at)?), block(&at)?, true)
                }
                Change::Insert => {
                    let at = format!("{}V", position(n / 2));
                    (branch.transaction().assert(entry(&at)?), block(&at)?, true)
                }
                Change::Remove => {
                    let at = position(0);
                    (
                        branch.transaction().retract(entry(&at)?),
                        block(&at)?,
                        false,
                    )
                }
            };
            transaction.commit().publish().perform(session).await?;
            rows = if asserted { rows + 1 } else { rows - 1 };

            let compared = subscription.kept_comparisons();
            let delta = subscription.poll(session).await?.expect("changed");
            let compared = subscription.kept_comparisons() - compared;

            let changed = if asserted {
                assert!(delta.retracted.is_empty(), "{change:?} of {n}: retracted");
                &delta.asserted
            } else {
                assert!(delta.asserted.is_empty(), "{change:?} of {n}: asserted");
                &delta.retracted
            };
            assert_eq!(changed.len(), 1, "{change:?} of {n}: one row");
            assert_eq!(
                changed[0].get::<Entity>("block")?,
                block,
                "{change:?} of {n}: the block changed"
            );
            assert_eq!(subscription.results().len(), rows, "{change:?} of {n}");
            assert!(
                compared <= 4 * (n + 1),
                "{change:?} of {n} blocks of one notebook: {compared} comparisons, more \
                 than four a row: the poll answered the rows in another order than it \
                 kept them"
            );
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_compares_one_notebooks_blocks_in_linear_time_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer).await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_compares_one_notebooks_blocks_in_linear_time_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_compares_one_notebooks_blocks_in_linear_time_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer).await
}
