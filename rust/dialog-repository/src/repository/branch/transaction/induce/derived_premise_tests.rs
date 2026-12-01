//! What a commit reads when an inductive rule has a premise a recursive
//! deductive rule derives.
//!
//! A notebook holds its blocks as a linked list: `doc.notebook/first`
//! names the first block, `doc.block/next` each next one. A recursive
//! deductive rule derives `doc.reach/root`, the notebook each block is
//! reached from. An inductive rule inserts a block after another one
//! when an `insert` command, a transient concept, names both:
//!
//! ```text
//! assert! doc.block { this: ?this, next: ?next }
//!   when insert { after: ?this, block: ?next }
//!        reach { this: ?this, root: ?root }
//! ```
//!
//! A commit that writes `doc.block/next` (a move, or the rule's own
//! write in the second round of an insert) changes `doc.reach/root`
//! derivedly, so the rule is a candidate of that round. The command has
//! no row in such a round: commands are rows of the round they are
//! dispatched in only. The rule cannot conclude anything, and what the
//! round reads should not grow with the notebook.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::oracle;
use crate::helpers::test_repo;
use crate::rules::Transient;
use crate::{Branch, Repository};
use anyhow::Result;
use dialog_corpus::{Selector, Value};
use dialog_credentials::Credential;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{ConceptDescriptor, DeductiveRule, InductiveRule};
use futures_util::{StreamExt as _, TryStreamExt as _};
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn reach() -> Json {
    json!({
        "with": {
            "root": { "the": "doc.reach/root", "as": "entity:" }
        }
    })
}

fn insert() -> Json {
    json!({
        "with": {
            "after": { "the": "cmd.insert/after", "as": "entity:" },
            "block": { "the": "cmd.insert/block", "as": "entity:" }
        }
    })
}

/// `reach { this: ?first, root: ?root }` when the notebook `?root`
/// names `?first` first.
fn reach_first() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": reach(),
        "when": [{
            "assert": { "with": { "first": { "the": "doc.notebook/first", "as": "entity:" } } },
            "where": { "this": var("root"), "first": var("this") }
        }]
    }))?)
}

/// `reach { this: ?this, root: ?root }` when a reached block names
/// `?this` next.
fn reach_next() -> Result<DeductiveRule> {
    Ok(serde_json::from_value(json!({
        "deduce": reach(),
        "when": [
            { "assert": reach(), "where": { "this": var("prev"), "root": var("root") } },
            {
                "assert": { "with": { "next": { "the": "doc.block/next", "as": "entity:" } } },
                "where": { "this": var("prev"), "next": var("this") }
            }
        ]
    }))?)
}

/// The insert rule of the module docs.
fn insert_after() -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": {
            "with": { "next": { "the": "doc.block/next", "as": "entity:" } }
        },
        "when": [
            { "assert": insert(), "where": { "after": var("this"), "block": var("next") } },
            { "assert": reach(), "where": { "this": var("this"), "root": var("root") } }
        ]
    }))?)
}

fn transient_insert() -> Result<Transient> {
    let concept: ConceptDescriptor = serde_json::from_value(insert())?;
    Ok(Transient(concept.this()))
}

fn block(at: usize) -> Result<dialog_corpus::Entity> {
    Ok(format!("block:{at}").parse()?)
}

/// What one commit's induction did: the rule bodies it evaluated in
/// full and the rows its round views read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Cost {
    full: usize,
    rows: usize,
}

fn taken() -> Cost {
    Cost {
        full: oracle::take_full_firings(),
        rows: oracle::take_rows_read(),
    }
}

/// A notebook of `size` blocks with the rules installed, and the cost
/// of a move commit and of an insert commit on it.
async fn costs<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    size: usize,
) -> Result<(Cost, Cost)> {
    let repository: Repository<Credential> = test_repo(session, peer).await;
    let branch: Branch = repository.branch("main").open().perform(session).await?;
    let notebook: dialog_corpus::Entity = "notebook:1".parse()?;

    let mut transaction = branch
        .transaction()
        .assert(reach_first()?)
        .assert(reach_next()?)
        .assert(insert_after()?)
        .assert(transient_insert()?)
        .assert(
            dialog_query::the!("doc.notebook/first")
                .of(notebook.clone())
                .is(block(0)?),
        );
    for at in 1..size {
        transaction = transaction.assert(
            dialog_query::the!("doc.block/next")
                .of(block(at - 1)?)
                .is(block(at)?),
        );
    }
    transaction.commit().publish().perform(session).await?;
    branch.refresh(session).await?;
    taken();

    // A move: the last block gets a next one, written as a plain fact.
    branch
        .transaction()
        .assert(
            dialog_query::the!("doc.block/next")
                .of(block(size - 1)?)
                .is(block(size)?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let moved = taken();

    // An insert: the command names the block to insert after.
    let command: dialog_corpus::Entity = "cmd:1".parse()?;
    branch
        .transaction()
        .dispatch(
            dialog_query::the!("cmd.insert/after")
                .of(command.clone())
                .is(block(size)?),
        )
        .dispatch(
            dialog_query::the!("cmd.insert/block")
                .of(command)
                .is(block(size + 1)?),
        )
        .commit()
        .publish()
        .perform(session)
        .await?;
    branch.refresh(session).await?;
    let inserted = taken();

    let selector = Selector::new()
        .the("doc.block/next".parse()?)
        .of(block(size)?);
    let next: Vec<_> = branch
        .claims()
        .select(selector)
        .perform(session)
        .await?
        .map(|item| item.and_then(|view| view.to_owned()))
        .try_collect()
        .await?;
    let next: Vec<_> = next.into_iter().map(|fact| fact.is).collect();
    assert_eq!(
        next,
        vec![Value::Entity(block(size + 1)?)],
        "the insert links the new block after the one the command names"
    );
    Ok((moved, inserted))
}

/// The two sizes every scenario is measured at.
const SIZES: [usize; 2] = [128, 512];

async fn scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    storage: &str,
) -> Result<()> {
    let mut measured = Vec::new();
    for size in SIZES {
        let (moved, inserted) = costs(session, peer, size).await?;
        println!("{storage} size {size}: move {moved:?}, insert {inserted:?}");
        measured.push((moved, inserted));
    }
    let [(small_move, small_insert), (large_move, large_insert)] = measured[..] else {
        unreachable!("two sizes measured");
    };
    assert_eq!(
        large_move.rows, small_move.rows,
        "a move writes no command, so the insert rule cannot conclude; what the \
         commit reads must not grow with the notebook ({storage}: {small_move:?} at \
         {}, {large_move:?} at {})",
        SIZES[0], SIZES[1]
    );
    // The insert's first round evaluates the recursive relation once
    // (the fixpoint is not goal-directed); its second round, where the
    // rule's own write is the stimulus and the command is gone, must
    // add nothing that grows. So an insert grows by the relation's
    // growth once, the move's cost staying flat.
    let relation_growth = 2 * (SIZES[1] - SIZES[0]);
    assert!(
        large_insert.rows - small_insert.rows <= relation_growth,
        "an insert evaluates the recursive relation at most once ({storage}: \
         {small_insert:?} at {}, {large_insert:?} at {})",
        SIZES[0],
        SIZES[1]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_no_more_for_a_move_in_a_larger_notebook_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer, "volatile").await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_no_more_for_a_move_in_a_larger_notebook_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_no_more_for_a_move_in_a_larger_notebook_on_a_filesystem_branch() -> Result<()> {
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer, "filesystem").await
}
