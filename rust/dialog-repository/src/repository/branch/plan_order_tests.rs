//! Which premise a rule body reads first when one of them is a
//! recursive concept.
//!
//! A notebook's blocks form a linked list, and a recursive deductive
//! rule derives `doc.reach/root`, the notebook each block is reached
//! from: a concept of one attribute. A second rule joins it with
//! `pick`, a concept of four attributes that holds no row, or one:
//!
//! ```text
//! doc.picked { this: ?this, root: ?root }
//!   when pick { block: ?this, a: ?a, b: ?b, c: ?c }
//!        reach { this: ?this, root: ?root }
//! ```
//!
//! The planner orders premises by an estimate that counts attributes,
//! so it reads `reach` first, with nothing bound, and the fixpoint
//! derives the whole relation before `pick` is read. Read in the other
//! order, an empty `pick` ends the evaluation before the fixpoint runs.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use crate::helpers::test_repo;
use anyhow::Result;
use dialog_corpus::Entity;
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::types::Any;
use dialog_query::{ConceptDescriptor, ConceptQuery, DeductiveRule, Parameters, Term};
use serde_json::{Value as Json, json};

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn compile(rule: Json) -> Result<DeductiveRule> {
    Ok(serde_json::from_value::<DeductiveRuleDescriptor>(rule)?.compile()?)
}

fn reach() -> Json {
    json!({
        "with": {
            "root": { "the": "doc.reach/root", "as": "entity:" }
        }
    })
}

fn pick() -> Json {
    json!({
        "with": {
            "block": { "the": "doc.pick/block", "as": "entity:" },
            "a": { "the": "doc.pick/a", "as": "text:" },
            "b": { "the": "doc.pick/b", "as": "text:" },
            "c": { "the": "doc.pick/c", "as": "text:" }
        }
    })
}

fn picked() -> Json {
    json!({
        "with": {
            "root": { "the": "doc.picked/root", "as": "entity:", "cardinality": "many" }
        }
    })
}

fn rules() -> Result<Vec<DeductiveRule>> {
    Ok(vec![
        compile(json!({
            "deduce": reach(),
            "when": [{
                "assert": { "with": { "first": { "the": "doc.notebook/first", "as": "entity:" } } },
                "where": { "this": var("root"), "first": var("this") }
            }]
        }))?,
        compile(json!({
            "deduce": reach(),
            "when": [
                { "assert": reach(), "where": { "this": var("prev"), "root": var("root") } },
                {
                    "assert": { "with": { "next": { "the": "doc.block/next", "as": "entity:" } } },
                    "where": { "this": var("prev"), "next": var("this") }
                }
            ]
        }))?,
        compile(json!({
            "deduce": picked(),
            "when": [
                {
                    "assert": pick(),
                    "where": { "block": var("this"), "a": var("a"), "b": var("b"), "c": var("c") }
                },
                { "assert": reach(), "where": { "this": var("this"), "root": var("root") } }
            ]
        }))?,
    ])
}

fn block(at: usize) -> Result<Entity> {
    Ok(format!("block:{at}").parse()?)
}

/// The rows the first evaluation of `doc.picked` reads over a notebook
/// of `size` blocks, `picks` of them picked, and the rows it answers.
async fn read<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    size: usize,
    picks: usize,
) -> Result<(usize, usize)> {
    let repository = test_repo(session, peer).await;
    let branch = repository.branch("main").open().perform(session).await?;
    let notebook: Entity = "notebook:1".parse()?;
    let mut transaction = branch.transaction();
    for rule in rules()? {
        transaction = transaction.assert(rule);
    }
    transaction = transaction.assert(
        dialog_query::the!("doc.notebook/first")
            .of(notebook)
            .is(block(0)?),
    );
    for at in 1..size {
        transaction = transaction.assert(
            dialog_query::the!("doc.block/next")
                .of(block(at - 1)?)
                .is(block(at)?),
        );
    }
    for at in 0..picks {
        let pick: Entity = format!("pick:{at}").parse()?;
        transaction = transaction
            .assert(
                dialog_query::the!("doc.pick/block")
                    .of(pick.clone())
                    .is(block(at)?),
            )
            .assert(
                dialog_query::the!("doc.pick/a")
                    .of(pick.clone())
                    .is("a".to_string()),
            )
            .assert(
                dialog_query::the!("doc.pick/b")
                    .of(pick.clone())
                    .is("b".to_string()),
            )
            .assert(
                dialog_query::the!("doc.pick/c")
                    .of(pick)
                    .is("c".to_string()),
            );
    }
    transaction.commit().publish().perform(session).await?;

    let descriptor: ConceptDescriptor = serde_json::from_value(picked())?;
    let mut terms = Parameters::new();
    terms.insert("this".to_string(), Term::<Any>::var("this"));
    terms.insert("root".to_string(), Term::<Any>::var("root"));
    let query = ConceptQuery {
        terms,
        predicate: descriptor,
    };
    let mut subscription = branch.subscribe(query).counting();
    subscription.poll(session).await?;
    let rows = subscription.rows_read().unwrap_or(0);
    Ok((rows, subscription.results().len()))
}

const SIZES: [usize; 2] = [128, 512];

async fn scenario<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    storage: &str,
) -> Result<()> {
    let mut empty = Vec::new();
    let mut one = Vec::new();
    for size in SIZES {
        let (rows, answered) = read(session, peer, size, 0).await?;
        assert_eq!(answered, 0, "nothing is picked");
        empty.push(rows);
        let (rows, answered) = read(session, peer, size, 1).await?;
        assert_eq!(answered, 1, "the one picked block is reached");
        one.push(rows);
        println!(
            "{storage} size {size}: rows read with no pick {}, with one pick {}",
            empty.last().unwrap_or(&0),
            one.last().unwrap_or(&0)
        );
    }
    assert_eq!(
        empty[1], empty[0],
        "an empty `pick` ends the evaluation; the recursive relation must not be \
         derived first, unbound ({storage}: {} rows at {}, {} at {})",
        empty[0], SIZES[0], empty[1], SIZES[1]
    );
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_empty_concept_before_the_recursive_one_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    scenario(&session, &peer, "volatile").await
}

/// On the filesystem provider.
///
/// Native only: the filesystem provider is the native one. In the
/// browser a branch is kept in IndexedDB and OPFS, and the web run of
/// `it_reads_the_empty_concept_before_the_recursive_one_on_a_volatile_branch`
/// pins the same scenario there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_the_empty_concept_before_the_recursive_one_on_a_filesystem_branch() -> Result<()>
{
    use crate::helpers::filesystem_session_with_peer;

    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    scenario(&session, &peer, "filesystem").await
}
