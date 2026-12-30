//! What a run that does not settle sets aside: the rules of a loop, and no
//! others (#1923).
//!
//! A rule that only reads what a loop writes lands what it derives, whichever
//! round the loop begins in, and a chain of rules lands its last step however
//! long it is. The rules arrive as a peer's do, but where their author is what
//! is asked about.
//!
//! Run on the volatile and the filesystem providers.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::MAX_ROUNDS;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::{arrive, test_repo};
use crate::{Branch, CommitError};
use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Entity, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::{InductiveRule, Statement as _};
use futures_util::StreamExt as _;
use serde_json::{Value as Json, json};
use std::collections::BTreeSet;
use std::slice::from_ref;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn integer(the: &str) -> Json {
    json!({ "with": { "v": { "the": the, "as": "integer:", "cardinality": "one" } } })
}

fn reads(the: &str, value: &str) -> Json {
    json!({ "assert": integer(the), "where": { "this": var("this"), "v": var(value) } })
}

/// Writes one more than `from` holds to `to`, of whoever has a name.
fn counts(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": integer(to),
        "when": [
            {
                "assert": { "with": { "name": { "the": "count/name", "as": "text:" } } },
                "where": { "this": var("this") }
            },
            reads(from, "held"),
            { "assert": "math/sum", "where": { "of": var("held"), "with": 1, "is": var("v") } },
            { "unless": integer(to), "where": { "this": var("this"), "v": var("v") } }
        ]
    }))?)
}

/// Writes what `from` holds to `to`.
fn copies(from: &str, to: &str) -> Result<InductiveRule> {
    Ok(serde_json::from_value(json!({
        "assert!": integer(to),
        "when": [
            reads(from, "v"),
            { "unless": integer(to), "where": { "this": var("this"), "v": var("v") } }
        ]
    }))?)
}

fn step(at: u32) -> String {
    format!("chain/s{at}")
}

/// Rules that copy one step to the next, `length` of them.
fn chain(length: u32) -> Result<Vec<InductiveRule>> {
    (0..length)
        .map(|at| copies(&step(at), &step(at + 1)))
        .collect()
}

fn number(changes: &mut Changes, the: &str, of: &str, is: i64) -> Result<()> {
    let is = Value::SignedInt(is);
    changes.associate(the.parse()?, of.parse()?, is, Cardinality::One);
    Ok(())
}

fn name(changes: &mut Changes, of: &str) -> Result<()> {
    let is = Value::String(of.into());
    changes.associate("count/name".parse()?, of.parse()?, is, Cardinality::One);
    Ok(())
}

/// A branch that holds `rules` as they arrive from a peer.
async fn holding<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[InductiveRule],
) -> Result<Branch> {
    let repo = test_repo(session, peer).await;
    let branch = repo.branch("main").open().perform(session).await?;
    let mut changes = Changes::new();
    for rule in rules {
        rule.clone().assert(&mut changes);
    }
    arrive(&branch, session, changes).await?;
    branch.refresh(session).await?;
    Ok(branch)
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[InductiveRule],
    facts: Changes,
) -> Result<Result<(), CommitError>> {
    let mut transaction = branch.transaction().assert(facts);
    for rule in rules {
        transaction = transaction.assert(rule.clone());
    }
    let committed = transaction.commit().publish().perform(session).await;
    branch.refresh(session).await?;
    Ok(committed.map(|_| ()))
}

/// What `the` holds, of each entity that has it.
async fn held<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    the: &str,
) -> Result<Vec<(String, Value)>> {
    let selector = Selector::new().the(the.parse()?);
    let rows = branch.claims().select(selector).perform(session).await?;
    let rows: Vec<_> = rows.collect().await;
    let mut held = Vec::new();
    for row in rows {
        let row = row?.to_owned()?;
        held.push((row.of.to_string(), row.is));
    }
    held.sort_by(|one, other| one.0.cmp(&other.0));
    Ok(held)
}

/// The rules said to have been set aside as they did not settle.
fn unsettled(branch: &Branch) -> Result<BTreeSet<Entity>> {
    let said = Selector::new().the("dialog.rule/set-aside".parse()?);
    let said = branch.overlay().scan(&said).into_iter();
    let said = said.filter(
        |fact| matches!(&fact.is, Value::String(reason) if reason.contains("did not settle")),
    );
    Ok(said.map(|fact| fact.of).collect())
}

fn one(of: &str, is: u128) -> (String, Value) {
    (of.into(), Value::UnsignedInt(is))
}

/// Two rules count up without an end, one from the other, for whoever has a
/// name. What copies the count lands for everyone, and one of the two alone is
/// set aside. The count begins in the first round, or in one after the copy.
async fn lands_what_reads_a_loop<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for begins in ["count/a", "count/b"] {
        let there = counts("count/a", "count/b")?;
        let back = counts("count/b", "count/a")?;
        let copy = copies("count/a", "count/shown")?;
        let rules = [there.clone(), back.clone(), copy.clone()];
        let branch = holding(session, peer, &rules).await?;
        let mut facts = Changes::new();
        for of in ["c:1", "c:2"] {
            name(&mut facts, of)?;
            number(&mut facts, begins, of, 1)?;
        }
        number(&mut facts, "count/a", "c:3", 1)?;
        commit(&branch, session, &[], facts).await??;

        let aside = unsettled(&branch)?;
        assert_eq!(aside.len(), 1, "from {begins}: {aside:?}");
        assert!(!aside.contains(&copy.this()), "from {begins}");
        let counted = held(&branch, session, "count/a").await?;
        let shown = held(&branch, session, "count/shown").await?;
        assert_eq!(shown, counted, "from {begins}");
        assert!(shown.contains(&one("c:3", 1)), "from {begins}: {shown:?}");
    }
    Ok(())
}

/// A chain lands its last step, far past the rounds a loop is looked for
/// after, and nothing is set aside. Its author may install it over a fact
/// already held.
async fn lands_a_chain_of_any_length<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for length in [MAX_ROUNDS - 1, MAX_ROUNDS, MAX_ROUNDS + 1, 5 * MAX_ROUNDS] {
        let rules = chain(length)?;
        let mut fact = Changes::new();
        number(&mut fact, &step(0), "c:1", 1)?;
        let last = vec![one("c:1", 1)];

        let branch = holding(session, peer, &rules).await?;
        commit(&branch, session, &[], fact.clone()).await??;
        assert_eq!(held(&branch, session, &step(length)).await?, last);
        assert_eq!(unsettled(&branch)?, BTreeSet::new());

        let branch = holding(session, peer, &[]).await?;
        commit(&branch, session, &[], fact).await??;
        commit(&branch, session, &rules, Changes::new()).await??;
        assert_eq!(held(&branch, session, &step(length)).await?, last);
        assert_eq!(unsettled(&branch)?, BTreeSet::new());
    }
    Ok(())
}

/// A loop of more rules than the rounds looked back over is still found, and
/// the commit that wakes it lands.
async fn ends_a_loop_of_many_rules<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let length = MAX_ROUNDS + 4;
    let mut rules = chain(length)?;
    rules.push(counts(&step(length), &step(0))?);
    rules.push(copies(&step(3), "chain/shown")?);
    let branch = holding(session, peer, &rules).await?;
    let mut facts = Changes::new();
    name(&mut facts, "c:1")?;
    number(&mut facts, &step(0), "c:1", 1)?;
    commit(&branch, session, &[], facts).await??;

    let aside = unsettled(&branch)?;
    assert_eq!(aside.len(), 1, "{aside:?}");
    let copy = &rules[rules.len() - 1];
    assert!(!aside.contains(&copy.this()));
    assert_eq!(
        held(&branch, session, "chain/shown").await?,
        held(&branch, session, &step(3)).await?
    );
    Ok(())
}

/// Who installs a rule that reads a loop someone else wrote is not refused for
/// the loop. Who installs a loop is, and nothing is written.
async fn refuses_only_the_author_of_a_loop<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let there = counts("count/a", "count/b")?;
    let back = counts("count/b", "count/a")?;
    let copy = copies("count/a", "count/shown")?;
    let mut facts = Changes::new();
    name(&mut facts, "c:1")?;
    number(&mut facts, "count/a", "c:1", 1)?;

    let branch = holding(session, peer, &[there.clone(), back.clone()]).await?;
    commit(&branch, session, from_ref(&copy), facts.clone()).await??;
    let aside = unsettled(&branch)?;
    assert_eq!(aside.len(), 1, "{aside:?}");
    assert!(!aside.contains(&copy.this()));
    assert_eq!(
        held(&branch, session, "count/shown").await?,
        held(&branch, session, "count/a").await?
    );

    let branch = holding(session, peer, &[]).await?;
    let before = branch.revision();
    let refused = commit(&branch, session, &[there, back, copy], facts).await?;
    assert!(
        matches!(refused, Err(CommitError::InductionDivergence(_))),
        "{refused:?}"
    );
    assert_eq!(branch.revision(), before);
    assert_eq!(held(&branch, session, "count/a").await?, Vec::new());
    assert_eq!(
        held(&branch, session, "dialog.rule/source").await?,
        Vec::new()
    );
    Ok(())
}

#[dialog_common::test]
async fn it_lands_what_reads_a_loop_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    lands_what_reads_a_loop(&session, &peer).await
}

#[dialog_common::test]
async fn it_lands_a_chain_of_any_length_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    lands_a_chain_of_any_length(&session, &peer).await
}

#[dialog_common::test]
async fn it_ends_a_loop_of_many_rules_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    ends_a_loop_of_many_rules(&session, &peer).await
}

#[dialog_common::test]
async fn it_refuses_only_the_author_of_a_loop_on_a_volatile_branch() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    refuses_only_the_author_of_a_loop(&session, &peer).await
}

/// Native only: the filesystem provider is the native one. In the browser a
/// branch is kept in IndexedDB and OPFS, and the web run of the four tests
/// above pins the same scenarios there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_sets_aside_only_a_loop_on_a_filesystem_branch() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    lands_what_reads_a_loop(&session, &peer).await?;
    lands_a_chain_of_any_length(&session, &peer).await?;
    ends_a_loop_of_many_rules(&session, &peer).await?;
    refuses_only_the_author_of_a_loop(&session, &peer).await
}
