//! An overlay's fact stands past every commit, whatever is committed,
//! pulled or merged after it, and stands so in the overlay alone: a commit
//! of the same fact stands at its own edition.
//!
//! The reads are of one value elected of a recursion, which orders its rows
//! by standing and is kept by a subscription from what changed. The oracle
//! is a fresh read, and the order the values were written in.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::Result;
use dialog_corpus::{Entity, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_query::query::Output as _;
use dialog_query::rule::DeductiveRuleDescriptor;
use dialog_query::{AttributeStatement, Cardinality, ConceptConclusion, ConceptQuery};
use serde_json::{Value as Json, json};

use crate::Branch;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;

fn var(name: &str) -> Json {
    json!({ "?": { "name": name } })
}

fn premise(the: &str, kind: &str, this: &str, value: &str) -> Json {
    json!({
        "assert": { "with": { "v": { "the": the, "as": kind, "cardinality": "many" } } },
        "where": { "this": var(this), "v": var(value) }
    })
}

/// `x/r` is what `s/v` says of an entity or of any it leads to by `s/next`.
fn rules() -> Result<Vec<DeductiveRuleDescriptor>> {
    [
        json!([premise("s/v", "text:", "this", "r")]),
        json!([
            premise("s/next", "entity:", "this", "next"),
            premise("x/r", "text:", "next", "r")
        ]),
    ]
    .into_iter()
    .map(|when| {
        Ok(serde_json::from_value(json!({
            "deduce": { "with": { "r": { "the": "x/r", "as": "text:", "cardinality": "many" } } },
            "when": when
        }))?)
    })
    .collect()
}

/// The one value of `x/r` each entity stands newest by.
fn newest() -> Result<ConceptQuery> {
    Ok(serde_json::from_value(json!({
        "assert": { "with": { "r": { "the": "x/r", "as": "text:", "cardinality": "one" } } },
        "where": { "this": var("this"), "r": var("r") }
    }))?)
}

fn fact(of: &Entity, the: &str, is: Value) -> Result<AttributeStatement> {
    Ok(AttributeStatement {
        the: the.parse()?,
        of: of.clone(),
        is,
        cardinality: Some(Cardinality::Many),
    })
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    statement: AttributeStatement,
) -> Result<()> {
    let transaction = branch.transaction().assert(statement);
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

fn said(rows: &[ConceptConclusion]) -> Result<Vec<(Entity, String)>> {
    let mut said = rows
        .iter()
        .map(|row| Ok((row.entity().clone(), row.get::<String>("r")?)))
        .collect::<Result<Vec<_>>>()?;
    said.sort();
    Ok(said)
}

/// What `s/v` says of `of`.
fn says(of: &Entity, value: &str) -> Result<AttributeStatement> {
    fact(of, "s/v", Value::String(value.to_string()))
}

/// Asserts that a poll of `$kept`, and a fresh read, both answer `$value`
/// for the head of the chain and for what leads to it.
macro_rules! answers {
    ($kept:ident, $branch:ident, $session:ident, [$head:ident, $next:ident], $value:expr, $when:expr) => {{
        $kept.poll($session).await?;
        let fresh = $branch
            .query()
            .select(newest()?)
            .perform($session)
            .try_vec()
            .await?;
        let mut expected = vec![
            ($head.clone(), $value.to_string()),
            ($next.clone(), $value.to_string()),
        ];
        expected.sort();
        assert_eq!(said(&fresh)?, expected, "a fresh read, {}", $when);
        assert_eq!(said($kept.results())?, expected, "the kept one, {}", $when);
    }};
}

async fn stands_past_every_commit<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    // Each value takes each part: a tie falls to the value, so one reading
    // of a wrong standing is right by luck.
    for [held, other, last] in [["a", "b", "c"], ["c", "b", "a"], ["b", "c", "a"]] {
        let repo = test_repo(session, peer).await;
        let ours = repo.branch("ours").open().perform(session).await?;
        let theirs = repo.branch("theirs").open().perform(session).await?;
        let (head, next) = (Entity::new()?, Entity::new()?);
        let mut transaction = ours
            .transaction()
            .assert(fact(&next, "s/next", Value::Entity(head.clone()))?)
            .assert(says(&head, other)?);
        for rule in rules()? {
            transaction = transaction.assert(rule.compile()?);
        }
        transaction.commit().publish().perform(session).await?;
        theirs
            .pull(crate::Download::MinimalRanges)
            .from(&ours)
            .perform(session)
            .await?;

        let mut kept = ours.subscribe(newest()?);
        answers!(kept, ours, session, [head, next], other, "at first");

        ours.overlay().assert(says(&head, held)?)?;
        answers!(kept, ours, session, [head, next], held, "in the overlay");

        // Commits of another value, each of a later edition, of the entity
        // that leads to the overlay's: one of the overlay's own would have
        // the overlay's fact read again.
        for at in 0..4 {
            commit(&ours, session, says(&next, &format!("ours-{at}"))?).await?;
            answers!(kept, ours, session, [head, next], held, "ours committed");
        }

        // A longer line of theirs, pulled into ours, which both diverged.
        for at in 0..12 {
            commit(&theirs, session, says(&next, &format!("theirs-{at}"))?).await?;
        }
        ours.pull(crate::Download::MinimalRanges)
            .from(&theirs)
            .perform(session)
            .await?;
        answers!(kept, ours, session, [head, next], held, "theirs merged");
        commit(&ours, session, says(&next, "merged")?).await?;
        answers!(kept, ours, session, [head, next], held, "after the merge");

        // The overlay's fact committed, and dropped from the overlay: it
        // stands at the edition of that commit, the newest until another.
        commit(&ours, session, says(&head, held)?).await?;
        answers!(kept, ours, session, [head, next], held, "committed too");
        ours.overlay().clear();
        answers!(kept, ours, session, [head, next], held, "committed alone");
        commit(&ours, session, says(&head, last)?).await?;
        answers!(kept, ours, session, [head, next], last, "one after it");

        // Taken into the overlay once more, and dropped between two polls
        // that a commit falls between as well.
        ours.overlay().assert(says(&head, "again")?)?;
        answers!(kept, ours, session, [head, next], "again", "held again");
        commit(&ours, session, says(&head, "end")?).await?;
        ours.overlay().clear();
        answers!(kept, ours, session, [head, next], "end", "dropped");
    }
    Ok(())
}

/// A fact the overlay holds and that is written into it again is its
/// newest: what a subscription kept of the first write of it stands no
/// longer.
async fn stands_where_it_was_written_last<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for [one, two] in [["a", "b"], ["b", "a"]] {
        let repo = test_repo(session, peer).await;
        let ours = repo.branch("ours").open().perform(session).await?;
        let (head, next) = (Entity::new()?, Entity::new()?);
        let mut transaction =
            ours.transaction()
                .assert(fact(&next, "s/next", Value::Entity(head.clone()))?);
        for rule in rules()? {
            transaction = transaction.assert(rule.compile()?);
        }
        transaction.commit().publish().perform(session).await?;
        let mut kept = ours.subscribe(newest()?);
        for value in [one, two, one, one, two] {
            ours.overlay().assert(says(&head, value)?)?;
            answers!(kept, ours, session, [head, next], value, "written last");
        }
        // Two writes between two polls.
        for value in [one, two] {
            ours.overlay().assert(says(&head, value)?)?;
        }
        answers!(kept, ours, session, [head, next], two, "both again");
        // The one of the two that is left.
        ours.overlay().retract(says(&head, two)?)?;
        answers!(kept, ours, session, [head, next], one, "taken back");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_stands_an_overlay_fact_where_it_was_written_last() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    stands_where_it_was_written_last(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stands_an_overlay_fact_where_it_was_written_last_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    stands_where_it_was_written_last(&session, &peer).await
}

#[dialog_common::test]
async fn it_stands_an_overlay_fact_past_every_commit_and_no_committed_one() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    stands_past_every_commit(&session, &peer).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_stands_an_overlay_fact_past_every_commit_and_no_committed_one_on_the_filesystem()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let (session, peer) = filesystem_session_with_peer(root.path()).await?;
    stands_past_every_commit(&session, &peer).await
}
