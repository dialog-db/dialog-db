//! Loops of rules that elect and that put a value deeper each time round.
//!
//! A commit closing either is refused ([`RuleError::ElectedRecursion`],
//! [`RuleError::Deepens`]). One that closes both is refused for the election,
//! and a loop of the one kind is not taken for one of the other.

use std::slice::from_ref;

use super::*;
use crate::{CommitError, RuleError};

/// `(?p :app/latest {:at ?t :before ?r})` for each `e/at`, where `from`
/// holds `?r`: what the relation held, one level deeper.
fn wrapping(from: &str, elect: Option<&str>) -> Result<DeductiveRule> {
    let mut write = json!({
        "attribute": { "the": LATEST, "cardinality": "one" },
        "of": variable("p"),
        "is": { "match": { "map": [
            [{ "text:": "at" }, variable("t")],
            [{ "text:": "before" }, variable("r")]
        ] } }
    });
    if let Some(apply) = elect {
        write["elect"] = json!({ "apply": apply, "member": "at" });
    }
    // An attribute premise: a rule making another value of what it reads by
    // one is a test for absence on its loop.
    let read = json!({
        "assert": { "the": { "symbol:": from }, "cardinality": "one" },
        "where": { "of": variable("p"), "is": variable("r") }
    });
    rule(write, vec![each("e/at", "t"), read])
}

/// `(?p :app/latest ?r)` where `(?p :app/shown ?r)`.
fn back() -> Result<DeductiveRule> {
    rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": variable("r")
        }),
        vec![one(SHOWN, variable("r"))],
    )
}

/// Commit `rules` one after another in commits of `size`, up to the first
/// refused.
async fn save<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    rules: &[DeductiveRule],
    size: usize,
) -> Result<&'static str> {
    for part in rules.chunks(size) {
        let mut transaction = branch.transaction();
        for rule in part {
            transaction = transaction.assert(rule);
        }
        match transaction.commit().publish().perform(session).await {
            Ok(_) => {}
            Err(CommitError::InvalidRule { reason, .. }) => {
                return Ok(match reason {
                    RuleError::ElectedRecursion { .. } => "elects",
                    RuleError::Deepens { .. } => "deepens",
                    other => anyhow::bail!("{other:?}"),
                });
            }
            Err(other) => return Err(other.into()),
        }
    }
    Ok("lands")
}

/// What becomes of `rules`, alike in every order and split.
async fn verdict<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
    rules: &[DeductiveRule],
) -> Result<&'static str> {
    let repo = test_repo(session, peer).await;
    let mut verdicts = Vec::new();
    for (at, order) in orders(rules).iter().enumerate() {
        for size in 1..=rules.len() {
            let branch = repo.branch(format!("b{at}-{size}").as_str());
            let branch = branch.open().perform(session).await?;
            verdicts.push(save(&branch, session, order, size).await?);
        }
    }
    let first = verdicts[0];
    assert!(verdicts.iter().all(|it| *it == first), "{verdicts:?}");
    Ok(first)
}

/// A rule that elects by `max` and wraps what it reads of its own loop, of
/// itself alone or through another rule, is refused for the election, and
/// the same rules without the elector for what they wrap.
async fn names_the_election_first<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    for (elect, expected) in [
        (Some("max"), "elects"),
        (Some("min"), "elects"),
        (None, "deepens"),
    ] {
        let alone = [wrapping(LATEST, elect)?];
        assert_eq!(verdict(session, peer, &alone).await?, expected, "{elect:?}");
        let through = [wrapping(SHOWN, elect)?, shown()?];
        assert_eq!(
            verdict(session, peer, &through).await?,
            expected,
            "{elect:?}"
        );
    }
    Ok(())
}

/// Over a loop through an election that a peer closed: a rule that wraps on
/// it is refused for the election, and one off it lands and leaves aside
/// what was.
async fn commits_beside_a_peers_loop<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let repo = test_repo(session, peer).await;
    let off = rule(
        json!({
            "attribute": { "the": LATEST, "cardinality": "one" },
            "of": variable("p"),
            "is": { "match": { "map": [
                [{ "text:": "at" }, variable("t")],
                [{ "text:": "before" }, variable("t")]
            ] } }
        }),
        vec![each("p/dflt", "t")],
    )?;
    for (name, wraps) in [("plain", false), ("wrapping", true)] {
        let mut theirs = vec![greatest()?, shown()?, back()?];
        if wraps {
            theirs.push(wrapping(SHOWN, None)?);
        }
        let branch = repo.branch(name).open().perform(session).await?;
        arriving(&branch, session, &theirs).await?;
        branch.refresh(session).await?;
        let aside = set_aside(&branch, session).await?;
        assert!(aside > 0, "{name}");
        let ours = [wrapping(LATEST, None)?];
        assert_eq!(save(&branch, session, &ours, 1).await?, "elects", "{name}");
        assert_eq!(
            set_aside(&branch, session).await?,
            aside,
            "{name}: writes nothing"
        );
        assert_eq!(
            save(&branch, session, from_ref(&off), 1).await?,
            "lands",
            "{name}"
        );
        assert_eq!(set_aside(&branch, session).await?, aside, "{name}");
    }
    Ok(())
}

/// An entry that wraps an entry of its collection, beside the entry `z` that
/// elects off the loop: what becomes of the first does not follow whether `z`
/// elects.
async fn wraps_beside_an_electing_entry<S: PeerSpace>(
    session: &Peer<S, Session>,
    peer: &Peer<S>,
) -> Result<()> {
    let wraps = |cardinality: &str, key: Json| {
        rule(
            json!({
                "attribute": { "the": best(), "cardinality": "one" },
                "of": variable("p"),
                "key": { "text:": "x" },
                "is": { "match": { "map": [[{ "text:": "before" }, variable("t")]] } }
            }),
            vec![json!({
                "assert": { "the": best(), "cardinality": cardinality },
                "where": { "of": variable("p"), "is": variable("t"), "key": key }
            })],
        )
    };
    let mut found = Vec::new();
    for cardinality in ["one", "many"] {
        for key in [
            json!({ "text:": "x" }),
            json!({ "text:": "z" }),
            variable("k"),
        ] {
            let x = wraps(cardinality, key.clone())?;
            let mut verdicts = Vec::new();
            for elect in [None, Some("max")] {
                let z = entry(json!({ "text:": "z" }), elect, vec![each("e/at", "t")])?;
                verdicts.push(verdict(session, peer, &[x.clone(), z]).await?);
            }
            found.push((format!("{cardinality} {key}"), verdicts));
        }
    }
    let differ: Vec<_> = found.iter().filter(|(_, it)| it[0] != it[1]).collect();
    assert!(differ.is_empty(), "{differ:?} of {found:?}");
    Ok(())
}

#[dialog_common::test]
async fn it_names_the_election_of_a_loop_that_wraps_too() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    names_the_election_first(&session, &peer).await
}

#[dialog_common::test]
async fn it_commits_beside_a_loop_a_peer_closed_through_an_election() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    commits_beside_a_peers_loop(&session, &peer).await
}

#[dialog_common::test]
async fn it_judges_a_wrapping_entry_alike_beside_one_that_elects() -> Result<()> {
    let (session, peer) = test_session_with_peer().await;
    wraps_beside_an_electing_entry(&session, &peer).await
}
