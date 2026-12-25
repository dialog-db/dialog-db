//! A pull keeps what a replica wrote when the other side has retracted the
//! first fact of the branch (#1431).
//!
//! The first fact a branch writes is the one entry its tree stores, until
//! enough writes have gathered in the buffer over it to be carried down. A
//! merge that takes the retraction over deletes that entry, and everything
//! else the replica holds is in the buffer.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::collections::BTreeSet;

use anyhow::Result;
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_peer::helpers::test_session_with_peer;
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::TryStreamExt as _;

#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::helpers::test_repo;
use crate::{Branch, Download};

/// How two replicas part after they have shared `shared` commits.
#[derive(Clone, Copy, Debug)]
struct Gap {
    shared: usize,
    /// Which sides retract a fact: the other one the first of the branch,
    /// ours the second.
    retract: [bool; 2],
    /// How many commits each side then makes, ours first.
    commits: [usize; 2],
    /// How many facts each of those holds.
    facts: usize,
}

fn fact(name: &str, changes: &mut Changes) -> Result<()> {
    changes.associate(
        "test/fact".parse()?,
        format!("id:{name}").parse()?,
        Value::String(name.to_string()),
        Cardinality::Many,
    );
    Ok(())
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    names: &[String],
    session: &Peer<S, Session>,
) -> Result<()> {
    let mut changes = Changes::new();
    for name in names {
        fact(name, &mut changes)?;
    }
    commit(branch, changes, session).await
}

async fn commit<S: PeerSpace>(
    branch: &Branch,
    changes: Changes,
    session: &Peer<S, Session>,
) -> Result<()> {
    let transaction = branch.transaction().assert(changes);
    transaction.commit().publish().perform(session).await?;
    Ok(())
}

async fn retract<S: PeerSpace>(
    branch: &Branch,
    name: &str,
    session: &Peer<S, Session>,
) -> Result<()> {
    let mut changes = Changes::new();
    changes.dissociate(
        "test/fact".parse()?,
        format!("id:{name}").parse()?,
        Value::String(name.to_string()),
    );
    commit(branch, changes, session).await
}

async fn held<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
) -> Result<BTreeSet<String>> {
    let selector = Selector::new().the("test/fact".parse()?);
    let rows = branch.claims().select(selector).perform(session).await?;
    futures_util::pin_mut!(rows);
    let mut held = BTreeSet::new();
    while let Some(row) = rows.try_next().await? {
        if let Value::String(name) = row.to_owned()?.is {
            held.insert(name);
        }
    }
    Ok(held)
}

/// Let two replicas part as `gap` says, pull both ways, and say what each
/// lacks of what neither side retracted.
async fn lost<S: PeerSpace>(
    (session, peer): &(Peer<S, Session>, Peer<S>),
    gap: Gap,
) -> Result<Vec<String>> {
    let repository = test_repo(session, peer).await;
    let ours = repository.branch("ours").open().perform(session).await?;
    let theirs = repository.branch("theirs").open().perform(session).await?;

    let mut names = vec!["0".to_string(), "1".to_string(), "2".to_string()];
    write(&theirs, &names, session).await?;
    for at in 1..gap.shared {
        names.push(format!("shared-{at}"));
        write(&theirs, &names[names.len() - 1..], session).await?;
    }
    ours.pull(Download::MinimalRanges)
        .from(&theirs)
        .perform(session)
        .await?;

    let mut expected: BTreeSet<String> = names.into_iter().collect();
    for (side, branch) in [&ours, &theirs].into_iter().enumerate() {
        if gap.retract[side] {
            let first = ["1", "0"][side];
            retract(branch, first, session).await?;
            expected.remove(first);
        }
        for at in 0..gap.commits[side] {
            let names: Vec<_> = (0..gap.facts)
                .map(|fact| format!("side-{side}-{at}-{fact}"))
                .collect();
            write(branch, &names, session).await?;
            expected.extend(names);
        }
    }
    ours.pull(Download::MinimalRanges)
        .from(&theirs)
        .perform(session)
        .await?;
    theirs
        .pull(Download::MinimalRanges)
        .from(&ours)
        .perform(session)
        .await?;

    let mut wrong = Vec::new();
    for (name, branch) in [("ours", &ours), ("theirs", &theirs)] {
        let held = held(branch, session).await?;
        if held != expected {
            let lacks = expected.difference(&held).count();
            let beside = held.difference(&expected).count();
            wrong.push(format!(
                "{gap:?}: {name} lacks {lacks} of {}, and holds {beside} it should not",
                expected.len()
            ));
        }
    }
    Ok(wrong)
}

/// Every way of the merge: few commits on both sides, many on one, many on
/// both, with either side ahead.
const COMMITS: [usize; 6] = [0, 3, 9, 12, 20, 40];

async fn all_kept<S: PeerSpace>(
    peers: &(Peer<S, Session>, Peer<S>),
    shared: usize,
    facts: usize,
) -> Result<()> {
    let mut wrong = Vec::new();
    for retract in [[false, false], [false, true], [true, false], [true, true]] {
        for ours in COMMITS {
            for theirs in COMMITS {
                let gap = Gap {
                    shared,
                    retract,
                    commits: [ours, theirs],
                    facts,
                };
                wrong.extend(lost(peers, gap).await?);
            }
        }
    }
    assert!(wrong.is_empty(), "{} wrong: {wrong:#?}", wrong.len());
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_the_facts_of_a_young_branch() -> Result<()> {
    all_kept(&test_session_with_peer().await, 1, 1).await
}

#[dialog_common::test]
async fn it_keeps_the_facts_of_a_young_branch_written_several_at_a_time() -> Result<()> {
    all_kept(&test_session_with_peer().await, 1, 3).await
}

#[dialog_common::test]
async fn it_keeps_the_facts_of_an_older_branch() -> Result<()> {
    all_kept(&test_session_with_peer().await, 60, 1).await
}

/// The filesystem provider keeps the same facts. The web runs the tests
/// above on its own store.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_facts_of_a_young_branch_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let peers = filesystem_session_with_peer(root.path()).await?;
    for commits in [[14, 10], [10, 14], [3, 3]] {
        let gap = Gap {
            shared: 1,
            retract: [false, true],
            commits,
            facts: 1,
        };
        assert_eq!(lost(&peers, gap).await?, Vec::<String>::new());
    }
    Ok(())
}
