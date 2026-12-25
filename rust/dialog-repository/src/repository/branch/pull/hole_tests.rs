//! Histories that name a revision and hold no record of it (#1507).
//!
//! Two replicas that merge each other at once settle on the greater merge,
//! and the writer of the lesser drops its own. A replica that took the
//! lesser one in between names it, and the writer's next revision stands
//! for it, by its place in the writer's line, without its record. A pull
//! between the two then leaves a history with a hole.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::ops::Range;

use anyhow::Result;
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, TreeHistory, Version, Walked, context_in, context_of};
use dialog_corpus::{Cardinality, DialogCorpusError, Fact, Instruction, Selector, Value};
use dialog_peer::helpers::{Seed, test_session_with_peer};
use dialog_peer::{Peer, PeerSpace, Session};
use futures_util::{StreamExt as _, stream};

use crate::helpers::test_repo;
use crate::repository::memory::RepositoryMemoryExt as _;
use crate::stack::merge_history_tests::Choices;
#[cfg(not(target_arch = "wasm32"))]
use crate::stack::merge_history_tests::seeded_on_the_filesystem;
use crate::{Branch, Download, HeldCaches, Index, NewRevision, PullError};

mod records;

/// Write a title of `of` on `branch`.
async fn write<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>, of: &str) -> Result<()> {
    let title = Fact {
        the: "post/title".parse()?,
        of: of.parse()?,
        is: Value::String("body".to_string()),
    };
    branch
        .commit(stream::iter([Instruction::Assert(
            title,
            Cardinality::Many,
        )]))
        .perform(env)
        .await?;
    Ok(())
}

/// The entities with a title on `branch`, sorted.
async fn titles<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Vec<String>> {
    let rows = branch
        .claims()
        .select(Selector::new().the("post/title".parse()?))
        .to_owned()
        .perform(env)
        .await?
        .collect::<Vec<_>>()
        .await;
    let mut titles = Vec::new();
    for row in rows {
        titles.push(row?.of.to_string());
    }
    titles.sort();
    Ok(titles)
}

/// The version of `branch`'s head.
fn head(branch: &Branch) -> Version {
    branch.revision().expect("the branch has a head").version()
}

/// The versions `novelty` lists.
fn listed(novelty: &[NewRevision]) -> Vec<Version> {
    novelty.iter().map(|revision| revision.version).collect()
}

/// Two writers and a third replica, up to where the third is about to pull
/// a head whose history has a hole.
struct Holed {
    /// The replica that took the merge its writer then dropped.
    third: Branch,
    /// The writer that dropped it.
    writer: Branch,
    /// The merge.
    dropped: Version,
}

/// What becomes of the record the writer keeps, before its next revision.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Between {
    /// The writer goes on.
    Nothing,
    /// The writer's process ends and another opens the branch.
    Restart,
    /// It is forgotten, as a release that keeps none does. Such a release
    /// left the histories with a hole.
    Forget,
}

async fn holed<S: PeerSpace>(
    env: &Peer<S, Session>,
    profile: &Peer<S>,
    between: Between,
) -> Result<Holed> {
    let repo = test_repo(env, profile).await;
    let main = repo.branch("main").open().perform(env).await?;
    write(&main, env, "post:base").await?;
    let mut lines = Vec::new();
    for name in ["a", "b", "third"] {
        let line = repo.branch(name).open().perform(env).await?;
        line.pull(Download::MinimalRanges)
            .from(&main)
            .perform(env)
            .await?;
        lines.push(line);
    }
    let [a, b, third] = <[Branch; 3]>::try_from(lines).expect("three lines");
    write(&a, env, "post:a").await?;
    write(&b, env, "post:b").await?;

    // The two merge each other at once.
    let into_a = a
        .pull(Download::MinimalRanges)
        .from(&b)
        .prepare(env)
        .await?;
    let into_b = b
        .pull(Download::MinimalRanges)
        .from(&a)
        .prepare(env)
        .await?;
    into_a.commit(env).await?;
    into_b.commit(env).await?;
    let (writer, greater) = if head(&a) < head(&b) { (a, b) } else { (b, a) };
    let dropped = head(&writer);

    // The third takes the lesser merge before its writer drops it.
    let taken = third
        .pull(Download::MinimalRanges)
        .from(&writer)
        .prepare(env)
        .await?;
    taken.commit(env).await?;
    writer
        .pull(Download::MinimalRanges)
        .from(&greater)
        .perform(env)
        .await?;
    assert_eq!(head(&third), dropped, "the third stands at the merge");
    assert_eq!(head(&writer), head(&greater), "the writer dropped it");
    let writer = match between {
        Between::Nothing => writer,
        Between::Restart => {
            HeldCaches::of(env).clear();
            let branch = writer.subject().branch(writer.name());
            branch.open().perform(env).await?
        }
        Between::Forget => {
            writer.dropped().forget();
            writer
        }
    };
    write(&third, env, "post:third").await?;
    write(&writer, env, "post:writer").await?;
    Ok(Holed {
        third,
        writer,
        dropped,
    })
}

const WRITTEN: [&str; 5] = ["post:a", "post:b", "post:base", "post:third", "post:writer"];

/// The merged head names the dropped merge, and is read, pulled and merged
/// all the same: its novelty and its context name what is missing and
/// answer for the rest, and a caller that wants the whole is refused.
async fn reads_past_the_hole<S: PeerSpace>(
    env: &Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let Holed {
        third,
        writer,
        dropped,
    } = holed(env, profile, Between::Forget).await?;
    let (own, theirs) = (head(&third), head(&writer));
    third
        .pull(Download::MinimalRanges)
        .from(&writer)
        .perform(env)
        .await?;
    assert_eq!(titles(&third, env).await?, WRITTEN);
    let merged = head(&third);

    // Read from the tree alone: this process remembers the record from when
    // the merge was taken.
    HeldCaches::of(env).clear();
    let third = third.subject().branch("third").open().perform(env).await?;
    let writer = third
        .subject()
        .branch(writer.name())
        .open()
        .perform(env)
        .await?;
    let tree = third.revision().expect("a head").tree;
    let history = TreeHistory::from_root(third.subject(), tree.hash(), env);
    let walked = context_of(&merged, &history).await?;
    assert_eq!(walked.missing(), [dropped], "the history has the hole");

    // A replica that stands before all of it pulls the head.
    let late = third.subject().branch("late").open().perform(env).await?;
    let main = third.subject().branch("main").open().perform(env).await?;
    late.pull(Download::MinimalRanges)
        .from(&main)
        .perform(env)
        .await?;
    write(&late, env, "post:late").await?;
    let prepared = late
        .pull(Download::MinimalRanges)
        .from(&third)
        .prepare(env)
        .await?;
    let novelty: Walked<Vec<NewRevision>> = prepared.novelty(env).await?;
    assert_eq!(novelty.missing(), [dropped]);
    let refused = novelty.clone().whole().map_err(PullError::from);
    assert!(
        matches!(
            &refused,
            Err(PullError::Fact(DialogCorpusError::IncompleteHistory(named)))
                if *named == dropped.to_string()
        ),
        "{refused:?}"
    );
    let (revisions, missing) = novelty.into_parts();
    let versions = listed(&revisions);
    assert!(versions.contains(&own) && versions.contains(&theirs));
    assert_eq!(versions.last(), Some(&merged));

    // It asks for the missing one again, in vain while no history holds it.
    let again = prepared.recovered(&missing, env).await?;
    assert_eq!(again.missing(), [dropped]);
    prepared.commit(env).await?;
    let mut all = WRITTEN.to_vec();
    all.push("post:late");
    all.sort();
    assert_eq!(titles(&late, env).await?, all);

    // The branch goes on: it writes, and the other two take what it wrote.
    write(&late, env, "post:after").await?;
    all.push("post:after");
    all.sort();
    for line in [&third, &writer] {
        line.pull(Download::MinimalRanges)
            .from(&late)
            .perform(env)
            .await?;
        assert_eq!(titles(line, env).await?, all);
    }
    Ok(())
}

/// The revisions the history of `branch` names and holds no record of, read
/// from its tree alone.
async fn holes<S: PeerSpace>(branch: &Branch, env: &Peer<S, Session>) -> Result<Vec<Version>> {
    let Some(head) = branch.revision() else {
        return Ok(Vec::new());
    };
    let history = TreeHistory::from_root(branch.subject(), head.tree.hash(), env);
    let walked = context_of(&head.version(), &history).await?;
    Ok(walked.missing().to_vec())
}

/// The next revision of a writer that dropped its merge carries the merge's
/// record, and counts it, whether or not the process that dropped it is the
/// one that writes: the history of a replica that took the merge has no
/// hole, and two replicas that merge the same heads make the same tree.
async fn carries_the_record<S: PeerSpace>(
    env: &Peer<S, Session>,
    profile: &Peer<S>,
    between: Between,
) -> Result<()> {
    let Holed {
        third,
        writer,
        dropped,
    } = holed(env, profile, between).await?;
    let head = writer.revision().expect("a head");
    let history = TreeHistory::from_root(writer.subject(), head.tree.hash(), env);
    let record = history.revision_record(&dropped).await?;
    assert!(record.is_some(), "the writer's revision carries it");
    let ours = third
        .pull(Download::MinimalRanges)
        .from(&writer)
        .prepare(env)
        .await?;
    let theirs = writer
        .pull(Download::MinimalRanges)
        .from(&third)
        .prepare(env)
        .await?;
    ours.commit(env).await?;
    theirs.commit(env).await?;
    for line in [&third, &writer] {
        assert!(holes(line, env).await?.is_empty());
        assert_eq!(titles(line, env).await?, WRITTEN);
    }
    // A context read off a tree is the one its history walks to.
    for line in [&third, &writer] {
        let head = line.revision().expect("a head");
        let tree = Index::at(line.subject(), NodeHash::from(*head.tree.hash()));
        let published = head.context_from_region(context_in(&tree, &env).await?)?;
        let history = TreeHistory::from_root(line.subject(), head.tree.hash(), env);
        assert!(published.observes(&dropped));
        assert_eq!(
            published,
            context_of(&head.version(), &history).await?.whole()?
        );
    }
    // They settle.
    for _ in 0..2 {
        for (line, from) in [(&third, &writer), (&writer, &third)] {
            line.pull(Download::MinimalRanges)
                .from(from)
                .perform(env)
                .await?;
        }
    }
    let heads = [&third, &writer].map(Branch::revision);
    assert_eq!(heads[0], heads[1], "they come to rest");
    Ok(())
}

#[dialog_common::test]
async fn it_carries_the_record_of_a_merge_it_dropped() -> Result<()> {
    for between in [Between::Nothing, Between::Restart] {
        let (env, profile) = test_session_with_peer().await;
        carries_the_record(&env, &profile, between).await?;
    }
    Ok(())
}

/// [`it_carries_the_record_of_a_merge_it_dropped`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; the
/// browser runs the other.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_carries_the_record_of_a_merge_it_dropped_on_the_filesystem() -> Result<()> {
    for between in [Between::Nothing, Between::Restart] {
        let seed = Seed::new(8);
        let root = tempfile::tempdir()?;
        let (env, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        carries_the_record(&env, &profile, between).await?;
    }
    Ok(())
}

/// Replicas that write and pull each other in random order, several at the
/// same moment, end with no hole in any history, and with the same data
/// once they rest.
async fn random_programs(seeds: Range<u64>) -> Result<Vec<String>> {
    let mut failures = Vec::new();
    for seed in seeds {
        let keys = Seed::new(seed);
        let _entropy = keys.entropy();
        let (env, profile) = keys.session_with_peer().await;
        let repo = test_repo(&env, &profile).await;
        let mut choices = Choices(seed);
        let count = 3 + choices.below(2);
        let main = repo.branch("main").open().perform(&env).await?;
        write(&main, &env, "post:base").await?;
        let mut lines = Vec::new();
        for at in 0..count {
            let line = repo.branch(format!("r{at}")).open().perform(&env).await?;
            line.pull(Download::MinimalRanges)
                .from(&main)
                .perform(&env)
                .await?;
            lines.push(line);
        }
        let mut written = vec!["post:base".to_string()];
        for step in 0..20 {
            if choices.below(2) == 0 {
                let of = format!("post:{step}");
                write(&lines[choices.below(count)], &env, &of).await?;
                written.push(of);
                continue;
            }
            let mut prepared = Vec::new();
            for (at, line) in lines.iter().enumerate() {
                let from = (at + 1 + choices.below(count - 1)) % count;
                if choices.below(5) > 0 {
                    let pull = line.pull(Download::MinimalRanges).from(&lines[from]);
                    prepared.push(pull.prepare(&env).await?);
                }
            }
            for pull in prepared {
                pull.commit(&env).await?;
            }
        }
        // One after another, everything reaches everyone.
        for _ in 0..2 {
            for (at, line) in lines.iter().enumerate() {
                line.pull(Download::MinimalRanges)
                    .from(&lines[(at + 1) % count])
                    .perform(&env)
                    .await?;
            }
            for at in (0..count).rev() {
                lines[at]
                    .pull(Download::MinimalRanges)
                    .from(&lines[(at + 1) % count])
                    .perform(&env)
                    .await?;
            }
        }
        written.sort();
        for (at, line) in lines.iter().enumerate() {
            let holes = holes(line, &env).await?;
            if !holes.is_empty() {
                failures.push(format!("seed {seed}: r{at} misses {holes:?}"));
            }
            let titles = titles(line, &env).await?;
            if titles != written {
                failures.push(format!("seed {seed}: r{at} reads {titles:?}"));
            }
        }
    }
    Ok(failures)
}

/// How many random programs run here. Where a writer leaves the record
/// behind, a few in a hundred end with a hole.
const PROGRAMS: u64 = 200;

#[dialog_common::test]
async fn it_leaves_no_hole_in_any_history() -> Result<()> {
    let failures = random_programs(0..PROGRAMS).await?;
    assert!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_history_past_a_revision_with_no_record() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    reads_past_the_hole(&env, &profile).await
}

/// [`it_reads_a_history_past_a_revision_with_no_record`] on the filesystem
/// provider. Native only: the filesystem provider is the native one; the
/// browser runs the other.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_history_past_a_revision_with_no_record_on_the_filesystem() -> Result<()> {
    let seed = Seed::new(7);
    let root = tempfile::tempdir()?;
    let (env, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
    reads_past_the_hole(&env, &profile).await
}
