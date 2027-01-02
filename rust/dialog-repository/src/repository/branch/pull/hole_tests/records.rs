//! What a branch keeps of the merges it dropped, where several handles
//! write it, and how rival merges settle where one carries a record.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::sync::atomic::{AtomicBool, Ordering};

use dialog_capability::{Capability, Provider, Subject};
use dialog_common::ConditionalSync;
use dialog_corpus::history::Origin;
use dialog_effects::authority::{Identify, OperatorExt as _};
use dialog_effects::memory::prelude::*;
use dialog_effects::memory::{Edition, MemoryError, Resolve};
use dialog_peer::helpers::unique_name;
use futures_util::{pending, pin_mut, poll};

use super::*;
use crate::{CommitError, PublishError, RepositoryExt as _};

/// A session under `$tag` of the peer `$profile`, with caches of its own:
/// another process.
macro_rules! session {
    ($profile:expr, $tag:expr) => {
        $profile
            .session($tag)
            .space($profile.state())
            .allow(Subject::any())
            .await?
    };
}

/// A branch as one process has it open.
struct Line<S: PeerSpace> {
    env: Peer<S, Session>,
    branch: Branch,
}

impl<S: PeerSpace> Line<S> {
    async fn open(
        env: Peer<S, Session>,
        repo: &str,
        name: &str,
        profile: &Peer<S>,
    ) -> Result<Self> {
        let space = profile.space(repo.to_string()).open().perform(&env).await?;
        let branch = space.branch(name).open().perform(&env).await?;
        Ok(Self { env, branch })
    }

    async fn origin(&self) -> Result<Origin> {
        let authority = Identify.perform(&self.env).await?;
        let identity = self
            .branch
            .commit_identity(authority.profile(), &authority.did());
        Ok(identity.1)
    }

    async fn write(&self, of: &str) -> Result<()> {
        write(&self.branch, &self.env, of).await
    }

    async fn pull(&self, from: &Self) -> Result<()> {
        let pull = self.branch.pull(Download::MinimalRanges);
        pull.from(&from.branch).perform(&self.env).await?;
        Ok(())
    }

    async fn holes(&self) -> Result<Vec<Version>> {
        holes(&self.branch, &self.env).await
    }

    fn head(&self) -> Version {
        head(&self.branch)
    }
}

/// `a` and `b` pull each other at the same moment.
async fn at_once<S: PeerSpace>(a: &Line<S>, b: &Line<S>) -> Result<()> {
    let into_a = a.branch.pull(Download::MinimalRanges).from(&b.branch);
    let into_a = into_a.prepare(&a.env).await?;
    let into_b = b.branch.pull(Download::MinimalRanges).from(&a.branch);
    let into_b = into_b.prepare(&b.env).await?;
    into_a.commit(&a.env).await?;
    into_b.commit(&b.env).await?;
    Ok(())
}

/// The processes that write one branch `a`, and the lines beside it.
struct Lines<S: PeerSpace> {
    repo: String,
    /// The process that writes `a` first.
    one: Line<S>,
    /// Another process at `a`, under an identity of its own.
    two: Line<S>,
    /// The tags of the sessions of `one` and `two`, to open them again by.
    tags: [String; 2],
    /// A line whose merges are greater than those of `a`.
    b: Line<S>,
    /// A line whose merges are greater than those of `a`, or lesser than
    /// those of `one`.
    x: Line<S>,
    /// Replicas that take a merge before its writer drops it.
    third: Line<S>,
    fourth: Line<S>,
}

/// Which of two rival merges stands: that of `a`, which carries a record, or
/// that of the line `x`.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Stands {
    Carrier,
    Other,
}

/// The branch `name` of `repo`, under an identity whose origin there `fits`:
/// the first that does, of those `who` is numbered by. Identities are spread
/// evenly over the order, and `fits` takes a quarter of them or more, so few
/// are tried. Answers the tag of its session too.
async fn line_of<S: PeerSpace>(
    profile: &Peer<S>,
    repo: &str,
    (name, who): (&str, &str),
    fits: impl Fn(&Origin) -> bool,
) -> Result<(Line<S>, String)> {
    let mut at = 0u64;
    loop {
        let tag = format!("{who}-{at}");
        let env = session!(profile, tag.as_bytes());
        let line = Line::open(env, repo, name, profile).await?;
        if fits(&line.origin().await?) {
            return Ok((line, tag));
        }
        at += 1;
    }
}

async fn lines<S: PeerSpace>(
    profile: &Peer<S>,
    first: Peer<S, Session>,
    stands: Stands,
) -> Result<Lines<S>>
where
    Peer<S, Session>: ConditionalSync,
{
    let repo = unique_name("repo");
    let main = Line::open(first, &repo, "main", profile).await?;
    main.write("post:base").await?;
    // Those of `a` are from the middle half of the order, so that a quarter
    // of all identities is above both, and another below.
    let middle = Origin::from([0x40; 32])..Origin::from([0xc0; 32]);
    let (one, tag) = line_of(profile, &repo, ("a", "one"), |origin| {
        middle.contains(origin)
    })
    .await?;
    one.pull(&main).await?;
    let (two, other) = line_of(profile, &repo, ("a", "two"), |origin| {
        middle.contains(origin)
    })
    .await?;
    let (first, second) = (one.origin().await?, two.origin().await?);

    // Merges of one edition are ordered by origin, so a line is given an
    // identity that orders it as the case needs.
    let mut beside = Vec::new();
    for (name, above) in [("b", true), ("x", stands == Stands::Other)] {
        let (line, _) = line_of(profile, &repo, (name, name), |origin| match above {
            true => *origin > first.max(second),
            false => *origin < first,
        })
        .await?;
        line.pull(&main).await?;
        beside.push(line);
    }
    for name in ["third", "fourth"] {
        let line = Line::open(session!(profile, name.as_bytes()), &repo, name, profile).await?;
        line.pull(&main).await?;
        beside.push(line);
    }
    let Ok([b, x, third, fourth]) = <[Line<S>; 4]>::try_from(beside) else {
        panic!("four lines")
    };
    Ok(Lines {
        repo,
        one,
        two,
        tags: [tag, other],
        b,
        x,
        third,
        fourth,
    })
}

impl<S: PeerSpace> Lines<S> {
    /// `one` merges with `b` at once, `third` takes its merge, and `one`
    /// drops it and then mints another that carries the record, while `x`
    /// mints a rival of that. `fourth` takes the one that carries it.
    async fn carrying(&self) -> Result<()> {
        let Self {
            one,
            b,
            x,
            third,
            fourth,
            ..
        } = self;
        one.write("post:a").await?;
        b.write("post:b").await?;
        at_once(one, b).await?;
        let dropped = one.head();
        third.pull(one).await?;
        one.pull(b).await?;
        assert_eq!(one.head(), b.head(), "it settles on the greater");

        x.write("post:x").await?;
        at_once(one, x).await?;
        let merge = one.head();
        assert_ne!(merge, x.head());
        let tree = one.branch.revision().expect("a head").tree;
        let history = TreeHistory::from_root(one.branch.subject(), tree.hash(), &one.env);
        assert!(history.revision_record(&dropped).await?.is_some());
        fourth.pull(one).await?;
        assert_eq!((third.head(), fourth.head()), (dropped, merge));
        Ok(())
    }

    /// The replicas that took a dropped merge write on it and pull `a` as
    /// `writer` has it: no history has a hole, on either side.
    async fn meet(&self, writer: &Line<S>) -> Result<()> {
        for (line, of) in [(&self.third, "post:third"), (&self.fourth, "post:fourth")] {
            line.write(of).await?;
            line.pull(writer).await?;
            assert!(line.holes().await?.is_empty(), "{of}");
            writer.pull(line).await?;
            assert!(writer.holes().await?.is_empty(), "the writer, after {of}");
        }
        Ok(())
    }
}

/// A merge that carries the record of a dropped one settles with its rival
/// as any other does: when each pulls the other once, both have one head.
async fn settles_in_one_round<S: PeerSpace>(
    env: Peer<S, Session>,
    profile: &Peer<S>,
    stands: Stands,
) -> Result<()> {
    let lines = lines(profile, env, stands).await?;
    lines.carrying().await?;
    let (one, x) = (&lines.one, &lines.x);
    let heads = [one.head(), x.head()];
    at_once(one, x).await?;
    assert_eq!(one.head(), x.head(), "one round settles them");
    let stood = heads[usize::from(stands == Stands::Other)];
    assert_eq!(one.head(), stood, "on the greater, with no merge minted");

    one.write("post:after").await?;
    lines.meet(one).await
}

#[dialog_common::test]
async fn it_settles_a_merge_that_carries_a_record_in_one_round() -> Result<()> {
    for stands in [Stands::Carrier, Stands::Other] {
        let (env, profile) = test_session_with_peer().await;
        settles_in_one_round(env, &profile, stands).await?;
    }
    Ok(())
}

/// Two processes at one branch each keep the record of a merge it dropped,
/// and the one that saves last keeps the other's too.
async fn keeps_what_another_process_keeps<S: PeerSpace>(
    env: Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let lines = lines(profile, env, Stands::Other).await?;
    let (one, two, b) = (&lines.one, &lines.two, &lines.b);
    one.write("post:a").await?;
    b.write("post:b").await?;
    at_once(one, b).await?;
    // `one` is about to drop its merge, and waits.
    let waiting = one.branch.pull(Download::MinimalRanges).from(&b.branch);
    let waiting = waiting.prepare(&one.env).await?;

    two.branch.refresh(&two.env).await?;
    two.pull(b).await?;
    two.write("post:two").await?;
    b.write("post:b2").await?;
    at_once(two, b).await?;
    let dropped = two.head();
    lines.third.pull(two).await?;
    two.pull(b).await?;
    assert_eq!(two.head(), b.head(), "`two` drops its merge");

    let lost = waiting.commit(&one.env).await;
    assert!(
        matches!(
            &lost,
            Err(PullError::Publish(PublishError::VersionMismatch { .. }))
        ),
        "{lost:?}"
    );

    // `two` starts again, so it knows what the cell holds alone.
    let two = Line::open(
        session!(profile, lines.tags[1].as_bytes()),
        &lines.repo,
        "a",
        profile,
    )
    .await?;
    two.write("post:after").await?;
    let tree = two.branch.revision().expect("a head").tree;
    let history = TreeHistory::from_root(two.branch.subject(), tree.hash(), &two.env);
    assert!(
        history.revision_record(&dropped).await?.is_some(),
        "its next revision carries the merge `two` dropped"
    );
    lines.third.write("post:third").await?;
    lines.third.pull(&two).await?;
    assert!(lines.third.holes().await?.is_empty());
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_record_another_process_keeps() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    keeps_what_another_process_keeps(env, &profile).await
}

/// A commit built on a merge its writer has dropped, which then merges with
/// the head that won, names the merge, and carries its record and the one
/// the merge carried.
async fn merges_past_a_dropped_base<S: PeerSpace>(
    env: Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let lines = lines(profile, env, Stands::Other).await?;
    lines.carrying().await?;
    let (one, two, x) = (&lines.one, &lines.two, &lines.x);
    two.branch.refresh(&two.env).await?;
    let merge = two.head();
    one.pull(x).await?;
    assert_ne!(one.head(), merge, "`one` drops the merge `two` stands at");

    let title = Fact {
        the: "post/title".parse()?,
        of: "post:two".parse()?,
        is: Value::String("body".to_string()),
    };
    let commit = two.branch.commit(stream::iter([Instruction::Assert(
        title,
        Cardinality::Many,
    )]));
    let made: Result<_, CommitError> = commit.merge().perform(&two.env).await;
    made?;
    assert!(
        two.holes().await?.is_empty(),
        "the merge with the head that won"
    );
    lines.meet(two).await
}

#[dialog_common::test]
async fn it_carries_the_record_of_a_dropped_merge_a_commit_was_built_on() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    merges_past_a_dropped_base(env, &profile).await
}

/// A process that lost a race to another under its own identity, which
/// dropped the merge both stood at, carries the record when it tries again.
async fn carries_after_a_lost_race<S: PeerSpace>(
    env: Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let lines = lines(profile, env, Stands::Other).await?;
    lines.carrying().await?;
    let again = Line::open(
        session!(profile, lines.tags[0].as_bytes()),
        &lines.repo,
        "a",
        profile,
    )
    .await?;
    lines.one.pull(&lines.x).await?;
    assert_ne!(again.head(), lines.one.head());
    again.write("post:again").await?;
    lines.meet(&again).await
}

#[dialog_common::test]
async fn it_carries_the_record_after_a_lost_race() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    carries_after_a_lost_race(env, &profile).await
}

/// An environment that answers no read of a branch's head while `shut`.
struct Gated<'a, Env> {
    inner: &'a Env,
    shut: AtomicBool,
}

#[dialog_capability::provider]
impl<Env> Provider<Resolve> for Gated<'_, Env>
where
    Env: Provider<Resolve> + ConditionalSync,
{
    async fn execute(
        &self,
        effect: Capability<Resolve>,
    ) -> Result<Option<Edition<Vec<u8>>>, MemoryError> {
        while effect.cell() == "revision" && self.shut.load(Ordering::SeqCst) {
            pending!();
        }
        effect.perform(self.inner).await
    }
}

/// The same, where the other process drops the merge while this one reads
/// where the branch stands: at the head it finds, it has the record.
async fn carries_after_a_head_moved_while_read<S: PeerSpace>(
    env: Peer<S, Session>,
    profile: &Peer<S>,
) -> Result<()> {
    let lines = lines(profile, env, Stands::Other).await?;
    lines.carrying().await?;
    let again = Line::open(
        session!(profile, lines.tags[0].as_bytes()),
        &lines.repo,
        "a",
        profile,
    )
    .await?;
    let gated = Gated {
        inner: &again.env,
        shut: AtomicBool::new(true),
    };
    {
        let catching = again.branch.catch_up(&gated);
        pin_mut!(catching);
        assert!(poll!(&mut catching).is_pending(), "it waits for the head");
        lines.one.pull(&lines.x).await?;
        gated.shut.store(false, Ordering::SeqCst);
        catching.await?;
    }
    assert_eq!(again.head(), lines.one.head());
    again.write("post:again").await?;
    lines.meet(&again).await
}

#[dialog_common::test]
async fn it_carries_the_record_of_a_merge_dropped_while_it_read_the_head() -> Result<()> {
    let (env, profile) = test_session_with_peer().await;
    carries_after_a_head_moved_while_read(env, &profile).await
}

/// The cases above on the filesystem provider. Native only: the filesystem
/// provider is the native one; the browser runs the other.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_the_records_on_the_filesystem() -> Result<()> {
    for case in 0..6 {
        let seed = Seed::new(20 + case);
        let root = tempfile::tempdir()?;
        let (env, profile) = seeded_on_the_filesystem(&seed, root.path()).await?;
        match case {
            0 => settles_in_one_round(env, &profile, Stands::Carrier).await?,
            1 => settles_in_one_round(env, &profile, Stands::Other).await?,
            2 => keeps_what_another_process_keeps(env, &profile).await?,
            3 => merges_past_a_dropped_base(env, &profile).await?,
            4 => carries_after_a_lost_race(env, &profile).await?,
            _ => carries_after_a_head_moved_while_read(env, &profile).await?,
        }
    }
    Ok(())
}
