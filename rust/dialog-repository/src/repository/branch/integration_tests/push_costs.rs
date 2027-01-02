//! What a push asks its remote, by the shape of the replica that pushes.
//!
//! Each test counts the forked effects (the requests that reach the
//! remote) of one push, prints them, and asserts the number of existence
//! checks the push makes: a forked catalog get (a tree node) or a forked
//! blob read (a blob's bytes or a spilled value). A push that ships
//! everything it names from its own store asks nothing; a check is the
//! price of content held by reference.

use super::*;
use dialog_search_tree::Manifest as TreeManifest;

/// The forked effects of the last push, by name, and its existence
/// checks: tree nodes, then blobs.
fn tally<P>(label: &str, env: &Counting<P>) -> (u64, u64) {
    let mut nodes = 0;
    let mut blobs = 0;
    let mut forked = 0;
    for (name, count) in env.snapshot() {
        if !name.contains("Fork<") {
            continue;
        }
        forked += count;
        if name.contains("archive::Get") {
            nodes += count;
        }
        if name.contains("blob::Read") {
            blobs += count;
        }
        eprintln!("push-cost {label}: {count} x {name}");
    }
    eprintln!("push-cost {label}: total {forked}, node checks {nodes}, blob checks {blobs}");
    (nodes, blobs)
}

/// A first push of a full replica, then a small write and a large one
/// with a blob and a spilled value: none asks the remote whether it holds
/// anything.
#[dialog_common::test]
async fn it_counts_a_first_push_and_the_writes_of_a_full_replica(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repository, branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "cost-full").await?;
    let env = Counting::new(operator.clone());
    for batch in 0..4 {
        branch
            .commit(stream::iter(residents(batch)))
            .perform(&operator)
            .await?;
    }
    env.reset();
    branch.push().perform(&env).await?;
    let first = tally("first push", &env);

    branch
        .commit(stream::iter(vec![named("user:small", "Small")]))
        .perform(&operator)
        .await?;
    env.reset();
    branch.push().perform(&env).await?;
    let small = tally("full small", &env);

    for batch in 4..6 {
        branch
            .commit(stream::iter(residents(batch)))
            .perform(&operator)
            .await?;
    }
    Blob::import(stream::iter(vec![Ok(b"full replica blob".repeat(64))]))
        .write((&branch).into())
        .perform(&operator)
        .await?;
    let inline = TreeManifest::default().inline_n as usize;
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "doc/body".parse()?,
                of: "doc:large".parse()?,
                is: Value::String("l".repeat(inline + 1)),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    env.reset();
    branch.push().perform(&env).await?;
    let large = tally("full large", &env);

    assert_eq!(first, (0, 0), "a first push asks the remote nothing");
    assert_eq!(small, (0, 0), "a small write asks the remote nothing");
    assert_eq!(large, (0, 0), "a large write asks the remote nothing");
    Ok(())
}

/// A replica that adopted the remote's head by root, a small write and a
/// large one: neither asks the remote anything.
#[dialog_common::test]
async fn it_counts_the_writes_of_a_lazy_replica(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1201);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;
    devices.name("user:bob", "Bob").await?;
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let small = tally("lazy small", &devices.env);
    for batch in 4..6 {
        devices
            .bob
            .commit(stream::iter(residents(batch)))
            .perform(&devices.env)
            .await?;
    }
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let large = tally("lazy large", &devices.env);
    assert_eq!(small, (0, 0), "a small write asks the remote nothing");
    assert_eq!(large, (0, 0), "a large write asks the remote nothing");
    Ok(())
}

/// A replica that pulled the remote's head whole, a fast-forward, then
/// writes a little and pushes: it holds every block and asks nothing.
#[dialog_common::test]
async fn it_counts_a_push_after_a_fast_forward_pull(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1202);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;
    devices.move_upstream("user:alice", "Alice", 4..6).await?;
    devices
        .bob
        .pull(crate::Download::Everything)
        .perform(&devices.env)
        .await?
        .context("the pull fast-forwards")?;
    devices.name("user:bob", "Bob").await?;
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let after = tally("after a fast-forward pull", &devices.env);
    assert_eq!(
        after,
        (0, 0),
        "a push after a fast-forward pull asks nothing"
    );
    Ok(())
}

/// A replica that pushed its merge over S3 and then, by a pull, took
/// another replica's merge of the same writes in its place (#1490).
struct Dropped {
    /// The repository both replicas are of.
    subject: dialog_capability::Did,
    /// The replica whose merge was dropped, and what it performs through.
    branch: Branch,
    env: Counting<Peer<VolatileSpace, dialog_peer::Session>>,
    /// The remote's branch, which stands at the dropped merge.
    remote: crate::ConnectedBranch,
    /// The peer the replicas are of, held for the test.
    _profile: Peer<VolatileSpace>,
}

/// [`Dropped`] over `s3`, where each of the two replicas wrote what
/// `writes` gives for it before both merged.
async fn dropped(s3: &S3Address, writes: impl Fn(usize) -> Vec<Instruction>) -> Result<Dropped> {
    let (operator, profile) = test_session_with_peer().await;
    let (repo, _) = setup_repo_with_s3_remote(&operator, &profile, s3, "cost-dropped").await?;
    let remote = connect("shared", s3_site_address(s3), repo.did(), &operator)
        .await?
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    let mut replicas = Vec::new();
    for (at, name) in ["one", "two"].into_iter().enumerate() {
        let session = profile
            .session(name.as_bytes())
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let branch = repo.branch(name).open().perform(&session).await?;
        branch
            .commit(stream::iter(writes(at)))
            .perform(&session)
            .await?;
        let written = branch.revision().expect("a write");
        replicas.push((branch, session, written));
    }
    // Each merges what the other wrote, at the same moment.
    for (at, from) in [(0, 1), (1, 0)] {
        let theirs = repo
            .branch(format!("written-{from}"))
            .open()
            .perform(&operator)
            .await?;
        theirs
            .reset(replicas[from].2.clone())
            .perform(&operator)
            .await?;
        let (branch, session, _) = &replicas[at];
        branch
            .pull(crate::Download::MinimalRanges)
            .from(&theirs)
            .perform(session)
            .await?;
    }
    replicas.sort_by_key(|(branch, ..)| branch.revision().expect("a merge").version());
    let (greater, ..) = replicas.pop().expect("two replicas");
    let (lesser, session, _) = replicas.pop().expect("two replicas");
    let env = Counting::new(session);
    lesser.push().to(&remote).perform(&env).await?;
    lesser
        .pull(crate::Download::MinimalRanges)
        .from(&greater)
        .perform(&env)
        .await?;
    assert_eq!(
        lesser.revision(),
        greater.revision(),
        "our merge is dropped"
    );
    Ok(Dropped {
        subject: repo.did(),
        branch: lesser,
        env,
        remote,
        _profile: profile,
    })
}

/// The push after a pull that dropped our merge ([`Dropped`]) lands with
/// one read of the remote's head and one write of it, and asks the remote
/// nothing, as the push of a write does.
#[dialog_common::test]
async fn it_counts_a_push_after_our_merge_was_dropped(s3: S3Address) -> Result<()> {
    let Dropped {
        branch,
        env,
        remote,
        ..
    } = &dropped(&s3, |at| {
        vec![named(&format!("user:{at}"), &format!("{at}"))]
    })
    .await?;

    let heads = |env: &Counting<_>| {
        let of = |kind: &str| -> u64 {
            env.snapshot()
                .iter()
                .filter(|(name, _)| name.contains("Fork<") && name.contains(kind))
                .map(|(_, count)| count)
                .sum()
        };
        (of("memory::Resolve"), of("memory::Publish"))
    };
    env.reset();
    branch.push().to(remote).perform(env).await?;
    assert_eq!(tally("after our merge was dropped", env), (0, 0));
    let dropped = heads(env);

    branch
        .commit(stream::iter(vec![named("user:three", "three")]))
        .perform(env)
        .await?;
    env.reset();
    branch.push().to(remote).perform(env).await?;
    assert_eq!(tally("of a write", env), (0, 0));
    assert_eq!(dropped, heads(env), "as the push of a write");
    assert_eq!(dropped, (1, 1), "one read of the head, one write");
    Ok(())
}

/// The remote holds the whole of the head that such a push leaves it, not
/// only what the dropped merge had ([`Dropped`]): a device that shares no
/// storage with the replicas takes every block and blob of it from the
/// remote, and reads every write, after the push of the other's merge and
/// after the next.
#[dialog_common::test]
async fn it_leaves_the_remote_whole_after_our_merge_was_dropped(s3: S3Address) -> Result<()> {
    let written = |at: usize| -> Vec<Instruction> {
        let spilled = "a value too long to stand in a leaf ".repeat(400);
        (0..4)
            .flat_map(|batch| residents(at * 4 + batch))
            .chain([named(
                &format!("user:long-{at}"),
                &format!("{at} {spilled}"),
            )])
            .collect()
    };
    let Dropped {
        subject,
        branch,
        env,
        remote,
        ..
    } = &dropped(&s3, written).await?;

    for (more, expected) in [(0, 602), (1, 603)] {
        if more > 0 {
            branch
                .commit(stream::iter(vec![named("user:three", "three")]))
                .perform(env)
                .await?;
        }
        branch.push().to(remote).perform(env).await?;
        let (operator, reader) = remote_reader(&s3, subject).await?;
        assert_eq!(reader.revision(), branch.revision());
        reader
            .download(crate::Download::Everything)
            .perform(&operator)
            .await?;
        let read = reader
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(read.len(), expected);
    }
    Ok(())
}
