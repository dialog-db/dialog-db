//! What a push asks its remote, by the shape of the replica that pushes.
//!
//! Each test counts the forked effects (the requests that reach the
//! remote) of one push, prints them, and asserts the number of existence
//! checks the push makes: a forked catalog get (a tree node) or a forked
//! blob read (a blob's bytes or a spilled value). A push that ships
//! everything it names from its own store asks nothing; a check is the
//! price of content held by reference.

use super::*;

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
    let inline = Manifest::default().inline_n as usize;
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
    assert_eq!(after, (0, 0), "a push after a fast-forward pull asks nothing");
    Ok(())
}

/// A replica that adopted the remote's head by root records an asset the
/// remote holds and the head no longer records (re-attaching bytes the
/// author detached), and pushes. The asset's bytes are held by reference.
#[dialog_common::test]
async fn it_counts_a_push_that_records_an_asset_held_by_reference(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1203);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;
    let payload: Vec<u8> = (0..30_000u32).map(|i| (i % 211) as u8).collect();
    let asset = devices
        .alice
        .asset(stream::iter(vec![Ok::<_, BlobError>(payload)]))
        .import()
        .perform(&devices.operator)
        .await?;
    devices
        .alice
        .transaction()
        .assert(asset.clone())
        .commit()
        .publish()
        .perform(&devices.operator)
        .await?;
    devices
        .alice
        .transaction()
        .retract(asset.clone())
        .commit()
        .publish()
        .perform(&devices.operator)
        .await?;
    devices.alice.push().perform(&devices.operator).await?;
    devices
        .bob
        .pull(crate::Download::MinimalRanges)
        .perform(&devices.env)
        .await?
        .context("the follower adopts the author's head")?;
    devices
        .bob
        .transaction()
        .assert(Asset::stored(*asset.hash(), asset.size()))
        .commit()
        .publish()
        .perform(&devices.env)
        .await?;
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let reattached = tally("asset held by reference", &devices.env);
    assert_eq!(
        reattached,
        (0, 0),
        "recording an asset the remote holds asks the remote nothing"
    );
    Ok(())
}
