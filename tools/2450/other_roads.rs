// For the end of dialog-repository/src/repository/branch/damaged_tests.rs,
// with `use crate::RepositoryMemoryExt as _;`.
/// R17: what becomes of a head without its format where it is not fetched.
async fn zz_other_roads<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    let level = |head: Option<Revision>| head.map(|head| head.format.level());
    // Told by a watch.
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    let other = world.replica("other", disk().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    other.pull(0).await?;
    writer.write("theirs").await?;
    writer.push(0).await?;
    let sent = writer.forged(|head| head.format = Fields::default())?;
    writer.plant(sent.clone()).await?;
    let stored = writer.stored().await?;
    let told = other.remotes[0]
        .observe(crate::RemoteEdition {
            content: serde_ipld_dagcbor::from_slice(&stored.content)?,
            version: stored.version,
        })
        .perform(&other.session)
        .await;
    println!("R17 told by a watch: {:?}", told.map_err(|error| error.to_string()));

    // A push that did not ask meets it.
    other.write("ours").await?;
    let pushed = other.branch.push().assuming_upstream().perform(&other.session).await;
    println!("R17 push without asking: {:?}", pushed.map(|_| ()).map_err(|error| error.to_string()));
    println!("R17 the remote is as it was: {}", other.stored().await?.content == sent);
    other.sync(0).await?;
    println!("R17 after a sync: {:?}, level {:?}, stored level {:?}", other.notes().await?, level(other.branch.revision()),
        Revision::read(&other.stored().await?.content)?.format.level());
    writer.sync(0).await?;
    println!("R17 the writer: {:?}, level {:?}", writer.notes().await?, level(writer.branch.revision()));

    // The head of a branch on this replica, copied by 0.5.0.
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    writer.write("base").await?;
    let head: Revision = serde_ipld_dagcbor::from_slice(&writer.forged(|head| head.format = Fields::default())?)?;
    let copy = writer.branch.subject().branch("copy").open().perform(&writer.session).await?;
    copy.reset(head.clone()).perform(&writer.session).await.map(|_| ()).unwrap_or_else(|error| println!("R17 reset refused: {error}"));
    if copy.revision().is_none() {
        copy.reset(head).perform_unchecked(&writer.session).await?;
    }
    println!("R17 a local copy: level {:?}, needs {:?}", level(copy.revision()), copy.needs_migration(&writer.session).await);
    writer.write("more").await?;
    writer.branch.set_upstream(copy.clone()).perform(&writer.session).await?;
    let pulled = writer.branch.pull(Download::Everything).from(&copy).perform(&writer.session).await;
    println!("R17 a pull from it: {:?}", pulled.map(|_| ()).map_err(|error| error.to_string()));
    Ok(())
}

#[dialog_common::test]
async fn zz_roads() -> Result<()> {
    zz_other_roads(volatile).await
}
