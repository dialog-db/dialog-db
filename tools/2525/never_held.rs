async fn zz_never_held<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    // ZA: every head a 0.5 release or this one mints, at the first sync of a device.
    for (what, make) in [("level 0", true), ("level 0, region off", false)] {
        let world = World::new(1).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let fresh = world.replica("fresh", disk().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        let bytes = writer.signed(|head| { head.format = Fields::default(); if !make { head.region = false; head.count = None; } }).await?;
        writer.plant(bytes).await?;
        let pulled = fresh.pull(0).await;
        println!("ZA {what}: pull {:?}, notes {:?}", pulled.map(|head| head.is_some()).map_err(|e| e.to_string()), fresh.notes().await.map_err(|e| e.to_string()));
        fresh.write("ours").await?;
        println!("ZA {what}: push {:?}", fresh.push(0).await.map(|head| head.is_some()).map_err(|e| e.to_string()));
    }
    // ZB: another release's heads never read as damaged.
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    for (what, bytes) in of_other_releases(&writer).await? {
        writer.plant(bytes).await?;
        let fresh = world.replica(what, disk().await?).await?;
        fresh.write("ours").await?;
        let pulled = fresh.pull(0).await;
        assert!(!matches!(pulled, Err(PullError::DamagedHead { .. })), "{what} {pulled:?}");
        let push = fresh.branch.push().to(&fresh.remotes[0]).replacing_damaged_head().perform(&fresh.session).await;
        assert!(matches!(push, Err(ref e) if !matches!(e, PushError::DamagedHead { .. })), "{what} {push:?}");
        println!("ZB {what}: refused as another release's, both ways");
    }
    // ZC: the device holds all of the remote though it never pulled a thing new of it.
    for how in ["pulled the same head", "pushed the same head", "did nothing", "handle opened again", "unset and set"] {
        let world = World::new(2).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let other = world.replica("other", disk().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        writer.push(1).await?;
        other.pull(1).await?;
        match how {
            "pulled the same head" => { other.pull(0).await?; }
            "pushed the same head" => { other.push(0).await?; }
            "handle opened again" => { other.pull(0).await?; }
            "unset and set" => {
                other.branch.set_upstream(&other.remotes[0]).perform(&other.session).await?;
                other.pull(0).await?;
                other.branch.unset_upstream(&other.remotes[0]).perform(&other.session).await?;
                other.branch.set_upstream(&other.remotes[0]).perform(&other.session).await?;
            }
            _ => {}
        }
        writer.plant(vec![0xff; 40]).await?;
        let branch = if how == "handle opened again" {
            other.branch.subject().branch("main").open().perform(&other.session).await?
        } else { other.branch.clone() };
        let push = branch.push().to(&other.remotes[0]).perform(&other.session).await;
        println!("ZC {how}: push {:?}", push.map(|head| head.is_some()).map_err(|e| e.to_string().chars().take(60).collect::<String>()));
    }
    // ZD: a device joins while another pushes.
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    let mut told = 0;
    for at in 0..12 {
        let fresh = world.replica(&format!("fresh{at}"), disk().await?).await?;
        writer.write(&format!("w{at}")).await?;
        let (pushed, pulled) = futures_util::join!(writer.push(0), fresh.pull(0));
        pushed?;
        if pulled?.is_some() { told += 1; }
        fresh.write(&format!("f{at}")).await?;
        let (a, b) = futures_util::join!(writer.push(0), fresh.push(0));
        assert!(!matches!(a, Err(PushError::DamagedHead { .. })), "{a:?}");
        assert!(!matches!(b, Err(PushError::DamagedHead { .. })), "{b:?}");
        writer.pull(0).await?;
    }
    println!("ZD 12 joins beside a push: {told} got a head at once, none was told of damage");
    // ZE: the way out does nothing to a sound head.
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    let fresh = world.replica("fresh", disk().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    fresh.write("ours").await?;
    let before = fresh.stored().await?;
    let push = fresh.branch.push().to(&fresh.remotes[0]).replacing_damaged_head().perform(&fresh.session).await;
    assert!(matches!(push, Err(PushError::NonFastForward { .. })), "{push:?}");
    assert_eq!(fresh.stored().await?, before);
    // ... and told after a pull that set it aside, every kind.
    let kinds = damaged(&writer).await?.len();
    for at in 0..kinds {
        let world = World::new(1).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let fresh = world.replica("fresh", disk().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        let (what, bytes) = damaged(&writer).await?.swap_remove(at);
        writer.plant(bytes).await?;
        // A device with nothing: its push sends nothing.
        assert!(matches!(fresh.push(0).await, Ok(None)), "{what}");
        fresh.write("ours").await?;
        assert!(fresh.pull(0).await.is_err());
        let push = fresh.branch.push().to(&fresh.remotes[0]).replacing_damaged_head().perform(&fresh.session).await;
        assert!(push.is_ok(), "{what} {push:?}");
        assert_eq!(fresh.branch.heads_set_aside(), vec![], "{what}");
        // The writer brings back what was given up.
        writer.sync(0).await?;
        fresh.pull(0).await?;
        assert_eq!(fresh.notes().await?, ["base", "ours"], "{what}");
    }
    println!("ZE the way out: {kinds} kinds, and what was given up comes back with who holds it");
    Ok(())
}

#[dialog_common::test]
async fn zz_never_held_volatile() -> Result<()> { zz_never_held(volatile).await }

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn zz_never_held_disk() -> Result<()> {
    let root = tempfile::tempdir()?;
    zz_never_held(async || directory(&root).await).await
}

/// ZF: a pull from another branch of the same store.
#[dialog_common::test]
async fn zz_local() -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    writer.write("base").await?;
    let taker = writer.branch.subject().branch("taker").open().perform(&writer.session).await?;
    let early = writer.branch.subject().branch("early").open().perform(&writer.session).await?;
    let empty = writer.branch.subject().branch("empty").open().perform(&writer.session).await?;
    let from = |branch: &crate::Branch, of: &crate::Branch| (branch.clone(), of.clone());
    for (what, (branch, of)) in [("early", from(&early, &writer.branch)), ("empty", from(&taker, &empty))] {
        let pulled = branch.pull(Download::MinimalRanges).from(&of).perform(&writer.session).await;
        println!("ZF {what}: {:?}", pulled.map(|h| h.is_some()).map_err(|e| e.to_string()));
    }
    let mut head = writer.branch.revision().context("head")?;
    head.signature[3] ^= 1;
    println!("ZF reset to a damaged head: {:?}", writer.branch.reset(head).perform(&writer.session).await.map(|_| ()).map_err(|e| e.to_string()));
    for (what, branch) in [("never", &taker), ("early", &early)] {
        let pulled = branch.pull(Download::MinimalRanges).from(&writer.branch).perform(&writer.session).await;
        println!("ZF {what} from the damaged: {:?}", pulled.map(|h| h.is_some()).map_err(|e| e.to_string().chars().take(90).collect::<String>()));
    }
    Ok(())
}
