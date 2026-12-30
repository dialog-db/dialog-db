//! Programs of the review of `wip/2156-joined`, over the join with #1989.
#![allow(clippy::all)]
use super::*;
use crate::RepositoryExt as _;

/// R12: our head is of this release and our branch waits all the same: only
/// the record beside it says so. Our head is malformed, and the pull of a head
/// that is set aside mends it, or that of a sound one merges it. Do we still
/// wait, through this handle and one opened after?
async fn still_waits<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    for how in EVERY {
        for aside in [true, false] {
            for written in [true, false] {
                // Whether we wrote since the older head came: our head is
                // then a merge of ours, else the older one itself.
                let case = format!("{how:?}, set aside {aside}, ours beside {written}");
                let world = World::new(2).await?;
                let peer = world.replica("peer", disk().await?).await?;
                let us = world.replica("us", disk().await?).await?;
                let other = world.replica("other", disk().await?).await?;
                peer.write("base").await?;
                let base = peer.head()?.version();
                peer.push(0).await?;
                us.pull(0).await?;
                other.pull(0).await?;
                if written {
                    us.write("ours").await?;
                }
                assert!(!us.branch.needs_migration(&us.session).await?, "{case}: not yet");
                peer.write("theirs").await?;
                peer.publish_as_an_earlier_release(0).await?;
                us.pull(0).await?;
                assert_eq!(us.head()?.format.level()?, if written { MINTS } else { 0 }, "{case}");
                assert!(us.branch.needs_migration(&us.session).await?, "{case}: due");
                // Another replica leaves a head at the second remote.
                other.write("other").await?;
                if aside {
                    other.forget(base, Forged::Gone).await?;
                    us.forget(base, Forged::Gone).await?;
                    other.malform(how).await?;
                }
                other.push(1).await?;
                us.malform(how).await?;
                let before = us.branch.needs_migration(&us.session).await?;
                let stood = us.head()?.version();
                // As the next process does: the handle that minted a head
                // remembers its context, and finds nothing to mend.
                let mut us = us;
                us.reopen().await?;
                let pulled = us.pull(1).await;
                let moved = us.head()?.version() != stood;
                let after = us.branch.needs_migration(&us.session).await?;
                let space = us.session.space("notes".to_string()).open();
                let again = space.perform(&us.session).await?;
                let again = again.branch(us.branch.name().to_string()).open().perform(&us.session).await?;
                let anew = again.needs_migration(&us.session).await?;
                println!("R12 {case}: pull {}, set aside {}, moved {moved}; due before {before}, after {after}, through a new handle {anew}",
                    match &pulled { Ok(_) => "ok".into(), Err(error) => format!("{error}") }, us.branch.heads_set_aside().len());
                assert!(before && after && anew, "{case}: the wait is kept");
                us.branch.migrate().perform(&us.session).await?;
                assert!(!us.branch.needs_migration(&us.session).await?, "{case}: done");
                // #2525 refuses a damaged head this device never synced with.
                match us.pull(1).await {
                    Err(error) if aside && written => assert!(error.to_string().contains("is damaged"), "{case}: {error}"),
                    pulled => { pulled?; }
                }
                assert!(!us.branch.needs_migration(&us.session).await?, "{case}: once");
                us.write("later").await?;
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn zz_a_recorded_wait_outlives_a_mended_head() -> Result<()> {
    still_waits(volatile).await
}

#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn zz_a_recorded_wait_outlives_a_mended_head_on_disk() -> Result<()> {
    let root = tempfile::tempdir()?;
    still_waits(async || directory(&root).await).await
}
