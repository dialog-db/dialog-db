//! A peer's head that claims to have seen commits which do not exist (#1890).
//!
//! Ann takes the head over, and the claim with it. When Bob publishes the
//! commits it named, she must read them, and so must everybody after her.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use super::*;

/// One course of events: how many commits the peer that lies makes, how many
/// of Bob's it claims to have seen, and how many Bob makes meanwhile.
#[derive(Clone, Copy, Debug)]
struct Course {
    ahead: usize,
    claims: u64,
    written: usize,
    /// Whether Ann writes before she reads Bob's commits, or after.
    ann_writes: bool,
}

/// What is lost in `course`, by who does not read it.
async fn lost<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    course: Course,
    disk: F,
) -> Result<Vec<String>> {
    let world = World::new(1).await?;
    let bob = world.replica("bob", disk().await?).await?;
    let ann = world.replica("ann", disk().await?).await?;
    let mallory = world.replica("mallory", disk().await?).await?;
    bob.write("base").await?;
    bob.push(0).await?;
    let origin = bob.branch.revision().context("a head")?.origin();
    ann.pull(0).await?;
    mallory.pull(0).await?;

    let theirs = mallory.write_all("mallory", course.ahead).await?;
    let lie = Lie {
        claims: course.claims,
        records: 0,
    };
    mallory.tell(lie, origin).await?;
    mallory.push(0).await?;
    ann.pull(0).await?;

    let bobs = bob.write_all("bob", course.written).await?;
    let anns = match course.ann_writes {
        true => ann.write_all("ann", 1).await?,
        false => Vec::new(),
    };
    bob.sync(0).await?;
    ann.sync(0).await?;
    bob.sync(0).await?;
    ann.sync(0).await?;

    let expected = all(&[&bobs, &anns, &theirs]);
    let mut lost = Vec::new();
    for (name, replica) in [("bob", &bob), ("ann", &ann)] {
        let notes = replica.notes().await?;
        for note in &expected {
            if !notes.contains(note) {
                lost.push(format!("{course:?}: {name} does not read {note}"));
            }
        }
    }
    Ok(lost)
}

async fn loses_nothing<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    let mut missing = Vec::new();
    for ahead in [2, 6] {
        for claims in [1, 2, 5, 50] {
            for written in [1, 2, 3] {
                for ann_writes in [true, false] {
                    let course = Course {
                        ahead,
                        claims,
                        written,
                        ann_writes,
                    };
                    missing.extend(lost(course, &disk).await?);
                }
            }
        }
    }
    assert!(missing.is_empty(), "{} lost: {missing:#?}", missing.len());
    Ok(())
}

#[dialog_common::test]
async fn it_reads_the_commits_a_peer_claimed_before_they_were_made() -> Result<()> {
    loses_nothing(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_reads_the_commits_a_peer_claimed_before_they_were_made`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_such_commits_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    loses_nothing(async || directory(&root).await).await
}
