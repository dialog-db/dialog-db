//! A peer's head that claims to have seen commits which do not exist (#1890).
//!
//! Ann takes the head over, and the claim with it. When Bob publishes the
//! commits it named, she must read them, and so must everybody after her.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use dialog_corpus::DialogCorpusError;
use dialog_corpus::history::History as _;
use dialog_search_tree::Manifest;

use super::super::malformed_tests::Forged;
use super::*;
use crate::ClaimSetAside;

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

/// A claim that is not believed is reported, with the head that makes it, who
/// signed that head, and how far it is believed: Mallory's, where Ann merges
/// it, and Ann's own where she took it over before she had anything to merge.
/// Once a sound head stands there it is reported no more.
#[dialog_common::test]
async fn it_reports_the_claims_it_sets_aside() -> Result<()> {
    for follows in [false, true] {
        let case = format!("Ann follows Mallory first: {follows}");
        let world = World::new(1).await?;
        let bob = world.replica("bob", volatile().await?).await?;
        let mut ann = world.replica("ann", volatile().await?).await?;
        let mallory = world.replica("mallory", volatile().await?).await?;
        bob.write("base").await?;
        bob.push(0).await?;
        let base = bob.branch.revision().context("a head")?.version();
        ann.pull(0).await?;
        mallory.pull(0).await?;
        mallory.write_all("mallory", 4).await?;
        let lie = Lie {
            claims: 3,
            records: 0,
        };
        mallory.tell(lie, base.origin).await?;
        mallory.push(0).await?;
        if follows {
            ann.pull(0).await?;
            assert_eq!(ann.branch.claims_set_aside(), vec![], "{case}: not checked");
        }
        ann.write("ann").await?;
        if follows {
            mallory.write("more").await?;
            mallory.push(0).await?;
        }
        let ours = ann.branch.revision().context("a head")?;
        let theirs = mallory.branch.revision().context("a head")?;
        ann.pull(0).await?;

        let mut heads = vec![theirs];
        if follows {
            heads.insert(0, ours);
        }
        let upstream = ann.branch.claims_set_aside();
        let upstream = upstream.first().context("a report")?.upstream.clone();
        let expected: Vec<_> = (heads.iter())
            .map(|head| ClaimSetAside {
                upstream: upstream.clone(),
                head: head.version(),
                issuer: head.issuer.clone(),
                claimed: Version::new(base.origin, Edition::new(3)),
                believed: Some(base),
            })
            .collect();
        assert_eq!(ann.branch.claims_set_aside(), expected, "{case}");
        ann.reopen().await?;
        assert_eq!(ann.branch.claims_set_aside(), expected, "{case}: kept");

        ann.push(0).await?;
        assert_eq!(ann.branch.claims_set_aside(), vec![], "{case}: replaced");
        bob.write("bob").await?;
        bob.sync(0).await?;
        ann.pull(0).await?;
        assert_eq!(ann.branch.claims_set_aside(), vec![], "{case}: settled");
        assert!(ann.notes().await?.contains(&"bob".into()), "{case}");
    }
    Ok(())
}

/// A replica whose head only claims to have seen the head at a remote does not
/// replace that head: the push is refused, and the remote stays as it is.
#[dialog_common::test]
async fn it_does_not_push_over_a_head_it_only_claims_to_have_seen() -> Result<()> {
    for written in 1..=3 {
        let case = format!("{written} commits");
        let world = World::new(2).await?;
        let bob = world.replica("bob", volatile().await?).await?;
        let ann = world.replica("ann", volatile().await?).await?;
        let mallory = world.replica("mallory", volatile().await?).await?;
        bob.write("base").await?;
        bob.push(0).await?;
        bob.push(1).await?;
        let origin = bob.branch.revision().context("a head")?.origin();
        // Ann has been in sync with the second remote, and learns of Mallory's
        // head at the first.
        ann.pull(1).await?;
        mallory.pull(0).await?;
        mallory.write_all("mallory", 5).await?;
        let lie = Lie {
            claims: 4,
            records: 0,
        };
        mallory.tell(lie, origin).await?;
        mallory.push(0).await?;
        ann.pull(0).await?;

        let bobs = bob.write_all("bob", written).await?;
        bob.push(1).await?;
        let stored = bob.branch.revision().context("a head")?;
        let pushed = ann.push(1).await;
        assert!(
            matches!(pushed, Err(PushError::NonFastForward { .. })),
            "{case}: {pushed:?}"
        );
        let fresh = world.replica("fresh", volatile().await?).await?;
        fresh.pull(1).await?;
        assert_eq!(fresh.branch.revision(), Some(stored), "{case}");

        ann.sync(1).await?;
        fresh.pull(1).await?;
        for note in &bobs {
            assert!(fresh.notes().await?.contains(note), "{case}: {note}");
        }
    }
    Ok(())
}

/// What is retracted stays so where the claim to have seen it was given up in
/// an earlier merge than the one that brings it: the head that gave it up says
/// so, to whoever builds on it, and no longer once the writer's own head came.
#[dialog_common::test]
async fn it_keeps_a_retraction_past_the_merge_that_gives_its_claim_up() -> Result<()> {
    for only in [false, true] {
        let case = format!("the writer's only commit: {only}");
        let world = World::new(4).await?;
        let bob = world.replica("bob", volatile().await?).await?;
        let mut ann = world.replica("ann", volatile().await?).await?;
        let carol = world.replica("carol", volatile().await?).await?;
        let peer = world.replica("peer", volatile().await?).await?;
        let mut dan = world.replica("dan", volatile().await?).await?;
        let mut eve = world.replica("eve", volatile().await?).await?;
        let first = if only { &carol } else { &bob };
        first.write("base").await?;
        first.push(0).await?;
        for replica in [&carol, &eve, &bob] {
            replica.pull(0).await?;
        }
        bob.write("x").await?;
        let version = bob.branch.revision().context("a head")?.version();
        bob.push(1).await?;
        peer.pull(1).await?;
        peer.write("peer").await?;
        peer.forget(version, Forged::Gone).await?;
        peer.push(2).await?;

        // Ann takes the claim over, retracts what it is of, and gives it up as
        // she merges Carol.
        ann.pull(2).await?;
        ann.retract("x").await?;
        assert_eq!(ann.notes().await?, ["base", "peer"], "{case}");
        carol.write("carol").await?;
        carol.push(0).await?;
        ann.pull(0).await?;

        // Dan takes her head as it is, and Eve merges it.
        ann.push(3).await?;
        dan.pull(3).await?;
        eve.write("eve").await?;
        eve.pull(3).await?;
        for (who, replica, expected) in [
            ("ann", &mut ann, &["base", "carol", "peer"][..]),
            ("dan", &mut dan, &["base", "carol", "peer"][..]),
            ("eve", &mut eve, &["base", "carol", "eve", "peer"][..]),
        ] {
            let case = format!("{case}, {who}");
            assert_eq!(replica.notes().await?, expected, "{case}");
            assert!(replica.region().await?.context.gave_up(), "{case}");
            replica.reopen().await?;
            replica.pull(1).await?;
            assert_eq!(replica.notes().await?, expected, "{case}");
            let context = replica.region().await?.context;
            assert!(!context.gave_up(), "{case}: nothing is left to say");
        }
    }
    Ok(())
}

/// A record that its writer did not sign, or of a later format, vouches for no
/// claim. Where a peer puts one for a commit that the writer has yet to make,
/// that commit is read all the same, whether the claim comes with it or not.
#[dialog_common::test]
async fn it_believes_no_claim_for_a_record_nobody_can_check() -> Result<()> {
    for later in [false, true] {
        for claims in [false, true] {
            for ann_writes in [false, true] {
                let case = format!("later: {later}, claims: {claims}, writes: {ann_writes}");
                let world = World::new(1).await?;
                let bob = world.replica("bob", volatile().await?).await?;
                let ann = world.replica("ann", volatile().await?).await?;
                let mallory = world.replica("mallory", volatile().await?).await?;
                bob.write("base").await?;
                bob.push(0).await?;
                ann.pull(0).await?;
                mallory.pull(0).await?;
                bob.write("bob").await?;
                let version = bob.branch.revision().context("a head")?.version();
                let history = bob.branch.history(&bob.session);
                let record = history.revision_record(&version).await?;
                let mut record = record.context("a record")?;
                match later {
                    true => record.format += 1,
                    false => record.signature[7] ^= 1,
                }

                mallory.write_all("mallory", 4).await?;
                if claims {
                    let lie = Lie {
                        claims: version.edition.value(),
                        records: 0,
                    };
                    mallory.tell(lie, version.origin).await?;
                }
                let planted = record.entries(&Manifest::default())?.entries;
                mallory.replant(planted, vec![]).await?;
                mallory.push(0).await?;
                if ann_writes {
                    ann.write("first").await?;
                }
                ann.pull(0).await?;
                ann.write("ann").await?;
                bob.sync(0).await?;
                ann.sync(0).await?;
                let notes = ann.notes().await?;
                assert!(notes.contains(&"bob".into()), "{case}: {notes:?}");
                bob.sync(0).await?;
                let notes = bob.notes().await?;
                assert!(notes.contains(&"bob".into()), "{case}: {notes:?}");
            }
        }
    }
    Ok(())
}

/// A head that descends from a commit whose record is of a later format is
/// another release's to read. A pull that merges is refused, and leaves
/// nothing out. A replica that has already taken such a head over goes on.
#[dialog_common::test]
async fn it_refuses_a_head_that_descends_from_a_record_of_a_later_format() -> Result<()> {
    for follows in [false, true] {
        let world = World::new(1).await?;
        let later = world.replica("later", volatile().await?).await?;
        let peer = world.replica("peer", volatile().await?).await?;
        let ann = world.replica("ann", volatile().await?).await?;
        later.write("base").await?;
        later.push(0).await?;
        if !follows {
            ann.pull(0).await?;
            ann.write("ann").await?;
        }
        later.write("later").await?;
        let version = later.branch.revision().context("a head")?.version();
        later.forget(version, Forged::LaterFormat).await?;
        later.push(0).await?;
        peer.pull(0).await?;
        peer.write("peer").await?;
        peer.push(0).await?;
        if follows {
            ann.pull(0).await?;
            ann.write("ann").await?;
            assert_eq!(ann.notes().await?, ["ann", "base", "later", "peer"]);
            ann.push(0).await?;
            continue;
        }
        let head = ann.branch.revision();
        let pulled = ann.pull(0).await;
        assert!(
            matches!(
                pulled,
                Err(PullError::Fact(DialogCorpusError::OtherRelease(_)))
            ),
            "{pulled:?}"
        );
        assert_eq!(ann.branch.revision(), head);
        assert_eq!(ann.branch.claims_set_aside(), vec![]);
    }
    Ok(())
}

/// Checking what the heads claim takes no round trip of its own, however many
/// writers they name: the records are asked for together, beside what the merge
/// reads. That holds for the first merge after following a head, which asks for
/// a record of every writer, and the next one asks for that of the one who
/// wrote.
#[dialog_common::test]
async fn it_checks_the_claims_of_many_writers_in_the_round_trips_of_a_merge() -> Result<()> {
    for writers in [1, 12] {
        let world = World::new(1).await?;
        let bob = world.replica("bob", volatile().await?).await?;
        let ann = world.replica("ann", volatile().await?).await?;
        let mut others = Vec::new();
        for at in 1..writers {
            others.push(world.replica(&format!("w{at}"), volatile().await?).await?);
        }
        let notes: Vec<_> = (0..1_000)
            .map(|at| note(&format!("{at}-{}", "x".repeat(150))))
            .collect::<Result<_>>()?;
        let commit = bob.branch.commit(stream::iter(notes));
        commit.perform(&bob.session).await?;
        bob.push(0).await?;
        for (at, other) in others.iter().enumerate() {
            other.pull(0).await?;
            other.write(&format!("w{at}")).await?;
            other.push(0).await?;
        }
        ann.pull(0).await?;

        let env = Counting::new(ann.session.clone());
        for (round, most) in [("first", 3), ("next", 1)] {
            ann.write(&format!("ann {round}").replace(' ', "-")).await?;
            bob.pull(0).await?;
            bob.write(&format!("bob-{round}")).await?;
            bob.push(0).await?;
            env.reset();
            let pull = ann.branch.pull(Download::MinimalRanges);
            let pull = pull.from(&ann.remotes[0]).perform(&env);
            let (merged, trips) = env.rounds(Order::Together, pull).await;
            merged?.context("the pull merges")?;
            let took = trips.len();
            assert!(took <= most, "{writers} writers, {round}: {took} trips");
            ann.push(0).await?;
        }
        assert_eq!(ann.branch.claims_set_aside(), vec![]);
    }
    Ok(())
}

/// A pull that meets a commit of this replica's own again, after it followed a
/// peer that built on it, knows that it was made. It asks its tree for no
/// record of it: what it reads is what tells two writers with one key apart.
#[dialog_common::test]
async fn it_asks_for_no_record_of_its_own_commit() -> Result<()> {
    let world = World::seeded(1890, 2).await?;
    let ann = world.replica("ann", volatile().await?).await?;
    let bob = world.replica("bob", volatile().await?).await?;
    let notes: Vec<_> = (0..1_000)
        .map(|at| note(&format!("{at}-{}", "x".repeat(150))))
        .collect::<Result<_>>()?;
    let commit = bob.branch.commit(stream::iter(notes));
    commit.perform(&bob.session).await?;
    bob.push(0).await?;
    ann.pull(0).await?;
    ann.write("ann").await?;
    ann.push(1).await?;
    bob.pull(1).await?;
    bob.push(0).await?;
    let more: Vec<_> = (0..1_000)
        .map(|at| note(&format!("{at}-{}", "y".repeat(150))))
        .collect::<Result<_>>()?;
    let commit = bob.branch.commit(stream::iter(more)).canonicalize();
    commit.perform(&bob.session).await?;
    bob.push(1).await?;
    ann.pull(1).await?;

    let env = Counting::new(ann.session.clone());
    let pull = ann.branch.pull(Download::MinimalRanges);
    let pull = pull.from(&ann.remotes[0]).perform(&env);
    let (pulled, trips) = env.rounds(Order::Together, pull).await;
    pulled?;
    assert_eq!(trips, [2], "the reads of each trip");
    assert_eq!(ann.branch.claims_set_aside(), vec![]);
    Ok(())
}
