//! Heads a replica cannot use, put on a remote by a peer (#1864).
//!
//! Anyone who may write to a remote can put any bytes where its head is. A
//! damaged or forged head must not stop the replicas that sync with the
//! remote; a head another release wrote must not be replaced by one that
//! cannot read it.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use base58::ToBase58 as _;
use dialog_capability::identity::{Fields, READS_UP_TO};
use dialog_capability::{Capability, Fork, Provider};
use dialog_common::ConditionalSync;
use dialog_corpus::DialogCorpusError;
use dialog_corpus::history::{Context, EDITION_CEILING, Edition};
use dialog_effects::authority::Attest;
use dialog_effects::memory::{self, MemoryError, Publish, Resolve};
use dialog_peer::PeerSpace;
use ipld_core::ipld::Ipld;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};

#[cfg(not(target_arch = "wasm32"))]
use super::twin_tests::directory;
use super::twin_tests::{Disk, Replica, World, volatile};
use crate::helpers::Counting;
use crate::repository::memory::RepositoryMemoryExt as _;
use crate::repository::remote::Examined;
use crate::{
    Damage, Download, FetchRemoteBranchError, HeadSetAside, Observation, PullError, PushError,
    RemoteEdition, RemoteSite, Revision, TreeReference, Upstream, UpstreamBranch,
};

impl<S: PeerSpace> Replica<S> {
    /// What the remote holds as its head.
    pub(super) async fn stored(&self) -> Result<memory::Edition<Vec<u8>>> {
        let connection = self.remotes[0].repository().connection(&self.session);
        self.remotes[0]
            .upstream()
            .resolve()
            .effect
            .perform(&connection)
            .await?
            .context("the remote has a head")
    }

    /// Put `bytes` where the remote's head is.
    pub(super) async fn plant(&self, bytes: Vec<u8>) -> Result<()> {
        let when = self.stored().await?.version;
        let head = self.branch.revision().context("a head")?;
        let connection = self.remotes[0].repository().connection(&self.session);
        self.remotes[0]
            .upstream()
            .publish(head)
            .capability
            .publish(bytes, Some(when))
            .perform(&connection)
            .await?;
        Ok(())
    }

    /// This replica's head with `edit` made to it and signed again.
    async fn signed(&self, edit: impl FnOnce(&mut Revision)) -> Result<Vec<u8>> {
        let mut head = self.branch.revision().context("a head")?;
        edit(&mut head);
        head.signature = Attest::new(head.payload()).perform(&self.session).await?;
        encoded(&head)
    }

    /// This replica's head with `edit` made to it, under the signature it had.
    fn forged(&self, edit: impl FnOnce(&mut Revision)) -> Result<Vec<u8>> {
        let mut head = self.branch.revision().context("a head")?;
        edit(&mut head);
        encoded(&head)
    }

    /// This replica's head as stored, with `edit` made to its fields.
    fn reshaped(&self, edit: impl FnOnce(&mut Vec<(String, Ipld)>)) -> Result<Vec<u8>> {
        let stored = self.forged(|_| {})?;
        let Ipld::Map(fields) = serde_ipld_dagcbor::from_slice(&stored)? else {
            anyhow::bail!("a head is a map");
        };
        let mut fields: Vec<_> = fields.into_iter().collect();
        edit(&mut fields);
        Ok(serde_ipld_dagcbor::to_vec(&Ipld::Map(
            fields.into_iter().collect(),
        ))?)
    }
}

fn encoded(head: &Revision) -> Result<Vec<u8>> {
    Ok(serde_ipld_dagcbor::to_vec(head)?)
}

/// Heads no release writes, made from `peer`'s.
pub(super) async fn damaged<S: PeerSpace>(
    peer: &Replica<S>,
) -> Result<Vec<(&'static str, Vec<u8>)>> {
    let whole = peer.forged(|_| {})?;
    Ok(vec![
        ("no bytes", Vec::new()),
        ("bytes that are not cbor", vec![0xff; 40]),
        ("a head cut short", whole[..whole.len() / 2].to_vec()),
        ("a text", serde_ipld_dagcbor::to_vec("a head")?),
        (
            "a head without a tree",
            peer.reshaped(|fields| fields.retain(|(name, _)| name != "tree"))?,
        ),
        (
            "an edition that is a text",
            peer.reshaped(|fields| {
                for (name, value) in fields {
                    if name == "edition" {
                        *value = Ipld::String("one".into());
                    }
                }
            })?,
        ),
        (
            "a signature that does not hold",
            peer.forged(|head| head.signature[7] ^= 1)?,
        ),
        ("no signature", peer.forged(|head| head.signature.clear())?),
        (
            "a signature cut short",
            peer.forged(|head| head.signature.truncate(63))?,
        ),
        (
            "a tree its writer did not sign",
            peer.forged(|head| head.tree = TreeReference::from([7; 32]))?,
        ),
        (
            "an edition no history reaches",
            peer.signed(|head| head.edition = Edition::new(EDITION_CEILING))
                .await?,
        ),
        (
            "both kinds of context",
            peer.signed(|head| head.context = Some(Context::new()))
                .await?,
        ),
        (
            "a count of none",
            peer.signed(|head| head.count = Some(0)).await?,
        ),
        (
            "format fields that do not read",
            peer.signed(|head| head.format = Fields::from_bytes(vec![0x01, 0x05]))
                .await?,
        ),
    ])
}

/// Heads another release could write, made from `peer`'s.
async fn of_other_releases<S: PeerSpace>(
    peer: &Replica<S>,
) -> Result<Vec<(&'static str, Vec<u8>)>> {
    let past = Fields::at_level(READS_UP_TO + 1);
    let p256 = [[0x80, 0x24, 0x02].as_slice(), &[5; 32]].concat();
    let p256 = format!("did:key:z{}", p256.to_base58());
    Ok(vec![
        (
            "a newer level",
            peer.signed(|head| head.format = past.clone()).await?,
        ),
        (
            "a newer level, signed over what this release does not know",
            peer.forged(|head| head.format = past.clone())?,
        ),
        (
            "a newer level in a head that does not decode",
            peer.reshaped(|fields| {
                fields.retain(|(name, _)| name != "tree" && name != "format");
                fields.push(("format".into(), Ipld::Bytes(past.as_bytes().to_vec())));
            })?,
        ),
        (
            "a critical field",
            peer.signed(|head| head.format = Fields::from_bytes(vec![0x03, 0x01, 0x01]))
                .await?,
        ),
        (
            "a field beside the others",
            peer.reshaped(|fields| {
                fields.push(("digest".into(), Ipld::Bytes(vec![1; 32])));
                for (name, value) in fields {
                    if name == "signature" {
                        *value = Ipld::Bytes(vec![1; 64]);
                    }
                }
            })?,
        ),
        (
            "a key of another kind",
            peer.reshaped(|fields| {
                for (name, value) in fields {
                    if name == "issuer" {
                        *value = Ipld::String(p256.clone());
                    }
                }
            })?,
        ),
        (
            "an issuer of another DID method",
            peer.reshaped(|fields| {
                for (name, value) in fields {
                    if name == "issuer" {
                        *value = Ipld::String("did:web:example.com".into());
                    }
                }
            })?,
        ),
    ])
}

/// What a replica does when it meets a damaged head.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meets {
    /// It pulls and pushes, as a sync does.
    Syncing,
    /// It pushes without having pulled.
    Pushing,
    /// It pushes onto the head it last knew, not asking for the remote's.
    Assuming,
}

/// A replica, a writer with a commit nobody else took, and a peer that then
/// put a damaged head over it: the replica goes on, and every commit is read
/// by both in the end.
async fn goes_on<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    let many = {
        let world = World::new(1).await?;
        let peer = world.replica("peer", disk().await?).await?;
        peer.write("base").await?;
        damaged(&peer).await?.len()
    };
    for at in 0..many {
        for meets in [Meets::Syncing, Meets::Pushing, Meets::Assuming] {
            let world = World::new(1).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let us = world.replica("us", disk().await?).await?;
            writer.write("base").await?;
            writer.push(0).await?;
            us.pull(0).await?;
            writer.write("theirs").await?;
            writer.push(0).await?;
            let (what, bytes) = damaged(&writer).await?.swap_remove(at);
            let case = format!("{what}, {meets:?}");
            writer.plant(bytes).await?;

            us.write("ours").await?;
            let head = us.branch.revision();
            if meets == Meets::Syncing {
                let pulled = us.pull(0).await;
                assert!(matches!(pulled, Ok(None)), "{case}: {pulled:?}");
                assert_eq!(us.branch.revision(), head, "{case}: the head stays");
                assert_eq!(us.branch.heads_set_aside().len(), 1, "{case}: reported");
                us.pull(0).await?;
                assert_eq!(us.branch.heads_set_aside().len(), 1, "{case}: once");
            }
            let pushed = match meets {
                Meets::Assuming => {
                    let remote = &us.remotes[0];
                    let remote = remote.repository().branch(remote.name());
                    let remote = remote.open().perform(&us.session).await?;
                    us.branch
                        .push()
                        .to(&remote)
                        .assuming_upstream()
                        .perform(&us.session)
                        .await
                }
                _ => us.push(0).await,
            };
            assert!(pushed.is_ok(), "{case}: the push lands: {pushed:?}");
            assert_eq!(us.branch.heads_set_aside(), vec![], "{case}: settled");
            let stored = us.stored().await?.content;
            assert_eq!(Revision::read(&stored).ok(), head, "{case}: it is ours");

            writer.sync(0).await?;
            us.sync(0).await?;
            for replica in [&writer, &us] {
                assert_eq!(
                    replica.notes().await?,
                    ["base", "ours", "theirs"],
                    "{case}: no commit is gone"
                );
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_goes_on_past_a_damaged_head() -> Result<()> {
    goes_on(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_goes_on_past_a_damaged_head` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_goes_on_past_a_damaged_head_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    goes_on(async || directory(&root).await).await
}

/// A head another release wrote is refused by pull and push, however little
/// of it this release can read, and neither changes the remote or the
/// replica.
#[dialog_common::test]
async fn it_never_replaces_the_head_of_another_release() -> Result<()> {
    let refused = |error: &DialogCorpusError| {
        matches!(
            error,
            DialogCorpusError::NewerFormat { .. }
                | DialogCorpusError::UnknownField { .. }
                | DialogCorpusError::OtherRelease(_)
        )
    };
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let us = world.replica("us", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    us.pull(0).await?;
    us.write("ours").await?;
    let head = us.branch.revision();
    for (case, bytes) in of_other_releases(&writer).await? {
        writer.plant(bytes.clone()).await?;
        let pulled = us.pull(0).await;
        assert!(
            matches!(&pulled, Err(PullError::Fact(error)) if refused(error)),
            "{case}: {pulled:?}"
        );
        for assuming in [false, true] {
            let push = us.branch.push().to(&us.remotes[0]);
            let push = match assuming {
                true => push.assuming_upstream(),
                false => push,
            };
            let pushed = push.perform(&us.session).await;
            assert!(
                matches!(&pushed, Err(PushError::Fact(error)) if refused(error)),
                "{case}, assuming {assuming}: {pushed:?}"
            );
        }
        assert_eq!(us.stored().await?.content, bytes, "{case}: it stays");
        assert_eq!(us.branch.revision(), head, "{case}: and so does ours");
        assert_eq!(us.branch.heads_set_aside(), vec![], "{case}");
    }
    Ok(())
}

/// A replica that recorded a damaged head reads the remote again before it
/// replaces anything: a sound head there is not replaced.
#[dialog_common::test]
async fn it_reads_a_damaged_head_again_before_it_replaces_it() -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let us = world.replica("us", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    us.pull(0).await?;
    writer.write("theirs").await?;
    writer.push(0).await?;
    us.write("ours").await?;

    // As a read whose bytes were damaged on the way, by a release that
    // recorded any head that decodes.
    let remote = &us.remotes[0];
    let remote = remote.repository().branch(remote.name());
    let remote = remote.open().perform(&us.session).await?;
    let mut recorded = remote.cache().edition().context("a head")?.content;
    recorded.content.signature[7] ^= 1;
    remote
        .cache()
        .publish(recorded)
        .perform(&us.session)
        .await?;

    let before = us.stored().await?;
    let pushed = us
        .branch
        .push()
        .to(&us.remotes[0])
        .assuming_upstream()
        .perform(&us.session)
        .await;
    assert!(
        matches!(pushed, Err(PushError::NonFastForward { .. })),
        "{pushed:?}"
    );
    assert_eq!(us.stored().await?, before, "the sound head stays");
    Ok(())
}

/// A replica with nothing of its own to push puts its head back over a
/// damaged one its pull met, so that others can read the remote again; and
/// one with nothing at all takes nothing until then.
#[dialog_common::test]
async fn it_puts_back_what_a_damaged_head_took_away() -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let fresh = world.replica("fresh", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    let (_, bytes) = damaged(&writer).await?.swap_remove(1);
    writer.plant(bytes).await?;

    let pulled = fresh.pull(0).await;
    assert!(
        matches!(pulled, Err(PullError::DamagedHead { .. })),
        "{pulled:?}"
    );
    assert_eq!(fresh.branch.revision(), None);
    writer.sync(0).await?;
    fresh
        .branch
        .pull(Download::MinimalRanges)
        .from(&fresh.remotes[0])
        .perform(&fresh.session)
        .await?;
    assert_eq!(fresh.notes().await?, ["base"]);
    assert_eq!(fresh.branch.heads_set_aside(), vec![]);
    Ok(())
}

/// A pull whose read was damaged on the way notes the version that the sound
/// head at the remote has. A push that then reads it whole does not replace
/// it, however often it is made, and the next pull takes it and clears the
/// note. So does a release that reads what an older one set aside.
#[dialog_common::test]
async fn it_does_not_replace_a_sound_head_after_a_damaged_read() -> Result<()> {
    for writes in [true, false] {
        let world = World::new(1).await?;
        let writer = world.replica("writer", volatile().await?).await?;
        let us = world.replica("us", volatile().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        us.pull(0).await?;
        writer.write("theirs").await?;
        writer.push(0).await?;
        if writes {
            us.write("ours").await?;
        }

        let before = us.stored().await?;
        let upstream = Upstream::from(UpstreamBranch::from(&us.remotes[0])).target();
        let aside = HeadSetAside {
            upstream: upstream.clone(),
            version: before.version.clone(),
            damage: Damage::Head,
            reason: "damaged on the way".into(),
        };
        us.branch
            .record_aside::<_, PullError>(&upstream, Some(aside), &us.session)
            .await?;

        for _ in 0..3 {
            let pushed = us.push(0).await;
            match writes {
                true => assert!(
                    matches!(pushed, Err(PushError::NonFastForward { .. })),
                    "{pushed:?}"
                ),
                false => assert!(pushed.is_ok(), "nothing to push: {pushed:?}"),
            }
            assert_eq!(us.stored().await?, before, "the sound head stays");
        }
        us.pull(0).await?;
        assert_eq!(us.branch.heads_set_aside(), vec![], "settled");
        assert!(us.notes().await?.contains(&"theirs".into()));
    }
    Ok(())
}

/// Damages what is read of a remote, under the version it has there.
struct Garbling<P> {
    inner: P,
    reads: AtomicUsize,
    how: fn(usize, &mut Vec<u8>),
}

#[dialog_capability::provider]
impl<P> Provider<Fork<RemoteSite, Resolve>> for Garbling<P>
where
    P: Provider<Fork<RemoteSite, Resolve>> + ConditionalSync,
{
    async fn execute(
        &self,
        fork: Fork<RemoteSite, Resolve>,
    ) -> Result<Option<memory::Edition<Vec<u8>>>, MemoryError> {
        let mut edition = fork.perform(&self.inner).await?;
        if let Some(edition) = &mut edition {
            (self.how)(self.reads.fetch_add(1, SeqCst), &mut edition.content);
        }
        Ok(edition)
    }
}

#[dialog_capability::provider]
impl<P: Provider<Publish> + ConditionalSync> Provider<Publish> for Garbling<P> {
    async fn execute(&self, effect: Capability<Publish>) -> Result<memory::Version, MemoryError> {
        effect.perform(&self.inner).await
    }
}

/// Two reads that found different bytes say nothing of the head there, in
/// whatever way each was damaged. Two that found the same say it is
/// damaged, and one sound read that it is not.
#[dialog_common::test]
async fn it_calls_a_head_damaged_only_where_two_reads_agree() -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    let examine = async |how| {
        let env = Garbling {
            inner: writer.session.clone(),
            reads: AtomicUsize::new(0),
            how,
        };
        let examined = writer.remotes[0].fetch().examine_twice(&env).await;
        (examined, env.reads.into_inner())
    };

    let flipped = examine(|read, bytes| bytes[10 + read] ^= 1).await;
    let cut = examine(|read, bytes| bytes.truncate(40 + read)).await;
    for (examined, reads) in [flipped, cut] {
        assert!(matches!(examined, Err(FetchRemoteBranchError::Fact(_))));
        assert_eq!(reads, 2);
    }
    let (examined, reads) = examine(|_, bytes| bytes.truncate(40)).await;
    assert!(matches!(examined, Ok(Examined::Damaged { .. })));
    assert_eq!(reads, 2);
    let (examined, reads) = examine(|read, bytes| {
        if read == 0 {
            bytes.truncate(40)
        }
    })
    .await;
    assert!(matches!(examined, Ok(Examined::Sound { .. })));
    assert_eq!(reads, 2);
    let (examined, reads) = examine(|_, _| ()).await;
    assert!(matches!(examined, Ok(Examined::Sound { .. })));
    assert_eq!(reads, 1, "a sound head is read once");
    Ok(())
}

/// A program still on 0.5.0 opens the store of `writer` and pushes: the head
/// it puts at the remote is `writer`'s without the format field. A replica that
/// never saw the remote gets every commit, and its push keeps them (#2441).
async fn reads_a_head_without_its_format<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", disk().await?).await?;
    let fresh = world.replica("fresh", disk().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    writer.write("theirs").await?;
    writer.push(0).await?;
    let sent = writer.forged(|head| head.format = Fields::default())?;
    assert_ne!(sent, writer.forged(|_| {})?, "a field was left out");
    writer.plant(sent).await?;

    fresh.pull(0).await?;
    assert_eq!(fresh.branch.heads_set_aside(), vec![]);
    assert_eq!(fresh.branch.revision(), writer.branch.revision());
    assert_eq!(fresh.notes().await?, ["base", "theirs"]);
    fresh.write("ours").await?;
    fresh.push(0).await?;
    assert_eq!(fresh.stored().await?.content, fresh.forged(|_| {})?);

    writer.sync(0).await?;
    assert_eq!(writer.notes().await?, ["base", "ours", "theirs"]);
    Ok(())
}

/// So is one that a watch of the remote delivers, or that lies in the store
/// itself, where 0.5.0 leaves it when it resets another branch to it.
#[dialog_common::test]
async fn it_takes_a_head_without_its_format_wherever_it_lies() -> Result<()> {
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    writer.write("base").await?;
    let head = writer.branch.revision().context("a head")?;
    let stripped = Revision {
        format: Fields::default(),
        ..head.clone()
    };
    assert_ne!(stripped, head, "a field was left out");

    let observed = writer.remotes[0].observe(RemoteEdition {
        content: stripped.clone(),
        version: memory::Version::from(&b"told"[..]),
    });
    let observed = observed.perform(&writer.session).await?;
    assert_eq!(observed, Observation::Advanced(head.clone()));

    let [copy, taker] = ["copy", "taker"].map(|name| writer.branch.subject().branch(name));
    let copy = copy.open().perform(&writer.session).await?;
    copy.reset(stripped.clone())
        .perform(&writer.session)
        .await?;
    assert_eq!(copy.revision(), Some(stripped), "it is as 0.5.0 left it");
    let taker = taker.open().perform(&writer.session).await?;
    let pulled = taker.pull(Download::MinimalRanges).from(&copy);
    pulled.perform(&writer.session).await?;
    assert_eq!(taker.revision(), Some(head));
    Ok(())
}

#[dialog_common::test]
async fn it_reads_a_head_an_older_release_copied() -> Result<()> {
    reads_a_head_without_its_format(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_reads_a_head_an_older_release_copied` pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_head_an_older_release_copied_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    reads_a_head_without_its_format(async || directory(&root).await).await
}

/// A replica that never held a head of the remote is told by its pull that the
/// one there is damaged, and its push does not replace it, whichever way it is
/// made: nothing would lead to what others pushed any more (#2441). One that
/// did hold a head does replace it, and then the first one syncs as usual.
async fn keeps_what_it_never_held<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    let many = {
        let world = World::new(1).await?;
        let peer = world.replica("peer", disk().await?).await?;
        peer.write("base").await?;
        damaged(&peer).await?.len()
    };
    for at in 0..many {
        let world = World::new(1).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let fresh = world.replica("fresh", disk().await?).await?;
        writer.write("base").await?;
        writer.push(0).await?;
        let (what, bytes) = damaged(&writer).await?.swap_remove(at);
        writer.plant(bytes).await?;
        let planted = writer.stored().await?;
        fresh.write("ours").await?;
        let head = fresh.branch.revision();

        for assuming in [false, true] {
            let push = fresh.branch.push().to(&fresh.remotes[0]);
            let push = match assuming {
                true => push.assuming_upstream(),
                false => push,
            };
            let pushed = push.perform(&fresh.session).await;
            assert!(
                matches!(pushed, Err(PushError::DamagedHead { .. })),
                "{what}, {assuming}: {pushed:?}"
            );
            assert_eq!(fresh.stored().await?, planted, "{what}: nothing written");
            // The second time after a pull.
            let pulled = fresh.pull(0).await;
            assert!(
                matches!(pulled, Err(PullError::DamagedHead { .. })),
                "{what}: {pulled:?}"
            );
            assert_eq!(fresh.branch.revision(), head, "{what}: the head stays");
            assert_eq!(fresh.branch.heads_set_aside().len(), 1, "{what}");
        }

        writer.sync(0).await?;
        fresh.sync(0).await?;
        writer.sync(0).await?;
        for replica in [&writer, &fresh] {
            assert_eq!(replica.notes().await?, ["base", "ours"], "{what}");
            assert_eq!(replica.branch.heads_set_aside(), vec![], "{what}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_does_not_replace_a_damaged_head_it_never_held() -> Result<()> {
    keeps_what_it_never_held(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_does_not_replace_a_damaged_head_it_never_held` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_does_not_replace_a_damaged_head_it_never_held_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    keeps_what_it_never_held(async || directory(&root).await).await
}

/// Where nobody holds what a damaged head led to, a push told to replace it
/// does. It does not replace a head that a later release wrote.
#[dialog_common::test]
async fn it_replaces_a_damaged_head_when_told_to() -> Result<()> {
    let replacing = async |fresh: &Replica<_>| {
        let push = fresh.branch.push().to(&fresh.remotes[0]);
        let push = push.replacing_damaged_head();
        push.perform(&fresh.session).await
    };
    let world = World::new(1).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let fresh = world.replica("fresh", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    fresh.write("ours").await?;

    let later = Fields::at_level(READS_UP_TO + 1);
    let later = writer.signed(|head| head.format = later).await?;
    writer.plant(later).await?;
    let planted = writer.stored().await?;
    let pushed = replacing(&fresh).await;
    assert!(matches!(pushed, Err(PushError::Fact(_))), "{pushed:?}");
    assert_eq!(fresh.stored().await?, planted, "nothing written");

    let (_, bytes) = damaged(&writer).await?.swap_remove(1);
    writer.plant(bytes).await?;
    assert_eq!(replacing(&fresh).await?, fresh.branch.revision());
    let next = world.replica("next", volatile().await?).await?;
    next.pull(0).await?;
    assert_eq!(next.notes().await?, ["ours"]);
    Ok(())
}

/// A damaged head a replica cannot put right stops its sync with that remote
/// alone: it reads and saves, and a sync with every remote it follows gets
/// from the other one, and gives to it.
#[dialog_common::test]
async fn it_syncs_with_the_other_remotes_beside_a_damaged_head() -> Result<()> {
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let fresh = world.replica("fresh", volatile().await?).await?;
    writer.write("base").await?;
    writer.push(0).await?;
    writer.push(1).await?;
    let (_, bytes) = damaged(&writer).await?.swap_remove(1);
    writer.plant(bytes).await?;
    let planted = writer.stored().await?;
    for remote in &fresh.remotes {
        let follows = fresh.branch.set_upstream(remote);
        follows.perform(&fresh.session).await?;
    }

    let pulled = fresh.branch.pull(Download::MinimalRanges);
    let pulled = pulled.perform(&fresh.session).await;
    let Err(PullError::Partial { landed, unreached }) = pulled else {
        panic!("the damaged head is told: {pulled:?}");
    };
    assert!(landed.is_some(), "the sound one is taken");
    assert!(
        matches!(&unreached[..], [(_, PullError::DamagedHead { .. })]),
        "{unreached:?}"
    );
    fresh.write("ours").await?;
    assert_eq!(fresh.notes().await?, ["base", "ours"]);

    let pushed = fresh.branch.push().perform(&fresh.session).await;
    let Err(PushError::Partial { pushed, unreached }) = pushed else {
        panic!("the damaged head is told: {pushed:?}");
    };
    assert_eq!(pushed.as_deref(), fresh.branch.revision().as_ref());
    assert!(
        matches!(&unreached[..], [(_, PushError::DamagedHead { .. })]),
        "{unreached:?}"
    );
    assert_eq!(fresh.stored().await?, planted, "nothing written there");
    writer.pull(1).await?;
    assert_eq!(writer.notes().await?, ["base", "ours"]);
    Ok(())
}

/// What a branch asks of a remote it never synced with is what it asked
/// before a damaged head there was refused: a first push to a remote with
/// nothing in it lands, and the next replica reads it; and of a damaged head
/// no more is read, and nothing is sent.
#[dialog_common::test]
async fn it_asks_no_more_of_a_remote_it_never_synced_with() -> Result<()> {
    // Every request to the remote, and those for its head.
    let asked = |env: &Counting<_>| {
        let counts = env.snapshot();
        let of = |what: &str| -> u64 {
            let sent = counts
                .iter()
                .filter(|(name, _)| name.contains("fork::Fork"));
            sent.filter(|(name, _)| name.contains(what))
                .map(|(_, count)| count)
                .sum()
        };
        (of(""), of("memory::Resolve"), of("memory::Publish"))
    };
    let world = World::new(1).await?;
    let first = world.replica("first", volatile().await?).await?;
    let env = Counting::new(first.session.clone());
    let pull = first.branch.pull(Download::MinimalRanges);
    let pulled = pull.from(&first.remotes[0]).perform(&env).await?;
    assert_eq!(pulled, None, "there is nothing there");
    assert_eq!(asked(&env), (1, 1, 0), "a pull of nothing");

    first.write("base").await?;
    env.reset();
    let push = first.branch.push().to(&first.remotes[0]);
    assert_eq!(push.perform(&env).await?, first.branch.revision());
    let (_, read, written) = asked(&env);
    assert_eq!((read, written), (1, 1), "a first push");
    let second = world.replica("second", volatile().await?).await?;
    second.sync(0).await?;
    assert_eq!(second.notes().await?, ["base"]);

    let (_, bytes) = damaged(&first).await?.swap_remove(1);
    first.plant(bytes).await?;
    let fresh = world.replica("fresh", volatile().await?).await?;
    fresh.write("ours").await?;
    let env = Counting::new(fresh.session.clone());
    let pull = fresh.branch.pull(Download::MinimalRanges);
    let pulled = pull.from(&fresh.remotes[0]).perform(&env).await;
    assert!(
        matches!(pulled, Err(PullError::DamagedHead { .. })),
        "{pulled:?}"
    );
    assert_eq!(asked(&env), (1, 1, 0), "a pull of a damaged head");
    env.reset();
    let push = fresh.branch.push().to(&fresh.remotes[0]);
    let pushed = push.perform(&env).await;
    assert!(
        matches!(pushed, Err(PushError::DamagedHead { .. })),
        "{pushed:?}"
    );
    assert_eq!(asked(&env), (2, 2, 0), "a push over a damaged head");
    Ok(())
}
