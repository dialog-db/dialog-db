//! Heads whose context, kept in their tree, no head writes (#1864).
//!
//! A replica adopts a head by its root without reading that context, so the
//! head of a replica that did nothing wrong can carry one. What the head has
//! seen is then worked out from its signed records, and the first merge made
//! with it holds a sound context again.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_capability::identity::{Fields, MINTS};
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{
    Edition, History as _, Origin, RECORD_SIGNING_DOMAIN, Region, TreeHistory, Version, Watermark,
    region_in,
};
use dialog_corpus::{
    ArchiveDelta, CONTEXT_KEY_TAG, Datum, DialogCorpusError, Fact, Instruction, Key, State, Value,
    context_entry, context_key, fact_index_keys,
};
use dialog_effects::authority::Attest;
use dialog_peer::PeerSpace;
use dialog_peer::helpers::test_session_with_peer;
use futures_util::stream;
use ipld_core::ipld::Ipld;
use std::collections::BTreeMap;

use super::context::region_agrees;
#[cfg(not(target_arch = "wasm32"))]
use super::twin_tests::directory;
use super::twin_tests::{Disk, Replica, World, note, noted, volatile};
use crate::helpers::{Counting, Order, test_repo};
use crate::repository::archive::{erased, persist};
use crate::{
    CommitError, Download, Index, PublishRemoteBranchError, PullError, PushError,
    RepositoryMemoryExt as _, Revision, TreeReference,
};

/// What is wrong with the context a head keeps.
#[derive(Clone, Copy, Debug)]
pub(super) enum Malformed {
    /// More revisions than the edition leaves room for.
    Count,
    /// A key that names no origin.
    Key,
    /// No entry for the writer of the head.
    Missing,
}

pub(super) const EVERY: [Malformed; 3] = [Malformed::Count, Malformed::Key, Malformed::Missing];

impl<S: PeerSpace> Replica<S> {
    pub(super) fn head(&self) -> Result<Revision> {
        self.branch.revision().context("a head")
    }

    fn tree(&self) -> Result<Index> {
        let root = NodeHash::from(*self.head()?.tree.hash());
        Ok(Index::at(self.branch.subject(), root))
    }

    /// Make this replica's head one whose tree has `insert` and lacks
    /// `delete`, signed again.
    pub(super) async fn replant(
        &self,
        insert: Vec<(Key, State<Datum>)>,
        delete: Vec<Key>,
    ) -> Result<()> {
        let store = erased(&self.session);
        let mut edited = self.tree()?.edit();
        for key in delete {
            edited = edited.delete(&key, &store).await?;
        }
        for (key, entry) in insert {
            edited = edited.insert(key, entry, &store).await?;
        }
        let mut delta = ArchiveDelta::zero();
        let edited = edited.persist(delta.nodes())?;
        persist(&self.branch.subject(), &mut delta, &self.session).await?;
        let mut head = self.head()?;
        head.tree = TreeReference::from(*edited.root().as_bytes());
        head.signature = Attest::new(head.payload()).perform(&self.session).await?;
        let reset = self.branch.reset(head);
        reset.perform_unchecked(&self.session).await?;
        Ok(())
    }

    /// Make this replica's head one an earlier release minted: at format
    /// level 0, signed again.
    async fn as_of_an_earlier_release(&self) -> Result<()> {
        let mut head = self.head()?;
        head.format = Fields::at_level(0);
        head.signature = Attest::new(head.payload()).perform(&self.session).await?;
        let reset = self.branch.reset(head);
        reset.perform_unchecked(&self.session).await?;
        Ok(())
    }

    /// Push this replica's head to `remote` as an earlier release would have
    /// minted it, and keep it here as it is.
    async fn publish_as_an_earlier_release(&self, remote: usize) -> Result<()> {
        self.push(remote).await?;
        let mut head = self.head()?;
        head.format = Fields::at_level(0);
        head.signature = Attest::new(head.payload()).perform(&self.session).await?;
        let remote = &self.remotes[remote];
        remote.fetch().perform(&self.session).await?;
        // As that release did: this one publishes no head that waits.
        let there = remote.repository().connection(&self.session);
        remote.upstream().publish(head).perform(&there).await?;
        Ok(())
    }

    /// Give this replica's head a context no head writes.
    pub(super) async fn malform(&self, how: Malformed) -> Result<()> {
        let watermark = Watermark {
            edition: Edition::new(3),
            count: 9,
        };
        let (key, entry) = context_entry(&Origin::from([0xEE; 32]), &watermark);
        match how {
            Malformed::Count => self.replant(vec![(key, entry)], vec![]).await,
            Malformed::Key => {
                let key = Key::from([[CONTEXT_KEY_TAG].as_slice(), &[0xEE; 7]].concat());
                self.replant(vec![(key, entry)], vec![]).await
            }
            Malformed::Missing => {
                let own = context_key(&self.head()?.origin());
                self.replant(vec![], vec![own]).await
            }
        }
    }

    /// Make the records of this replica's head not say what it has seen:
    /// `version` is one the head descends from.
    pub(super) async fn forget(&self, version: Version, how: Forged) -> Result<()> {
        let store = erased(&self.session);
        let tree = self.tree()?;
        let manifest = tree.manifest(&store).await?;
        let version = match how {
            Forged::OtherKey => self.head()?.version(),
            _ => version,
        };
        let history = TreeHistory::new(tree, store);
        let record = history.revision_record(&version).await?;
        let mut record = record.context("the head has the record")?;
        let gone = record.entries(&manifest)?.entries;
        let gone = gone.into_iter().map(|(key, _)| key).collect();
        let planted = match how {
            Forged::Gone => vec![],
            Forged::Unsigned => {
                record.signature[7] ^= 1;
                record.entries(&manifest)?.entries
            }
            Forged::OtherKey => {
                let mut other = record.clone();
                other.issuer = "did:web:example.com".into();
                other.parents = vec![];
                record.parents.push(other.version());
                assert_eq!(record.version(), version, "it stands where it stood");
                record.signature = Attest::new(record.payload()?)
                    .perform(&self.session)
                    .await?;
                let mut planted = record.entries(&manifest)?.entries;
                planted.extend(other.entries(&manifest)?.entries);
                planted
            }
            Forged::LaterField | Forged::LaterFormat => {
                let mut fields: BTreeMap<String, Ipld> =
                    serde_ipld_dagcbor::from_slice(&record.to_bytes()?)?;
                match how {
                    Forged::LaterField => fields.insert("later".into(), Ipld::Integer(1)),
                    _ => {
                        fields.remove("skips");
                        fields.insert("format".into(), Ipld::Integer(1))
                    }
                };
                // Signed as every record is, over all it holds.
                fields.insert("signature".into(), Ipld::Bytes(vec![]));
                let mut payload = RECORD_SIGNING_DOMAIN.to_vec();
                payload.extend(serde_ipld_dagcbor::to_vec(&fields)?);
                let signature = Attest::new(payload).perform(&self.session).await?;
                fields.insert("signature".into(), Ipld::Bytes(signature));
                let mut fact = record.to_fact(&version)?;
                fact.is = Value::Record(serde_ipld_dagcbor::to_vec(&fields)?);
                let (entity, attribute, _) = fact_index_keys(&fact, &manifest);
                let mut datum = Datum::for_fact(&fact);
                datum.version = Some(version);
                let added = State::Added(datum);
                vec![(entity, added.clone()), (attribute, added)]
            }
        };
        self.replant(planted, gone).await
    }

    pub(super) async fn region(&self) -> Result<Region> {
        Ok(region_in(&self.tree()?, &erased(&self.session)).await?)
    }

    pub(super) async fn retract(&self, of: &str) -> Result<()> {
        let fact = Fact {
            the: "note/body".parse()?,
            of: format!("note:{of}").parse()?,
            is: Value::String(of.into()),
        };
        self.branch
            .commit(stream::iter(vec![Instruction::Retract(fact)]))
            .perform(&self.session)
            .await?;
        Ok(())
    }

    /// This replica's head keeps nothing malformed.
    async fn is_sound_to_read(&self, case: &str) -> Result<()> {
        let malformed = self.region().await?.malformed;
        assert!(malformed.is_empty(), "{case}: {malformed:?}");
        Ok(())
    }

    /// This replica's head says what it has seen, and that is what its
    /// records say.
    async fn is_sound(&self, case: &str) -> Result<()> {
        let malformed = self.region().await?.malformed;
        assert!(malformed.is_empty(), "{case}: {malformed:?}");
        region_agrees(&self.branch, &self.session, case).await?;
        Ok(())
    }
}

/// What became of a record.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Forged {
    /// It is not there.
    Gone,
    /// One stands there that its writer did not sign.
    Unsigned,
    /// The newest one names a parent whose writer has a key of a kind this
    /// release cannot check.
    OtherKey,
    /// Another release wrote it, with a field this one does not know.
    LaterField,
    /// Another release wrote it, in a later format without a field this one
    /// needs.
    LaterFormat,
}

/// Records that are damaged.
const DAMAGED: [Forged; 2] = [Forged::Gone, Forged::Unsigned];

/// Records that another release may read.
const LATER: [Forged; 2] = [Forged::OtherKey, Forged::LaterFormat];

/// Which side of the merge retracted what both held.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Retracts {
    Us,
    Peer,
}

/// We and a peer hold a note, one of us retracts it, and we merge the peer's
/// head, whose context is malformed: the note stays retracted, and the next
/// replica reads a sound head and goes on from it. With few commits on each
/// side and with many, since the merge then runs differently.
async fn retraction_holds<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    for how in EVERY {
        for retracts in [Retracts::Us, Retracts::Peer] {
            for (ours, theirs) in [(1, 1), (1, 6), (6, 1), (6, 6)] {
                let case = format!("{how:?}, {retracts:?}, {ours} and {theirs}");
                let world = World::new(1).await?;
                let peer = world.replica("peer", disk().await?).await?;
                let us = world.replica("us", disk().await?).await?;
                let next = world.replica("next", disk().await?).await?;
                peer.write("gone").await?;
                peer.push(0).await?;
                us.pull(0).await?;
                next.pull(0).await?;
                match retracts {
                    Retracts::Us => us.retract("gone").await?,
                    Retracts::Peer => peer.retract("gone").await?,
                }
                let mut all = us.write_all("ours", ours).await?;
                all.extend(peer.write_all("theirs", theirs).await?);
                all.push("next".into());
                all.sort();
                peer.malform(how).await?;
                peer.push(0).await?;

                us.sync(0).await?;
                assert_eq!(us.branch.heads_set_aside(), vec![], "{case}");
                assert!(!us.notes().await?.contains(&"gone".into()), "{case}");
                us.is_sound(&case).await?;

                next.write("next").await?;
                next.sync(0).await?;
                next.is_sound(&case).await?;
                peer.sync(0).await?;
                for replica in [&next, &peer] {
                    assert_eq!(replica.notes().await?, all, "{case}");
                }
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_retraction_through_a_malformed_context() -> Result<()> {
    retraction_holds(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_keeps_a_retraction_through_a_malformed_context` pins
/// the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_retraction_through_a_malformed_context_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    retraction_holds(async || directory(&root).await).await
}

/// A replica that adopted a malformed head by its root, wrote on it and
/// pushed is stopped by it no more than those who pull from it, and what it
/// retracted stays so.
#[dialog_common::test]
async fn it_goes_on_from_a_malformed_head_it_adopted() -> Result<()> {
    for how in EVERY {
        for others in [1, 6] {
            let case = format!("{how:?}, {others}");
            let world = World::new(2).await?;
            let peer = world.replica("peer", volatile().await?).await?;
            let us = world.replica("us", volatile().await?).await?;
            let sound = world.replica("sound", volatile().await?).await?;
            peer.write("gone").await?;
            peer.push(0).await?;
            sound.pull(0).await?;
            peer.write("theirs").await?;
            peer.malform(how).await?;
            peer.push(0).await?;

            us.sync(0).await?;
            us.retract("gone").await?;
            us.write("ours").await?;
            us.push(0).await?;

            let mut all = sound.write_all("sound", others).await?;
            all.extend(["ours".into(), "theirs".into()]);
            all.sort();
            sound.push(1).await?;
            us.sync(1).await?;
            us.is_sound(&case).await?;
            sound.sync(0).await?;
            sound.is_sound(&case).await?;
            for replica in [&us, &sound] {
                assert_eq!(replica.branch.heads_set_aside(), vec![], "{case}");
                assert_eq!(replica.notes().await?, all, "{case}");
            }
        }
    }
    Ok(())
}

/// A malformed head whose records do not say what it has seen either is set
/// aside by a pull and replaced by a push.
#[dialog_common::test]
async fn it_sets_a_head_aside_that_nothing_tells_the_context_of() -> Result<()> {
    for (how, forged) in EVERY
        .into_iter()
        .flat_map(|how| DAMAGED.map(|forged| (how, forged)))
    {
        let case = format!("{how:?}, {forged:?}");
        let world = World::new(1).await?;
        let peer = world.replica("peer", volatile().await?).await?;
        let us = world.replica("us", volatile().await?).await?;
        peer.write("base").await?;
        let base = peer.head()?.version();
        peer.push(0).await?;
        us.pull(0).await?;
        us.write("ours").await?;
        let head = us.head()?;
        peer.write("theirs").await?;
        peer.forget(base, forged).await?;
        peer.malform(how).await?;
        peer.push(0).await?;

        let pulled = us.pull(0).await;
        assert!(matches!(pulled, Ok(None)), "{case}: {pulled:?}");
        assert_eq!(us.head()?, head, "{case}: the head stays");
        assert_eq!(us.branch.heads_set_aside().len(), 1, "{case}: reported");
        us.push(0).await?;
        assert_eq!(us.branch.heads_set_aside(), vec![], "{case}: settled");

        let next = world.replica("next", volatile().await?).await?;
        next.pull(0).await?;
        assert_eq!(next.head()?, head, "{case}: the remote holds ours");
        assert_eq!(next.notes().await?, ["base", "ours"], "{case}");
    }
    Ok(())
}

/// A replica that adopted a malformed head by its root, whose records do not
/// say what it has seen either, merges what others write and hands on a
/// sound context: it cannot set its own head aside. Whatever is wrong with
/// the record, down to an issuer whose key this release cannot check.
#[dialog_common::test]
async fn it_goes_on_from_an_adopted_head_nothing_tells_the_context_of() -> Result<()> {
    for how in EVERY {
        for forged in DAMAGED.into_iter().chain(LATER) {
            let case = format!("{how:?}, {forged:?}");
            let world = World::new(2).await?;
            let peer = world.replica("peer", volatile().await?).await?;
            let us = world.replica("us", volatile().await?).await?;
            let sound = world.replica("sound", volatile().await?).await?;
            sound.write("sound").await?;
            sound.push(1).await?;
            peer.write("base").await?;
            let base = peer.head()?.version();
            peer.write("theirs").await?;
            peer.forget(base, forged).await?;
            peer.malform(how).await?;
            peer.push(0).await?;

            us.sync(0).await?;
            us.write("ours").await?;
            us.sync(1).await?;
            let malformed = us.region().await?.malformed;
            assert!(malformed.is_empty(), "{case}: {malformed:?}");
            sound.write("more").await?;
            sound.sync(1).await?;
            us.sync(1).await?;
            for replica in [&us, &sound] {
                assert_eq!(replica.branch.heads_set_aside(), vec![], "{case}");
                let all = ["base", "more", "ours", "sound", "theirs"];
                assert_eq!(replica.notes().await?, all, "{case}");
            }
        }
    }
    Ok(())
}

/// A writer's note is retracted on one side of a merge, and the head we adopted
/// from a peer neither says that it had seen the writer nor holds a record that
/// tells: the note stays retracted. Ours to retract, before we adopt the head,
/// or the sound side's.
///
/// A merge of a head we have seen is left out: it brings nothing, so nothing
/// mends ours, and others set it aside until one of them writes.
async fn hidden_retraction_holds<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    let mut wrong = Vec::new();
    let cases = EVERY
        .into_iter()
        .flat_map(|how| DAMAGED.map(|forged| (how, forged)))
        .flat_map(|(how, forged)| {
            [Retracts::Us, Retracts::Peer].map(|retracts| (how, forged, retracts))
        });
    for (how, forged, retracts) in cases {
        for (ours, theirs) in [(1, 1), (1, 6), (6, 1), (6, 6)] {
            let case = format!("{how:?}, {forged:?}, {retracts:?}, {ours} and {theirs}");
            let world = World::new(2).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let peer = world.replica("peer", disk().await?).await?;
            let us = world.replica("us", disk().await?).await?;
            let sound = world.replica("sound", disk().await?).await?;
            writer.write("gone").await?;
            let hidden = writer.head()?.version();
            writer.push(0).await?;
            peer.pull(0).await?;
            sound.pull(0).await?;
            match retracts {
                Retracts::Us => peer.retract("gone").await?,
                Retracts::Peer => sound.retract("gone").await?,
            }
            peer.write("peer").await?;
            peer.forget(hidden, forged).await?;
            let entry = context_key(&hidden.origin);
            peer.replant(vec![], vec![entry]).await?;
            peer.malform(how).await?;
            peer.push(0).await?;

            us.pull(0).await?;
            let mut all = us.write_all("ours", ours).await?;
            all.extend(sound.write_all("theirs", theirs).await?);
            all.push("peer".into());
            all.sort();
            sound.push(1).await?;
            us.sync(1).await?;
            sound.sync(1).await?;
            us.sync(1).await?;
            for (name, replica) in [("us", &us), ("sound", &sound)] {
                let notes = replica.notes().await?;
                if notes != all {
                    wrong.push(format!("{case}: {name} reads {notes:?}, not {all:?}"));
                }
            }
        }
    }
    let count = wrong.len();
    assert!(wrong.is_empty(), "{count} wrong:\n{}", wrong.join("\n"));
    Ok(())
}

#[dialog_common::test]
async fn it_keeps_a_retraction_of_a_writer_the_adopted_head_hides() -> Result<()> {
    hidden_retraction_holds(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_keeps_a_retraction_of_a_writer_the_adopted_head_hides`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_keeps_a_retraction_of_a_hidden_writer_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    hidden_retraction_holds(async || directory(&root).await).await
}

/// A peer's head hides a writer, and holds no entry for its own. It does hold
/// one for us, as of its own edition, from which our next commit on it would be
/// derived as we count it. Our head reads as malformed all the same, and what
/// the hidden writer wrote and the peer retracted stays retracted.
async fn entry_of_ours_hides_nothing<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    let world = World::new(2).await?;
    let writer = world.replica("writer", disk().await?).await?;
    let peer = world.replica("peer", disk().await?).await?;
    let us = world.replica("us", disk().await?).await?;
    let sound = world.replica("sound", disk().await?).await?;
    writer.write("gone").await?;
    let hidden = writer.head()?.version();
    writer.push(0).await?;
    us.pull(0).await?;
    sound.pull(0).await?;
    us.write("ours").await?;
    us.push(0).await?;
    let origin = us.head()?.origin();
    peer.pull(0).await?;
    peer.retract("gone").await?;
    peer.forget(hidden, Forged::Gone).await?;
    let ours = Watermark {
        edition: peer.head()?.edition,
        count: 1,
    };
    let entry = context_entry(&origin, &ours);
    peer.replant(vec![entry], vec![context_key(&hidden.origin)])
        .await?;
    peer.malform(Malformed::Missing).await?;
    peer.push(0).await?;

    us.pull(0).await?;
    assert_eq!(us.head()?.version(), peer.head()?.version(), "adopted");
    us.write("after").await?;
    let region = us.region().await?;
    assert!(!region.malformed.is_empty(), "{region:?}");

    sound.write("sound").await?;
    sound.push(1).await?;
    us.sync(1).await?;
    sound.sync(1).await?;
    for replica in [&us, &sound] {
        assert_eq!(replica.notes().await?, ["after", "ours", "sound"]);
    }
    Ok(())
}

#[dialog_common::test]
async fn it_hides_no_writer_behind_an_entry_a_peer_made_up_for_us() -> Result<()> {
    entry_of_ours_hides_nothing(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_hides_no_writer_behind_an_entry_a_peer_made_up_for_us`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_hides_no_writer_behind_an_entry_made_up_for_us_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    entry_of_ours_hides_nothing(async || directory(&root).await).await
}

/// Two replicas take over in turn a head that hides a writer: the second one the
/// commit of the first. Each head still reads as malformed, and a third replica's
/// merge with the last of them brings back nothing that was retracted.
async fn hidden_through_takeovers<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for how in EVERY {
        for forged in DAMAGED {
            let case = format!("{how:?}, {forged:?}");
            let world = World::new(2).await?;
            let writer = world.replica("writer", disk().await?).await?;
            let peer = world.replica("peer", disk().await?).await?;
            let first = world.replica("first", disk().await?).await?;
            let second = world.replica("second", disk().await?).await?;
            let sound = world.replica("sound", disk().await?).await?;
            writer.write("gone").await?;
            let hidden = writer.head()?.version();
            writer.push(0).await?;
            peer.pull(0).await?;
            sound.pull(0).await?;
            peer.retract("gone").await?;
            peer.forget(hidden, forged).await?;
            let entry = context_key(&hidden.origin);
            peer.replant(vec![], vec![entry]).await?;
            peer.malform(how).await?;
            peer.push(0).await?;

            for (name, replica) in [("first", &first), ("second", &second)] {
                replica.pull(0).await?;
                replica.write(name).await?;
                let malformed = replica.region().await?.malformed;
                assert!(!malformed.is_empty(), "{case}: {name}");
                replica.push(0).await?;
            }

            sound.write("sound").await?;
            sound.push(1).await?;
            second.sync(1).await?;
            second.is_sound_to_read(&case).await?;
            sound.sync(1).await?;
            for replica in [&second, &sound] {
                let notes = replica.notes().await?;
                assert_eq!(notes, ["first", "second", "sound"], "{case}");
            }
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_hides_no_writer_through_two_takeovers() -> Result<()> {
    hidden_through_takeovers(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_hides_no_writer_through_two_takeovers` pins the same
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_hides_no_writer_through_two_takeovers_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    hidden_through_takeovers(async || directory(&root).await).await
}

/// A pull that sets a head aside mints a sound one on top of ours, where ours
/// is damaged too. That one is believed from then on, so it says that it has
/// seen a writer whom only the record of a retraction names, and the note that
/// was retracted stays so where a sound side still holds it.
async fn mended_head_tells<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    let cases = EVERY
        .into_iter()
        .flat_map(|how| DAMAGED.map(|forged| (how, forged)));
    for (how, forged) in cases {
        let case = format!("{how:?}, {forged:?}");
        let world = World::new(3).await?;
        let writer = world.replica("writer", disk().await?).await?;
        let peer = world.replica("peer", disk().await?).await?;
        let us = world.replica("us", disk().await?).await?;
        let sound = world.replica("sound", disk().await?).await?;
        writer.write("gone").await?;
        let hidden = writer.head()?.version();
        writer.push(0).await?;
        peer.pull(0).await?;
        sound.pull(0).await?;
        peer.retract("gone").await?;
        peer.write("peer").await?;
        peer.forget(hidden, forged).await?;
        let entry = context_key(&hidden.origin);
        peer.replant(vec![], vec![entry]).await?;
        peer.malform(how).await?;
        peer.push(0).await?;
        us.pull(0).await?;
        let kept = us.region().await?;
        let own = us.head()?.origin();
        assert!(
            !kept.malformed.is_empty() || kept.context.get(&own).is_none(),
            "{case}: adopted"
        );

        let other = world.replica("other", disk().await?).await?;
        other.pull(0).await?;
        other.write("other").await?;
        other.push(1).await?;
        us.write("ours").await?;
        us.pull(1).await?;
        assert_eq!(us.branch.heads_set_aside().len(), 1, "{case}");
        let region = us.region().await?;
        assert!(region.malformed.is_empty(), "{case}: {region:?}");
        assert!(region.context.observes(&hidden), "{case}: {region:?}");

        sound.write("theirs").await?;
        sound.push(2).await?;
        us.sync(2).await?;
        sound.sync(2).await?;
        for replica in [&us, &sound] {
            assert_eq!(replica.notes().await?, ["ours", "peer", "theirs"], "{case}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_names_a_hidden_writer_in_the_head_that_mends_a_damaged_one() -> Result<()> {
    mended_head_tells(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_names_a_hidden_writer_in_the_head_that_mends_a_damaged_one`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_names_a_hidden_writer_in_the_head_that_mends_one_on_a_filesystem_replica() -> Result<()>
{
    let root = tempfile::tempdir()?;
    mended_head_tells(async || directory(&root).await).await
}

/// The head that mends one an earlier release wrote is of this release, and
/// the rules that release stored are under it all the same: the branch still
/// waits for its migration, and a commit is refused and writes nothing.
async fn mended_head_awaits_migration<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for how in EVERY {
        let case = format!("{how:?}");
        let world = World::new(2).await?;
        let peer = world.replica("peer", disk().await?).await?;
        let us = world.replica("us", disk().await?).await?;
        let other = world.replica("other", disk().await?).await?;
        peer.write("base").await?;
        let base = peer.head()?.version();
        peer.write("theirs").await?;
        peer.forget(base, Forged::Gone).await?;
        peer.malform(how).await?;
        peer.push(0).await?;
        us.pull(0).await?;
        other.pull(0).await?;
        other.write("other").await?;
        other.push(1).await?;
        us.write("ours").await?;
        us.malform(how).await?;
        us.as_of_an_earlier_release().await?;
        let older = us.head()?.version();
        assert!(us.branch.needs_migration(&us.session).await?, "{case}");

        us.pull(1).await?;
        let mended = us.head()?;
        assert_ne!(mended.version(), older, "{case}: a head was minted");
        assert_eq!(mended.format.level()?, MINTS, "{case}: by us");
        us.is_sound_to_read(&case).await?;
        assert!(us.branch.needs_migration(&us.session).await?, "{case}");
        let write = us.branch.transaction().assert(noted("late")?);
        let refused = write.commit().publish().perform(&us.session).await;
        assert!(
            matches!(refused, Err(CommitError::NeedsMigration(_))),
            "{case}: {refused:?}"
        );
        assert_eq!(us.head()?, mended, "{case}: nothing is written");
    }
    Ok(())
}

#[dialog_common::test]
async fn it_waits_for_a_migration_under_a_head_that_mends_an_older_one() -> Result<()> {
    mended_head_awaits_migration(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_waits_for_a_migration_under_a_head_that_mends_an_older_one`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_waits_for_a_migration_under_a_mended_head_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    mended_head_awaits_migration(async || directory(&root).await).await
}

/// A head that waits for its migration is sent to no remote by hand either: one
/// an earlier release minted, and one minted over it here.
#[dialog_common::test]
async fn it_publishes_no_head_that_waits_for_its_migration() -> Result<()> {
    let world = World::new(1).await?;
    let us = world.replica("us", volatile().await?).await?;
    us.write("base").await?;
    us.push(0).await?;
    us.as_of_an_earlier_release().await?;
    let older = us.head()?;
    let raw = us.branch.commit(stream::empty()).allow_empty();
    let over = raw.perform(&us.session).await?;
    assert_ne!(over.format.level()?, 0);
    let remote = &us.remotes[0];
    let there = remote.fetch().perform(&us.session).await?;
    for head in [older, over] {
        let refused = remote.publish(head).perform(&us.session).await;
        assert!(
            matches!(refused, Err(PublishRemoteBranchError::NeedsMigration)),
            "{refused:?}"
        );
        assert_eq!(remote.fetch().perform(&us.session).await?, there);
    }
    us.branch.refresh(&us.session).await?;
    us.branch.migrate().alone().perform(&us.session).await?;
    let migrated = us.head()?;
    remote
        .publish(migrated.clone())
        .perform(&us.session)
        .await?;
    assert_eq!(remote.revision(), Some(migrated), "a migrated one is");
    Ok(())
}

/// A replica that has migrated pulls what a device on an earlier release wrote
/// since, under a head whose context is malformed. The migration is due once:
/// after it, a pull of the same head asks for none. A head that nothing tells
/// the context of is set aside at every pull, and brings nothing to migrate.
async fn damaged_older_head_is_migrated_once<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(
    disk: F,
) -> Result<()> {
    for how in EVERY {
        for forged in [None, Some(Forged::Gone)] {
            let case = format!("{how:?}, {forged:?}");
            let world = World::new(1).await?;
            let peer = world.replica("peer", disk().await?).await?;
            let us = world.replica("us", disk().await?).await?;
            peer.write("base").await?;
            let base = peer.head()?.version();
            peer.publish_as_an_earlier_release(0).await?;
            us.pull(0).await?;
            assert!(us.branch.needs_migration(&us.session).await?, "{case}");
            us.branch.migrate().alone().perform(&us.session).await?;
            assert!(!us.branch.needs_migration(&us.session).await?, "{case}");
            us.write("ours").await?;

            peer.write("theirs").await?;
            if let Some(forged) = forged {
                peer.forget(base, forged).await?;
            }
            peer.malform(how).await?;
            peer.publish_as_an_earlier_release(0).await?;
            us.pull(0).await?;
            let due = us.branch.needs_migration(&us.session).await?;
            assert_eq!(due, forged.is_none(), "{case}: due where it brings any");
            if due {
                us.branch.migrate().alone().perform(&us.session).await?;
            }
            let aside = usize::from(forged.is_some());
            for _ in 0..2 {
                us.pull(0).await?;
                assert_eq!(us.branch.heads_set_aside().len(), aside, "{case}");
                assert!(
                    !us.branch.needs_migration(&us.session).await?,
                    "{case}: due once"
                );
            }
            us.write("later").await?;
            let notes: &[&str] = match forged {
                None => &["base", "later", "ours", "theirs"],
                Some(_) => &["base", "later", "ours"],
            };
            assert_eq!(us.notes().await?, notes, "{case}");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_migrates_once_what_a_damaged_older_head_brings() -> Result<()> {
    damaged_older_head_is_migrated_once(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_migrates_once_what_a_damaged_older_head_brings` pins the
/// same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_migrates_once_what_a_damaged_older_head_brings_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    damaged_older_head_is_migrated_once(async || directory(&root).await).await
}

/// The same for the head that a commit mints which lost the race to a damaged
/// one, and was merged with it.
#[dialog_common::test]
async fn it_names_a_hidden_writer_in_the_head_a_lost_race_mints() -> Result<()> {
    for how in EVERY {
        for forged in DAMAGED {
            let case = format!("{how:?}, {forged:?}");
            let (session, peer) = test_session_with_peer().await;
            let repository = test_repo(&session, &peer).await;
            let draft = repository.branch("draft").open().perform(&peer).await?;
            let commit = draft.commit(stream::iter(vec![note("gone")?]));
            let hidden = commit.perform(&peer).await?.version();
            let branch = repository.branch("main").open().perform(&session).await?;
            let pull = branch.pull(Download::MinimalRanges).from(&draft);
            pull.perform(&session).await?;
            let late = repository.branch("main").open().perform(&peer).await?;

            let us = Replica {
                session,
                branch,
                remotes: vec![],
            };
            us.retract("gone").await?;
            us.forget(hidden, forged).await?;
            let entry = context_key(&hidden.origin);
            us.replant(vec![], vec![entry]).await?;
            us.malform(how).await?;
            let commit = late.commit(stream::iter(vec![note("late")?])).merge();
            commit.perform(&peer).await?;

            us.branch.refresh(&us.session).await?;
            let region = us.region().await?;
            assert!(region.malformed.is_empty(), "{case}: {region:?}");
            assert!(region.context.observes(&hidden), "{case}: {region:?}");
            let commit = draft.commit(stream::iter(vec![note("theirs")?]));
            commit.perform(&peer).await?;
            let pull = us.branch.pull(Download::MinimalRanges).from(&draft);
            pull.perform(&us.session).await?;
            assert_eq!(us.notes().await?, ["late", "theirs"], "{case}");
        }
    }
    Ok(())
}

/// Two replicas that adopted one malformed head, whose records do not say
/// what it has seen either, read what the other writes after a few syncs:
/// neither goes on setting the other's head aside.
async fn adopters_meet<S: PeerSpace, F: AsyncFn() -> Result<Disk<S>>>(disk: F) -> Result<()> {
    for how in EVERY {
        for forged in DAMAGED {
            let case = format!("{how:?}, {forged:?}");
            let world = World::new(1).await?;
            let peer = world.replica("peer", disk().await?).await?;
            let one = world.replica("one", disk().await?).await?;
            let two = world.replica("two", disk().await?).await?;
            peer.write("base").await?;
            let base = peer.head()?.version();
            peer.write("theirs").await?;
            peer.forget(base, forged).await?;
            peer.malform(how).await?;
            peer.push(0).await?;
            one.pull(0).await?;
            two.pull(0).await?;
            one.write("one").await?;
            two.write("two").await?;
            for _ in 0..3 {
                one.sync(0).await?;
                two.sync(0).await?;
            }
            for replica in [&one, &two] {
                let notes = replica.notes().await?;
                assert_eq!(notes, ["base", "one", "theirs", "two"], "{case}");
                assert_eq!(replica.branch.heads_set_aside(), vec![], "{case}");
                assert!(replica.region().await?.malformed.is_empty(), "{case}");
            }
            let head = one.head()?;
            one.sync(0).await?;
            two.sync(0).await?;
            assert_eq!(one.head()?, head, "{case}: they come to rest");
            assert_eq!(two.head()?, head, "{case}: at one head");
        }
    }
    Ok(())
}

#[dialog_common::test]
async fn it_reads_what_another_adopter_of_a_malformed_head_writes() -> Result<()> {
    adopters_meet(volatile).await
}

/// Native only: in the browser a replica is kept in IndexedDB and OPFS, and
/// the web run of `it_reads_what_another_adopter_of_a_malformed_head_writes`
/// pins the same there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_what_another_adopter_writes_on_a_filesystem_replica() -> Result<()> {
    let root = tempfile::tempdir()?;
    adopters_meet(async || directory(&root).await).await
}

/// A branch pulls from another of the same replica that adopted a malformed
/// head, and pushes to it, also where the records do not say what the head has
/// seen: this replica goes on from that head on every branch.
#[dialog_common::test]
async fn it_pulls_from_a_branch_of_its_own_that_adopted_a_malformed_head() -> Result<()> {
    for how in EVERY {
        for forged in [None, Some(Forged::Gone), Some(Forged::Unsigned)] {
            for writes in [false, true] {
                let case = format!("{how:?}, {forged:?}, written on: {writes}");
                let world = World::new(1).await?;
                let peer = world.replica("peer", volatile().await?).await?;
                let us = world.replica("us", volatile().await?).await?;
                peer.write("base").await?;
                let base = peer.head()?.version();
                peer.push(0).await?;
                us.pull(0).await?;
                let main = &us.branch;
                let subject = main.subject();
                let draft = subject.branch("draft").open().perform(&us.session).await?;
                let pull = draft.pull(Download::MinimalRanges).from(main);
                pull.perform(&us.session).await?;
                let commit = draft.commit(stream::iter(vec![note("draft")?]));
                commit.perform(&us.session).await?;

                peer.write("theirs").await?;
                if let Some(forged) = forged {
                    peer.forget(base, forged).await?;
                }
                peer.malform(how).await?;
                peer.push(0).await?;
                us.pull(0).await?;
                let mut all = vec!["base", "draft", "theirs"];
                if writes {
                    us.write("main").await?;
                    all.insert(2, "main");
                }

                let pull = draft.pull(Download::MinimalRanges).from(main);
                let pulled = pull.perform(&us.session).await;
                assert!(matches!(pulled, Ok(Some(_))), "{case}: {pulled:?}");
                let pushed = draft.push().to(main).perform(&us.session).await;
                assert!(pushed.is_ok(), "{case}: {pushed:?}");
                main.refresh(&us.session).await?;
                assert_eq!(us.notes().await?, all, "{case}");
                us.is_sound_to_read(&case).await?;
            }
        }
    }
    Ok(())
}

/// A head whose context is malformed and whose records another release may
/// read is not damaged: a pull and a push are refused until this release
/// reads them too, and neither sets it aside, replaces it or changes this
/// replica.
#[dialog_common::test]
async fn it_never_replaces_a_head_whose_records_another_release_wrote() -> Result<()> {
    for how in EVERY {
        for forged in LATER {
            let case = format!("{how:?}, {forged:?}");
            let world = World::new(1).await?;
            let peer = world.replica("peer", volatile().await?).await?;
            let us = world.replica("us", volatile().await?).await?;
            peer.write("base").await?;
            let base = peer.head()?.version();
            peer.push(0).await?;
            us.pull(0).await?;
            us.write("ours").await?;
            let head = us.head()?;
            peer.write("theirs").await?;
            peer.forget(base, forged).await?;
            peer.malform(how).await?;
            peer.push(0).await?;
            let stored = us.stored().await?;

            for _ in 0..2 {
                let pulled = us.pull(0).await;
                assert!(
                    matches!(
                        pulled,
                        Err(PullError::Fact(DialogCorpusError::OtherRelease(_)))
                    ),
                    "{case}: {pulled:?}"
                );
                let pushed = us.push(0).await;
                assert!(
                    matches!(pushed, Err(PushError::NonFastForward { .. })),
                    "{case}: {pushed:?}"
                );
            }
            assert_eq!(us.branch.heads_set_aside(), vec![], "{case}");
            assert_eq!(us.head()?, head, "{case}: the head stays");
            assert_eq!(us.stored().await?, stored, "{case}: the remote stays");
        }
    }
    Ok(())
}

/// A record that a later release signed with a field more tells what a head
/// with a malformed context has seen, as any other does: the pull merges it.
#[dialog_common::test]
async fn it_goes_by_a_record_signed_with_a_field_added_later() -> Result<()> {
    for how in EVERY {
        let case = format!("{how:?}");
        let world = World::new(1).await?;
        let peer = world.replica("peer", volatile().await?).await?;
        let us = world.replica("us", volatile().await?).await?;
        peer.write("base").await?;
        let base = peer.head()?.version();
        peer.push(0).await?;
        us.pull(0).await?;
        us.write("ours").await?;
        peer.write("theirs").await?;
        peer.forget(base, Forged::LaterField).await?;
        peer.malform(how).await?;
        peer.push(0).await?;

        us.pull(0).await?;
        assert_eq!(us.notes().await?, ["base", "ours", "theirs"], "{case}");
        assert_eq!(us.branch.heads_set_aside(), vec![], "{case}");
        us.push(0).await?;
        us.is_sound_to_read(&case).await?;
    }
    Ok(())
}

/// The round trips and the blocks of a merge over a head of our own, which is
/// sound without `damage`. Otherwise its context is malformed, and its records
/// tell what it has seen, or are forged. Then those of the merge after it, over
/// the head that the first one minted.
async fn merges_over(damage: Option<Option<Forged>>) -> Result<[(usize, usize); 2]> {
    let world = World::new(2).await?;
    let writer = world.replica("writer", volatile().await?).await?;
    let peer = world.replica("peer", volatile().await?).await?;
    let us = world.replica("us", volatile().await?).await?;
    let sound = world.replica("sound", volatile().await?).await?;
    writer.write("gone").await?;
    let hidden = writer.head()?.version();
    writer.push(0).await?;
    peer.pull(0).await?;
    sound.pull(0).await?;
    // Long enough a history that we do not hold all of it by writing.
    for at in 0..200 {
        peer.write(&format!("{at}-{}", "x".repeat(150))).await?;
    }
    peer.retract("gone").await?;
    if let Some(forged) = damage {
        if let Some(forged) = forged {
            peer.forget(hidden, forged).await?;
        }
        peer.malform(Malformed::Count).await?;
    }
    peer.push(0).await?;
    us.pull(0).await?;
    us.write("ours").await?;

    let env = Counting::new(us.session.clone());
    let mut took = [(0, 0); 2];
    for (took, theirs) in took.iter_mut().zip(["theirs", "more"]) {
        sound.write(theirs).await?;
        sound.push(1).await?;
        env.reset();
        let pull = us.branch.pull(Download::MinimalRanges);
        let pull = pull.from(&us.remotes[1]).perform(&env);
        let (merged, trips) = env.rounds(Order::Together, pull).await;
        merged?.context("the pull merges")?;
        *took = (trips.len(), env.fetched().len());
        us.push(1).await?;
        sound.pull(1).await?;
    }
    let notes = us.notes().await?;
    assert!(!notes.contains(&"gone".into()), "{damage:?}: {notes:?}");
    Ok(took)
}

/// The history of a damaged head is read for what it covered, once: a sound
/// head pays nothing for it, nor does the merge after the one that mended it.
#[dialog_common::test]
async fn it_reads_the_history_of_a_damaged_head_once() -> Result<()> {
    let most = [
        (None, (5, 7)),
        (Some(None), (7, 8)),
        (Some(Some(Forged::Unsigned)), (6, 16)),
        (Some(Some(Forged::Gone)), (6, 16)),
    ];
    for (damage, (trips, blocks)) in most {
        let [first, next] = merges_over(damage).await?;
        let within = first.0 <= trips && first.1 <= blocks;
        assert!(within, "{damage:?}: {first:?}, not {trips} and {blocks}");
        assert_eq!(next, (1, 1), "{damage:?}: the merge after it");
    }
    Ok(())
}
