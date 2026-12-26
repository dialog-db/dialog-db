//! Heads whose context, kept in their tree, no head writes (#1864).
//!
//! A replica adopts a head by its root without reading that context, so the
//! head of a replica that did nothing wrong can carry one. What the head has
//! seen is then worked out from its signed records, and the first merge made
//! with it holds a sound context again.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{
    Edition, History as _, Origin, Region, TreeHistory, Version, Watermark, region_in,
};
use dialog_corpus::{
    ArchiveDelta, CONTEXT_KEY_TAG, Datum, Fact, Instruction, Key, State, Value, context_entry,
    context_key,
};
use dialog_effects::authority::Attest;
use dialog_peer::PeerSpace;
use futures_util::stream;

use super::context::region_agrees;
#[cfg(not(target_arch = "wasm32"))]
use super::twin_tests::directory;
use super::twin_tests::{Disk, Replica, World, volatile};
use crate::repository::archive::{erased, persist};
use crate::{Index, Revision, TreeReference};

/// What is wrong with the context a head keeps.
#[derive(Clone, Copy, Debug)]
enum Malformed {
    /// More revisions than the edition leaves room for.
    Count,
    /// A key that names no origin.
    Key,
    /// No entry for the writer of the head.
    Missing,
}

const EVERY: [Malformed; 3] = [Malformed::Count, Malformed::Key, Malformed::Missing];

impl<S: PeerSpace> Replica<S> {
    fn head(&self) -> Result<Revision> {
        self.branch.revision().context("a head")
    }

    fn tree(&self) -> Result<Index> {
        let root = NodeHash::from(*self.head()?.tree.hash());
        Ok(Index::at(self.branch.subject(), root))
    }

    /// Make this replica's head one whose tree has `insert` and lacks
    /// `delete`, signed again.
    async fn replant(&self, insert: Vec<(Key, State<Datum>)>, delete: Vec<Key>) -> Result<()> {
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

    /// Give this replica's head a context no head writes.
    async fn malform(&self, how: Malformed) -> Result<()> {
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
    async fn forget(&self, version: Version, how: Forged) -> Result<()> {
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
        };
        self.replant(planted, gone).await
    }

    async fn region(&self) -> Result<Region> {
        Ok(region_in(&self.tree()?, &erased(&self.session)).await?)
    }

    async fn retract(&self, of: &str) -> Result<()> {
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
enum Forged {
    /// It is not there.
    Gone,
    /// One stands there that its writer did not sign.
    Unsigned,
    /// The newest one names a parent whose writer has a key of a kind this
    /// release cannot check.
    OtherKey,
}

const FORGED: [Forged; 3] = [Forged::Gone, Forged::Unsigned, Forged::OtherKey];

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
        .flat_map(|how| FORGED.map(|forged| (how, forged)))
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
        for forged in FORGED {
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
