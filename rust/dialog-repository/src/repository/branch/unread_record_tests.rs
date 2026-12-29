//! A replica goes on from a head whose own revision record it cannot read.
//!
//! A peer writes that record and publishes the head, and no pull checks the
//! record. A commit reads it for the skip links alone, which it can do
//! without.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

use std::future::Future;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context as _, Result};
use dialog_common::Blake3Hash as NodeHash;
use dialog_corpus::history::{History as _, Origin, TreeHistory, Version, context_of, log};
use dialog_corpus::{
    ArchiveDelta, Cardinality, DialogCorpusError, Fact, Instruction, Key, Selector, Value,
};
use dialog_credentials::Credential;
use dialog_effects::authority::Attest;
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_session_with_peer, unique_name};
use dialog_peer::{Peer, PeerSpace, Session};
use dialog_remote_fs::FsAddress;
use dialog_storage::provider::FileSystem;
use dialog_storage::resource::Resource as _;
use futures_util::{TryStreamExt as _, stream};

use super::undecodable_tests::undecodable;
use crate::helpers::connect;
#[cfg(not(target_arch = "wasm32"))]
use crate::helpers::filesystem_session_with_peer;
use crate::repository::archive::{erased, persist};
use crate::{
    Branch, Download, Index, PullError, RepositoryExt as _, Revision, SiteAddress, TreeReference,
};

/// What keeps the record of a head from being read.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Trouble {
    /// Its value spilled to a block that is held nowhere.
    Gone,
    /// Its signature is not its issuer's.
    Unsigned,
    /// Its bytes are no record's.
    Undecodable,
    /// It is of a format that only a later release writes.
    OtherRelease,
}

async fn write<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    of: &str,
) -> Result<Version> {
    let fact = Fact {
        the: "note/body".parse()?,
        of: format!("note:{of}").parse()?,
        is: Value::String(of.into()),
    };
    branch
        .commit(stream::iter([Instruction::Assert(fact, Cardinality::Many)]))
        .perform(session)
        .await?;
    Ok(branch.revision().context("a head")?.version())
}

async fn notes<S: PeerSpace>(branch: &Branch, session: &Peer<S, Session>) -> Result<Vec<String>> {
    let mut notes: Vec<String> = branch
        .claims()
        .select(Selector::new().the("note/body".parse()?))
        .to_owned()
        .perform(session)
        .await?
        .map_ok(|fact| fact.of.to_string())
        .try_collect()
        .await?;
    notes.sort();
    Ok(notes)
}

/// Put a record nobody can read in the place of the one of `branch`'s head,
/// sign the head anew, and store it at `site` too: what a hostile writer can
/// do with its own head. A push refuses to publish one whose value is held
/// nowhere.
async fn trouble<S: PeerSpace>(
    branch: &Branch,
    session: &Peer<S, Session>,
    site: &FileSystem,
    trouble: Trouble,
) -> Result<Revision> {
    let store = erased(session);
    let mut head = branch.revision().context("a head")?;
    let version = head.version();
    let tree = Index::at(branch.subject(), NodeHash::from(*head.tree.hash()));
    let manifest = tree.manifest(&store).await?;
    let record = TreeHistory::new(tree.clone(), store)
        .revision_record(&version)
        .await?;
    let mut record = record.context("the head's record")?;
    let sound: Vec<Key> = (record.entries(&manifest)?.entries.into_iter())
        .map(|(key, _)| key)
        .collect();
    let entries = match trouble {
        Trouble::Gone => {
            let parent = *record.parents.first().context("a parent")?;
            record.parents.extend((0..400u32).map(|at| {
                let mut origin = [0; 32];
                origin[..4].copy_from_slice(&at.to_be_bytes());
                Version::new(Origin::from(origin), parent.edition)
            }));
            record.signature = Attest::new(record.payload()?).perform(session).await?;
            let entries = record.entries(&manifest)?;
            // The block is stored nowhere, so nobody can be asked for it.
            anyhow::ensure!(entries.spill.is_some(), "the record spills");
            entries.entries
        }
        Trouble::Unsigned => {
            record.signature = vec![0; record.signature.len()];
            record.entries(&manifest)?.entries
        }
        Trouble::Undecodable | Trouble::OtherRelease => {
            // The name of a field that is no text, or the next format.
            let (sound, other): (&[u8], &[u8]) = match trouble {
                Trouble::Undecodable => (b"authority", b"authorit\x80"),
                // A zero is two bytes in a key, and so is this number.
                _ => (b"format\x00\xff", b"format\x18\x20"),
            };
            let mut entries = undecodable(&record.to_fact(&version)?, sound, other, &version)?;
            // A record is kept in the first two of the three orderings.
            entries.truncate(2);
            entries
        }
    };
    let mut edited = tree.edit();
    for key in sound {
        edited = edited.delete(&key, &store).await?;
    }
    for (key, entry) in entries {
        edited = edited.insert(key, entry, &store).await?;
    }
    let mut delta = ArchiveDelta::zero();
    let edited = edited.persist(delta.nodes())?;
    persist(&branch.subject(), &mut delta.branch(), site).await?;
    persist(&branch.subject(), &mut delta, session).await?;
    head.tree = TreeReference::from(*edited.root().as_bytes());
    head.signature = Attest::new(head.payload()).perform(session).await?;
    branch
        .reset(head.clone())
        .perform_unchecked(session)
        .await?;
    Ok(head)
}

/// A replica adopts, through a remote, the head a peer published with
/// `trouble` in it, commits twice and pushes, and the peer pulls that, unless
/// the record is another release's to read.
async fn assert_goes_on<S, Make, Made>(peers: Make) -> Result<()>
where
    S: PeerSpace,
    Make: Fn() -> Made,
    Made: Future<Output = Result<(Peer<S, Session>, Peer<S>)>>,
{
    for (kind, download) in [
        (Trouble::Gone, Download::MinimalRanges),
        (Trouble::Gone, Download::QueriedRanges),
        (Trouble::Unsigned, Download::MinimalRanges),
        (Trouble::Unsigned, Download::QueriedRanges),
        (Trouble::Undecodable, Download::MinimalRanges),
        (Trouble::Undecodable, Download::QueriedRanges),
        (Trouble::OtherRelease, Download::MinimalRanges),
        (Trouble::OtherRelease, Download::QueriedRanges),
    ] {
        let case = format!("{kind:?} {download:?}");
        let (operator, profile) = peers().await?;
        let repository = profile
            .space(unique_name("unread-record"))
            .create()
            .perform(&operator)
            .await?;
        let location = Location::new(Directory::Temp, unique_name("unread-record"));
        let site = FileSystem::open(&location).await?;
        repository
            .did()
            .credential()
            .key("self")
            .save(Credential::Signer(repository.credential().clone()))
            .perform(&site)
            .await?;
        let address = SiteAddress::Fs(FsAddress::new(location));
        let remote = connect("origin", address.clone(), repository.did(), &operator).await?;
        let theirs = repository.branch("main").open().perform(&operator).await?;
        let served = remote.branch("main").open().perform(&operator).await?;
        theirs
            .set_upstream(served.clone())
            .perform(&operator)
            .await?;
        write(&theirs, &operator, "base").await?;
        theirs.push().perform(&operator).await?.context("a push")?;

        let (session, peer) = peers().await?;
        let grant = repository
            .access()
            .claim(&repository)
            .delegate(peer.did())
            .perform(&operator)
            .await?;
        peer.access().save(grant).perform(&session).await?;
        let replica = peer
            .space(unique_name("replica"))
            .open()
            .perform(&session)
            .await?;
        let origin = connect("origin", address, repository.did(), &session).await?;
        let ours = replica.branch("main").open().perform(&session).await?;
        let tracked = origin.branch("main").open().perform(&session).await?;
        ours.set_upstream(tracked).perform(&session).await?;
        let pull = ours.pull(download.clone()).perform(&session);
        pull.await?.context("the replica adopts the head")?;

        write(&theirs, &operator, "theirs").await?;
        theirs.push().perform(&operator).await?.context("a push")?;
        let head = trouble(&theirs, &operator, &site, kind).await?;
        served.fetch().perform(&operator).await?;
        served.publish(head).perform(&operator).await?;
        let pulled = ours.pull(download).perform(&session).await;
        let adopted = pulled.with_context(|| format!("{case}: the pull"))?;
        let adopted = adopted.context("the replica adopts the head")?;
        assert_eq!(Some(&adopted), theirs.revision().as_ref(), "{case}");

        // What reads the history names the record as not to be had, and one
        // that is there and is not its issuer's is refused as before.
        let history = TreeHistory::from_root(ours.subject(), adopted.tree.hash(), erased(&session));
        let read = history.revision_record(&adopted.version()).await;
        match kind {
            Trouble::Gone => {
                assert_eq!(read, Ok(None), "{case}");
                let walked = context_of(&adopted.version(), &history).await?;
                assert_eq!(walked.missing(), &[adopted.version()], "{case}");
            }
            Trouble::Unsigned => {
                let refused = matches!(read, Err(DialogCorpusError::InvalidSignature(_)));
                assert!(refused, "{case}: {read:?}");
            }
            Trouble::Undecodable => {
                let refused = matches!(read, Err(DialogCorpusError::InvalidValue(_)));
                assert!(refused, "{case}: {read:?}");
            }
            Trouble::OtherRelease => {
                let refused = matches!(read, Err(DialogCorpusError::OtherRelease(_)));
                assert!(refused, "{case}: {read:?}");
            }
        }

        let one = write(&ours, &session, "one").await;
        let one = one.with_context(|| format!("{case}: the first commit"))?;
        let two = write(&ours, &session, "two").await?;
        let head = ours.revision().context("a head")?;
        let history = TreeHistory::from_root(ours.subject(), head.tree.hash(), erased(&session));
        let first = history.revision_record(&one).await?.context("a record")?;
        assert_eq!(first.parents, [adopted.version()], "{case}");
        assert!(first.skips.is_empty(), "{case}: no links are made up");
        let second = history.revision_record(&two).await?.context("a record")?;
        assert_eq!(second.parents, [one], "{case}");
        if kind == Trouble::Gone {
            let listed = log(&two, &history, usize::MAX).await?;
            let listed: Vec<Version> = listed.into_iter().map(|(version, _)| version).collect();
            assert_eq!(listed, [two, one], "{case}: the log ends at the hole");
        }

        ours.push().perform(&session).await?.context("a push")?;
        let pull = theirs.pull(Download::MinimalRanges).perform(&operator);
        let pulled = pull.await;
        if kind == Trouble::OtherRelease {
            // The peer has to compare its head with ours, and this release
            // cannot tell what a record of a later format vouches for.
            assert!(
                matches!(
                    pulled,
                    Err(PullError::Fact(DialogCorpusError::OtherRelease(_)))
                ),
                "{case}: {pulled:?}"
            );
            continue;
        }
        pulled?.context("the peer adopts it")?;
        write(&theirs, &operator, "after").await?;
        assert_eq!(
            notes(&theirs, &operator).await?,
            [
                "note:after",
                "note:base",
                "note:one",
                "note:theirs",
                "note:two"
            ],
            "{case}"
        );
    }
    Ok(())
}

#[dialog_common::test]
async fn it_commits_on_a_head_whose_record_it_cannot_read() -> Result<()> {
    assert_goes_on(|| async { Ok(test_session_with_peer().await) }).await
}

/// Native only: the filesystem provider is the native one. In the browser
/// `it_commits_on_a_head_whose_record_it_cannot_read` pins the same over
/// memory.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_commits_on_a_head_whose_record_it_cannot_read_on_the_filesystem() -> Result<()> {
    let root = tempfile::tempdir()?;
    let made = AtomicUsize::new(0);
    assert_goes_on(|| {
        let at = made.fetch_add(1, Ordering::Relaxed);
        let root = root.path().join(at.to_string());
        async move { filesystem_session_with_peer(&root).await }
    })
    .await
}
