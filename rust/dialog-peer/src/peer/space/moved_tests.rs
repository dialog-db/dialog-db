//! The directory a peer keeps its spaces in can be moved, copied or
//! damaged, and each space recorded there keeps its identity (#1810).
//!
//! Native only: a browser's stores name no path that could change, and
//! where a name resolves to when the base directory is another one is held
//! on both by `it_resolves_a_name_from_where_it_was_recorded`.

use std::collections::BTreeMap;
use std::fs;
use std::io;
#[cfg(unix)]
use std::os::unix::fs::symlink;
use std::path::{Path, PathBuf};

use anyhow::Result;
use dialog_capability::Subject;
use dialog_corpus::{Cardinality, Changes, Selector, Update as _, Value};
use dialog_effects::credential::prelude::*;
use dialog_effects::storage::{Directory, Location, StorageError};
use dialog_identity::OpenCredential;
use dialog_remote_fs::FsAddress;
use dialog_repository::{
    Branch, Download, LoadRepositoryError, OpenRepositoryError, PullError, PushError, Repository,
    RepositoryExt as _, SiteAddress, contact, spaces,
};
use dialog_storage::provider::FileSystem;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_storage::resource::Resource as _;
use dialog_varsig::{Did, Principal as _};
use futures_util::TryStreamExt as _;
use tempfile::TempDir;

use crate::helpers::{onboard, test_grant, test_system};
use crate::{Peer, Session};

/// A peer started anew, as a program that is run again starts it.
struct Started {
    peer: Peer<NativeSpace>,
    session: Peer<NativeSpace, Session>,
}

fn at(directory: &Path) -> Directory {
    Directory::At(directory.to_string_lossy().into_owned())
}

/// The peer kept in `home`, which keeps its spaces in `base`.
async fn start(home: &Path, base: &Path) -> Result<Started> {
    let credential = OpenCredential::open("me")
        .at(at(home))
        .perform(&CredentialStore::<NativeSpace>::default())
        .await?;
    let storage = Storage::<NativeSpace>::default().owned_by(test_system().await.did());
    let peer = Peer::new(credential.clone())
        .at(Location::new(at(home), "me"))
        .with(storage)
        .space(Repository::from(credential.did()).branch("main"))
        .grant(test_grant().await)
        .base(at(base))
        .await?;
    onboard(&peer).await?;
    let session = peer
        .session(b"test")
        .space(peer.state())
        .base(at(base))
        .allow(Subject::any())
        .await?;
    Ok(Started { peer, session })
}

impl Started {
    async fn open(&self, name: &str) -> Result<Repository, OpenRepositoryError> {
        self.peer.space(name).open().perform(&self.session).await
    }

    /// Where the peer recorded the space `name`.
    async fn recorded(&self, name: &str) -> Result<Vec<(Did, Location)>> {
        let (state, holder) = (self.peer.state(), self.peer.holder());
        state.refresh(&self.session).await?;
        Ok(spaces::find(state, &holder, name, &self.session).await?)
    }

    async fn write(&self, space: &Repository, text: &str) -> Result<()> {
        let mut changes = Changes::new();
        changes.associate(
            "note/text".parse()?,
            "id:note".parse()?,
            Value::String(text.into()),
            Cardinality::Many,
        );
        let branch = space.branch("main").open().perform(&self.session).await?;
        let write = branch.transaction().assert(changes).commit().publish();
        write.perform(&self.session).await?;
        Ok(())
    }

    async fn read(&self, space: &Repository) -> Result<Vec<Value>> {
        let branch = space.branch("main").open().perform(&self.session).await?;
        let claims = branch
            .claims()
            .select(Selector::new().the("note/text".parse()?))
            .to_owned()
            .perform(&self.session)
            .await?;
        let mut texts: Vec<_> = claims.map_ok(|claim| claim.is).try_collect().await?;
        texts.sort_by_key(Value::to_utf8);
        Ok(texts)
    }
}

fn texts(texts: &[&str]) -> Vec<Value> {
    let text = |text: &&str| Value::String((*text).into());
    texts.iter().map(text).collect()
}

/// Every file under `directory`, by its path in it.
fn files(directory: &Path) -> Result<BTreeMap<PathBuf, Vec<u8>>> {
    let mut files = BTreeMap::new();
    let mut open = vec![directory.to_path_buf()];
    while let Some(next) = open.pop() {
        for entry in fs::read_dir(next)? {
            let path = entry?.path();
            if path.is_dir() {
                open.push(path);
            } else {
                files.insert(path.strip_prefix(directory)?.into(), fs::read(&path)?);
            }
        }
    }
    Ok(files)
}

fn copy(from: &Path, to: &Path) -> Result<()> {
    for (path, content) in files(from)? {
        let path = to.join(path);
        fs::create_dir_all(path.parent().unwrap_or(to))?;
        fs::write(path, content)?;
    }
    Ok(())
}

/// A peer in `a`, stopped, with the space `notes` that holds the fact `one`.
async fn kept() -> Result<(TempDir, PathBuf, PathBuf, Did)> {
    let root = tempfile::tempdir()?;
    let (a, b) = (root.path().join("a"), root.path().join("b"));
    fs::create_dir(&a)?;
    let first = start(&a, &a).await?;
    let notes = first.open("notes").await?;
    first.write(&notes, "one").await?;
    let did = notes.did();
    Ok((root, a, b, did))
}

/// Whether `opened` was refused as the recorded `space` being nowhere.
fn is_missing(opened: &Result<Did, OpenRepositoryError>, space: &Did) -> bool {
    matches!(
        opened,
        Err(OpenRepositoryError::Storage(StorageError::Missing { name, repository, .. }))
            if name == "notes" && repository == space
    )
}

#[dialog_common::test]
async fn it_opens_a_space_of_a_directory_that_was_moved() -> Result<()> {
    let (_root, a, b, did) = kept().await?;
    fs::rename(&a, &b)?;

    let moved = start(&b, &b).await?;
    let notes = moved.open("notes").await?;
    assert_eq!(notes.did(), did);
    assert_eq!(moved.read(&notes).await?, texts(&["one"]));
    moved.write(&notes, "two").await?;
    let recorded = moved.recorded("notes").await?;
    assert_eq!(
        recorded,
        vec![(did.clone(), Location::new(at(&b), "notes"))]
    );
    assert!(!a.exists(), "nothing is made where the directory was");

    fs::rename(&b, &a)?;
    let back = start(&a, &a).await?;
    let notes = back
        .peer
        .space("notes")
        .load()
        .perform(&back.session)
        .await?;
    assert_eq!(notes.did(), did);
    assert_eq!(back.read(&notes).await?, texts(&["one", "two"]));
    Ok(())
}

#[dialog_common::test]
async fn it_opens_a_space_of_a_moved_directory_by_its_did() -> Result<()> {
    let (_root, a, b, did) = kept().await?;
    fs::rename(&a, &b)?;
    let moved = start(&b, &b).await?;
    let notes = moved.open(did.as_ref()).await?;
    assert_eq!(notes.did(), did);
    assert_eq!(moved.read(&notes).await?, texts(&["one"]));
    Ok(())
}

/// A copy has the records of the original, which name the original's place.
#[dialog_common::test]
async fn a_copy_leaves_the_original_alone() -> Result<()> {
    let (_root, a, b, did) = kept().await?;
    copy(&a, &b)?;
    let original = files(&a)?;

    let copied = start(&b, &b).await?;
    let notes = copied.open("notes").await?;
    assert_eq!(notes.did(), did);
    copied.write(&notes, "copy").await?;
    assert_eq!(copied.read(&notes).await?, texts(&["copy", "one"]));
    assert!(files(&a)? == original, "the copy wrote into the original");

    let first = start(&a, &a).await?;
    let notes = first.open("notes").await?;
    assert_eq!(first.read(&notes).await?, texts(&["one"]));
    Ok(())
}

/// A copy writes under its original's key, so where both write and sync,
/// each mints the same versions for commits of its own. The second to sync
/// is refused, by its pull and by its push, and no commit is lost: each
/// keeps what it wrote, and the remote keeps what the first pushed.
#[dialog_common::test]
async fn it_refuses_the_second_writer_of_a_copy_and_its_original_and_loses_nothing() -> Result<()> {
    let (root, a, b, did) = kept().await?;
    let served = Location::new(at(&root.path().join("served")), "notes");
    let site = FileSystem::open(&served).await?;
    let address = SiteAddress::Fs(FsAddress::new(served));
    let first = start(&a, &a).await?;
    let notes = first.open("notes").await?;
    did.clone()
        .credential()
        .key("self")
        .save(notes.credential().clone())
        .perform(&site)
        .await?;
    let origin = || contact(did.clone());
    origin()
        .add_address(address)
        .name("origin")
        .perform(&first.session)
        .await?;
    let upstream = async |peer: &Started, space: &Repository| -> Result<Branch> {
        let session = &peer.session;
        let remote = origin().connect().repository(space.did()).open();
        let remote = remote.perform(session).await?;
        let served = remote.branch("main").open().perform(session).await?;
        let branch = space.branch("main").open().perform(session).await?;
        branch.set_upstream(served).perform(session).await?;
        Ok(branch)
    };
    let ours = upstream(&first, &notes).await?;
    ours.push().perform(&first.session).await?;
    copy(&a, &b)?;

    let second = start(&b, &b).await?;
    let copied = second.open("notes").await?;
    assert_eq!(copied.did(), did);
    let theirs = upstream(&second, &copied).await?;
    first.write(&notes, "original").await?;
    second.write(&copied, "copy").await?;
    ours.refresh(&first.session).await?;
    ours.push().perform(&first.session).await?;

    theirs.refresh(&second.session).await?;
    let head = theirs.revision();
    let pulled = theirs.pull(Download::MinimalRanges);
    let pulled = pulled.perform(&second.session).await;
    assert!(
        matches!(pulled, Err(PullError::WriterRacedItself { .. })),
        "{pulled:?}"
    );
    let pushed = theirs.push().perform(&second.session).await;
    assert!(
        matches!(pushed, Err(PushError::WriterRacedItself { .. })),
        "{pushed:?}"
    );
    assert_eq!(theirs.revision(), head);
    assert_eq!(second.read(&copied).await?, texts(&["copy", "one"]));

    // The remote took nothing of the second, and the first goes on.
    first.write(&notes, "more").await?;
    ours.refresh(&first.session).await?;
    ours.pull(Download::MinimalRanges)
        .perform(&first.session)
        .await?;
    ours.push().perform(&first.session).await?;
    assert_eq!(
        first.read(&notes).await?,
        texts(&["more", "one", "original"])
    );
    Ok(())
}

#[dialog_common::test]
async fn it_opens_a_copy_whose_original_is_gone() -> Result<()> {
    let (_root, a, b, did) = kept().await?;
    copy(&a, &b)?;
    fs::remove_dir_all(&a)?;
    let copied = start(&b, &b).await?;
    let notes = copied.open("notes").await?;
    assert_eq!(notes.did(), did);
    assert_eq!(copied.read(&notes).await?, texts(&["one"]));
    assert!(!a.exists(), "nothing is made where the original was");
    Ok(())
}

/// The base directory is asked first, and what it holds under the name is
/// left alone when it is another repository.
#[dialog_common::test]
async fn it_opens_a_space_recorded_outside_the_base_directory() -> Result<()> {
    let (root, a, b, did) = kept().await?;
    fs::create_dir(&b)?;
    let elsewhere = start(&a, &b).await?;
    let notes = elsewhere.open("notes").await?;
    assert_eq!(notes.did(), did);
    assert!(files(&b)?.is_empty());

    // Another peer's space of the same name.
    let other = root.path().join("other");
    fs::create_dir(&other)?;
    let stranger = start(&other, &b).await?;
    assert_ne!(stranger.open("notes").await?.did(), did);
    let theirs = files(&b)?;
    let elsewhere = start(&a, &b).await?;
    let notes = elsewhere.open("notes").await?;
    assert_eq!(notes.did(), did);
    elsewhere.write(&notes, "two").await?;
    assert_eq!(elsewhere.read(&notes).await?, texts(&["one", "two"]));
    assert!(files(&b)? == theirs, "the other peer's space was written");
    let recorded = elsewhere.recorded("notes").await?;
    assert_eq!(recorded, vec![(did, Location::new(at(&a), "notes"))]);
    Ok(())
}

/// The recorded place is empty, and the base directory holds another
/// repository under the name.
#[dialog_common::test]
async fn it_refuses_another_repository_and_writes_nothing() -> Result<()> {
    let (root, a, b, did) = kept().await?;
    let other = root.path().join("other");
    fs::create_dir(&other)?;
    start(&other, &b).await?.open("notes").await?;
    fs::remove_dir_all(a.join("notes"))?;

    let started = start(&a, &b).await?;
    let before = (files(&a)?, files(&b)?);
    let opened = started.open("notes").await.map(|space| space.did());
    assert!(is_missing(&opened, &did), "{opened:?}");
    let loaded = started.peer.space("notes").load();
    let loaded = loaded
        .perform(&started.session)
        .await
        .map(|space| space.did());
    assert!(
        matches!(
            &loaded,
            Err(LoadRepositoryError::Storage(StorageError::Missing { repository, .. }))
                if *repository == did
        ),
        "{loaded:?}"
    );
    assert!((files(&a)?, files(&b)?) == before, "a refusal wrote");
    assert!(!a.join("notes").exists());
    Ok(())
}

/// Nothing is left of the space. Opening it does not put a new one under its
/// name, which would hide that it is lost; creating it does.
#[dialog_common::test]
async fn it_does_not_replace_a_space_that_is_gone() -> Result<()> {
    let (_root, a, _, did) = kept().await?;
    fs::remove_dir_all(a.join("notes"))?;
    let started = start(&a, &a).await?;
    let before = files(&a)?;
    let opened = started.open("notes").await.map(|space| space.did());
    assert!(is_missing(&opened, &did), "{opened:?}");
    assert!(files(&a)? == before, "a refusal wrote");

    let created = started.peer.space("notes").create();
    let created = created.perform(&started.session).await?;
    assert_ne!(created.did(), did);
    assert_eq!(started.open("notes").await?.did(), created.did());
    Ok(())
}

/// A copy that lacks the file that says whose space it is, as a backup that
/// skips keys leaves it. It is refused, and not taken for the original.
#[dialog_common::test]
async fn it_does_not_take_a_copy_without_its_identity_for_the_original() -> Result<()> {
    let without: [fn(&Path) -> io::Result<()>; 6] = [
        |notes| fs::remove_file(notes.join("credential/key/self")),
        |notes| fs::remove_dir_all(notes.join("credential")),
        // An empty directory.
        |notes| {
            fs::remove_dir_all(notes)?;
            fs::create_dir(notes)
        },
        // A file, and a directory where the identity's file was.
        |notes| {
            fs::remove_dir_all(notes)?;
            fs::write(notes, b"notes")
        },
        |notes| {
            fs::remove_file(notes.join("credential/key/self"))?;
            fs::create_dir(notes.join("credential/key/self"))
        },
        // A link that leads nowhere.
        #[cfg(unix)]
        |notes| {
            fs::remove_dir_all(notes)?;
            symlink("nowhere", notes)
        },
        #[cfg(not(unix))]
        |notes| fs::remove_dir_all(notes.join("credential/key")),
    ];
    for (case, without) in without.into_iter().enumerate() {
        let (_root, a, b, did) = kept().await?;
        copy(&a, &b)?;
        without(&b.join("notes"))?;
        let copied = start(&b, &b).await?;
        let original = files(&a)?;
        for name in ["notes", did.as_ref()] {
            let opened = copied.open(name).await.map(|space| space.did());
            assert!(
                matches!(
                    opened,
                    Err(OpenRepositoryError::Storage(
                        StorageError::Missing { .. } | StorageError::Storage(_)
                    ))
                ),
                "{case}: {opened:?}"
            );
        }
        assert!(files(&a)? == original, "{case}: the original was written");
        // The refusal says where the whole one is recorded.
        if let Err(OpenRepositoryError::Storage(StorageError::Missing { reason, .. })) =
            copied.open("notes").await
        {
            let recorded = Location::new(at(&a), "notes").uri().to_string();
            assert!(reason.contains(&recorded), "{case}: {reason}");
        }
        assert_eq!(start(&a, &a).await?.open("notes").await?.did(), did);
    }
    Ok(())
}

/// The file that says whose space it is, emptied: where the space is
/// recorded, and in a copy of it, which does not fall back to the original.
#[dialog_common::test]
async fn it_does_not_replace_an_identity_it_cannot_read() -> Result<()> {
    let (_root, a, b, did) = kept().await?;
    copy(&a, &b)?;
    let identity = Path::new("notes/credential/key/self");
    let whole = fs::read(a.join(identity))?;
    fs::write(b.join(identity), b"")?;
    let original = files(&a)?;

    let copied = start(&b, &b).await?;
    let before = files(&b)?;
    let opened = copied.open("notes").await.map(|space| space.did());
    assert!(
        matches!(
            opened,
            Err(OpenRepositoryError::Storage(StorageError::Storage(_)))
        ),
        "{opened:?}"
    );
    assert!(files(&b)? == before, "a refusal wrote");
    assert!(files(&a)? == original, "the original was written");

    fs::write(a.join(identity), b"")?;
    let started = start(&a, &a).await?;
    let before = files(&a)?;
    let opened = started.open("notes").await.map(|space| space.did());
    assert!(
        matches!(
            opened,
            Err(OpenRepositoryError::Storage(StorageError::Storage(_)))
        ),
        "{opened:?}"
    );
    assert!(files(&a)? == before, "a refusal wrote");

    fs::write(a.join(identity), whole)?;
    let started = start(&a, &a).await?;
    assert_eq!(started.open("notes").await?.did(), did);
    Ok(())
}
