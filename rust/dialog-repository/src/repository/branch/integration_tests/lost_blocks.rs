//! A push to a sole remote from a replica that lost blocks it minted.
//!
//! A push reads its novelty from the local archive and takes a block it
//! does not hold for one it holds by reference (`MissingBlocks::Boundary`).
//! With one remote tracked, content held by reference is attributed to
//! that remote at no request. A block this replica minted and then lost
//! (a disk that dropped a file, a store cleared in part) is absent too,
//! and was taken for content the remote holds: the push uploaded the
//! parents above it and published a head no replica could read through.
//!
//! Each test here loses what the writer minted from its own store, on
//! the volatile and the filesystem provider, restarts it so that nothing
//! it kept in memory answers for the store, and pushes. The push either
//! refuses, leaving the remote's head where it was, or the remote serves
//! every block of the head it publishes: a second replica reads all of it.

use super::*;
use crate::helpers::reachable_blocks;
use base58::ToBase58 as _;
use dialog_credentials::SignerCredential;
use dialog_varsig::Did;

/// Where a writer keeps its blocks, and how a test loses some of them.
trait Losing {
    /// Drop the index blocks of `subject` whose base58 digest is in
    /// `digests`.
    fn lose_blocks(&self, subject: &Did, digests: &HashSet<String>);
    /// The base58 digests of the blobs `subject` holds.
    fn blobs(&self, subject: &Did) -> HashSet<String>;
    /// Drop the blobs of `subject` whose base58 digest is in `digests`.
    fn lose_blobs(&self, subject: &Did, digests: &HashSet<String>);
}

impl Losing for Storage<VolatileSpace> {
    fn lose_blocks(&self, subject: &Did, digests: &HashSet<String>) {
        let archive = self
            .volatile_archive(subject)
            .expect("the writer's space is mounted");
        let (lost, _) = archive.retain_blocks(subject, "index", |digest| !digests.contains(digest));
        assert_eq!(lost, digests.len(), "every block to lose was held");
    }

    fn blobs(&self, subject: &Did) -> HashSet<String> {
        let store = self
            .volatile_blob(subject)
            .expect("the writer's space is mounted");
        let mut held = HashSet::new();
        store.retain_blobs(subject, |digest| {
            held.insert(digest.to_string());
            true
        });
        held
    }

    fn lose_blobs(&self, subject: &Did, digests: &HashSet<String>) {
        let store = self
            .volatile_blob(subject)
            .expect("the writer's space is mounted");
        let (lost, _) = store.retain_blobs(subject, |digest| !digests.contains(digest));
        assert_eq!(lost, digests.len(), "every blob to lose was held");
    }
}

/// A writer kept on the filesystem under a directory of its own: a
/// block is the file `archive/index/<digest>` of its space, a blob the
/// file `blob/<digest>`.
#[cfg(not(target_arch = "wasm32"))]
struct OnDisk(std::path::PathBuf);

#[cfg(not(target_arch = "wasm32"))]
impl OnDisk {
    /// Every file under the root whose directory is named `directory`.
    fn files(&self, directory: &str) -> Vec<std::path::PathBuf> {
        let mut found = Vec::new();
        let mut pending = vec![self.0.clone()];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    pending.push(path);
                } else if dir.file_name().and_then(|name| name.to_str()) == Some(directory) {
                    found.push(path);
                }
            }
        }
        found
    }

    fn lose(&self, directory: &str, digests: &HashSet<String>) {
        let mut lost = 0;
        for path in self.files(directory) {
            let named = path.file_name().and_then(|name| name.to_str());
            if named.is_some_and(|name| digests.contains(name)) {
                std::fs::remove_file(&path).expect("a lost file is removed");
                lost += 1;
            }
        }
        assert_eq!(lost, digests.len(), "every file to lose was held");
    }
}

#[cfg(not(target_arch = "wasm32"))]
impl Losing for OnDisk {
    fn lose_blocks(&self, _subject: &Did, digests: &HashSet<String>) {
        self.lose("index", digests)
    }

    fn blobs(&self, _subject: &Did) -> HashSet<String> {
        self.files("blob")
            .into_iter()
            .filter_map(|path| Some(path.file_name()?.to_str()?.to_string()))
            .collect()
    }

    fn lose_blobs(&self, _subject: &Did, digests: &HashSet<String>) {
        self.lose("blob", digests)
    }
}

/// What the writer loses of what it minted since its last push.
#[derive(Clone, Copy, Debug)]
enum Lost {
    /// One tree node below the head's root.
    Node,
    /// The bytes of a blob it imported.
    Blob,
    /// The bytes of a value too large for its row.
    Spill,
}

/// What the writer wrote, so a reader can check it all.
struct Written {
    /// How many residents the head names.
    residents: usize,
    /// The bytes of the blob it imported, and the blob, for [`Lost::Blob`].
    blob: Option<(Entity, Vec<u8>)>,
    /// The spilled value, for [`Lost::Spill`].
    spilled: Option<Value>,
}

/// The outcome of a push from a writer that lost `lost`, kept on
/// `storage` at `location` and reached on disk through `disk`.
/// `published` says whether the writer pushed once before it wrote what
/// it loses, so the push has a base, or pushes for the first time.
async fn push_after_losing<S: PeerSpace>(
    s3: &S3Address,
    seed: &Seed,
    storage: Storage<S>,
    location: Location,
    disk: &impl Losing,
    lost: Lost,
    published: bool,
) -> Result<()> {
    let credential: SignerCredential = seed.credential("writer").await?;
    let profile = open_peer_as(storage.clone(), location.clone(), credential.clone()).await?;
    let operator = session_of(&profile).await?;
    let site = s3_site_address(s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let space = seed.name("lost");
    let repository = profile
        .space(&space)
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let did = repository.did();
    let origin = connect("origin", site, did.clone(), &operator).await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(upstream).perform(&operator).await?;

    let mut residents = 0;
    let base = if published {
        for batch in 0..4 {
            branch
                .commit(stream::iter(super::residents(batch)))
                .perform(&operator)
                .await?;
            residents += 75;
        }
        let pushed = branch.push().perform(&operator).await?;
        Some(pushed.context("the first push lands")?.tree)
    } else {
        None
    };

    let blobs_before = disk.blobs(&did);
    for batch in 4..6 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
        residents += 75;
    }
    let mut written = Written {
        residents,
        blob: None,
        spilled: None,
    };
    match lost {
        Lost::Node => {}
        Lost::Blob => {
            let bytes: Vec<u8> = (0..20_000u32).map(|i| (i % 251) as u8).collect();
            let blob = Blob::import(stream::iter(vec![Ok(bytes.clone())]))
                .write((&branch).into())
                .perform(&operator)
                .await?;
            written.blob = Some((blob, bytes));
        }
        Lost::Spill => {
            let inline = dialog_search_tree::Manifest::default().inline_n as usize;
            let value = Value::String("s".repeat(inline + 1));
            branch
                .commit(stream::iter(vec![Instruction::Assert(
                    Fact {
                        the: "doc/body".parse()?,
                        of: "doc:spilled".parse()?,
                        is: value.clone(),
                    },
                    dialog_corpus::Cardinality::Many,
                )]))
                .perform(&operator)
                .await?;
            written.spilled = Some(value);
        }
    }
    let head = branch.revision().context("the writer has a head")?;

    // What the writer loses: what it minted since the base, which no
    // other store ever held.
    match lost {
        Lost::Node => {
            let root = NodeHash::from(*head.tree.hash());
            let held = reachable_blocks(&operator, &did, [root.clone()]).await?;
            let shared = match &base {
                Some(base) => {
                    reachable_blocks(&operator, &did, [NodeHash::from(*base.hash())]).await?
                }
                None => HashSet::new(),
            };
            let mut minted: Vec<String> = held
                .difference(&shared)
                .filter(|hash| **hash != root)
                .map(|hash| hash.as_bytes().as_slice().to_base58())
                .collect();
            minted.sort();
            let digest = minted
                .first()
                .context("the write minted a node below the root")?
                .clone();
            drop(operator);
            drop(profile);
            disk.lose_blocks(&did, &HashSet::from([digest]));
        }
        Lost::Blob | Lost::Spill => {
            let added: HashSet<String> = disk
                .blobs(&did)
                .difference(&blobs_before)
                .cloned()
                .collect();
            assert!(!added.is_empty(), "the write kept bytes in the blob store");
            drop(operator);
            drop(profile);
            disk.lose_blobs(&did, &added);
        }
    }

    // A restart: nothing the writer kept in memory answers for its store.
    let profile = open_peer_as(storage, location, credential).await?;
    let operator = session_of(&profile).await?;
    let repository = profile.space(&space).open().perform(&operator).await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    assert_eq!(
        branch.revision().as_ref(),
        Some(&head),
        "the head survives the restart"
    );

    let pushed = branch.push().perform(&operator).await;

    // A second replica, which holds nothing, reads what the remote holds.
    let (reader_operator, reader_profile) = test_session_with_peer().await;
    reader_profile
        .secrets()
        .site(s3_site_address(s3))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&reader_profile)
        .await?;
    let reader_repository = reader_profile
        .space(unique_name("lost-reader"))
        .open()
        .perform(&reader_operator)
        .await?;
    let reader_origin = connect("origin", s3_site_address(s3), did, &reader_operator).await?;
    let reader = reader_repository
        .branch("main")
        .open()
        .perform(&reader_operator)
        .await?;
    let reader_upstream = reader_origin
        .branch("main")
        .open()
        .perform(&reader_operator)
        .await?;
    reader
        .set_upstream(reader_upstream)
        .perform(&reader_operator)
        .await?;
    // The reader brings every block and blob of the head local: a hole
    // anywhere in it fails the pull, whichever region the hole is in.
    let served = reader
        .pull(crate::Download::Everything)
        .perform(&reader_operator)
        .await
        .context(format!(
            "after the push from a writer that lost a {lost:?} ({}), the remote \
             serves a head a replica cannot download",
            match &pushed {
                Ok(_) => "the push returned Ok".to_string(),
                Err(error) => format!("the push failed: {error}"),
            }
        ))?
        .map(|revision| revision.tree);

    match pushed {
        Err(error) => {
            assert_eq!(
                served, base,
                "a refused push leaves the remote's head where it was ({error})"
            );
            Ok(())
        }
        Ok(published) => {
            assert_eq!(
                served,
                published.map(|revision| revision.tree),
                "the remote serves the head the push published"
            );
            reads_everything(&reader, &reader_operator, &written)
                .await
                .context(format!(
                    "the push after losing a {lost:?} from the writer's store \
                     returned Ok, and published a head the remote cannot serve"
                ))
        }
    }
}

/// `reader` reads every resident, blob and spilled value the writer wrote.
async fn reads_everything<S: PeerSpace>(
    reader: &Branch,
    env: &Peer<S, dialog_peer::Session>,
    written: &Written,
) -> Result<()> {
    let names = reader
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(env)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(names.len(), written.residents, "every resident is read");
    if let Some((blob, bytes)) = &written.blob {
        let mut source = Blob::from(blob.clone())
            .read(reader.into())
            .perform(env)
            .await?;
        let mut read = Vec::new();
        while let Some(chunk) = source.next().await? {
            read.extend(chunk);
        }
        assert_eq!(&read, bytes, "the blob's bytes are read");
    }
    if let Some(value) = &written.spilled {
        let bodies = reader
            .claims()
            .select(Selector::new().the("doc/body".parse()?))
            .to_owned()
            .perform(env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            bodies.into_iter().map(|fact| fact.is).collect::<Vec<_>>(),
            vec![value.clone()],
            "the spilled value is read"
        );
    }
    Ok(())
}

/// [`push_after_losing`] on a volatile store.
async fn in_memory(s3: &S3Address, seed: u64, lost: Lost, published: bool) -> Result<()> {
    let seed = Seed::new(seed);
    let _entropy = seed.entropy();
    let storage = test_storage().await;
    let location = Location::profile(seed.name("lost-writer"));
    push_after_losing(
        s3,
        &seed,
        storage.clone(),
        location,
        &storage,
        lost,
        published,
    )
    .await
}

/// [`push_after_losing`] on the filesystem, in a directory of its own.
#[cfg(not(target_arch = "wasm32"))]
async fn on_disk(s3: &S3Address, seed: u64, lost: Lost, published: bool) -> Result<()> {
    use dialog_effects::storage::Directory;
    use dialog_storage::provider::storage::NativeSpace;
    let seed = Seed::new(seed);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let storage = dialog_peer::helpers::test_owned(Storage::<NativeSpace>::default()).await;
    let location = Location::new(
        Directory::At(root.path().to_string_lossy().into_owned()),
        seed.name("lost-writer"),
    );
    let disk = OnDisk(root.path().to_path_buf());
    push_after_losing(s3, &seed, storage, location, &disk, lost, published).await
}

/// A replica that lost a tree node it minted does not publish a head
/// above it to its sole remote: the push refuses and leaves the remote's
/// head where it was, or the remote serves every block of the head.
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node(s3: S3Address) -> Result<()> {
    in_memory(&s3, 1101, Lost::Node, true).await
}

/// [`it_does_not_publish_above_a_lost_node`] on a first push, which has
/// no base: the remote holds nothing of the repository yet.
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node_on_a_first_push(s3: S3Address) -> Result<()> {
    in_memory(&s3, 1102, Lost::Node, false).await
}

/// [`it_does_not_publish_above_a_lost_node`] with a lost blob's bytes.
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_blob(s3: S3Address) -> Result<()> {
    in_memory(&s3, 1103, Lost::Blob, true).await
}

/// [`it_does_not_publish_above_a_lost_node`] with a lost spilled value.
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_spill(s3: S3Address) -> Result<()> {
    in_memory(&s3, 1104, Lost::Spill, true).await
}

/// [`it_does_not_publish_above_a_lost_node`] on the filesystem.
///
/// Native only: the filesystem provider is the native one. The browser
/// keeps a replica in IndexedDB and OPFS, which this file cannot reach
/// to lose a block; the web run of
/// [`it_does_not_publish_above_a_lost_node`] covers the volatile store
/// there.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1105, Lost::Node, true).await
}

/// [`it_does_not_publish_above_a_lost_node_on_a_first_push`] on the
/// filesystem. Native only, as
/// [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node_on_a_first_push_on_disk(
    s3: S3Address,
) -> Result<()> {
    on_disk(&s3, 1106, Lost::Node, false).await
}

/// [`it_does_not_publish_above_a_lost_blob`] on the filesystem. Native
/// only, as [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_blob_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1107, Lost::Blob, true).await
}

/// [`it_does_not_publish_above_a_lost_spill`] on the filesystem. Native
/// only, as [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_spill_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1108, Lost::Spill, true).await
}
