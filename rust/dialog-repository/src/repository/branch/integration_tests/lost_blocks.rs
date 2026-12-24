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
use crate::{PushError, Unheld};
use base58::ToBase58 as _;
use dialog_credentials::SignerCredential;
// The native build has these from the parent module.
use dialog_capability::Provider as CapabilityProvider;
use dialog_common::ConditionalSync;
use dialog_effects::archive::Get as BlockGet;
#[cfg(feature = "web-integration-tests")]
use dialog_effects::archive::prelude::{CatalogExt as _, GetBlockExt as _};
use dialog_varsig::Did;
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
use std::fs;
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
use std::path::PathBuf;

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
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
struct OnDisk(PathBuf);

#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
impl OnDisk {
    /// Every file under the root whose directory is named `directory`.
    fn files(&self, directory: &str) -> Vec<PathBuf> {
        let mut found = Vec::new();
        let mut pending = vec![self.0.clone()];
        while let Some(dir) = pending.pop() {
            let Ok(entries) = fs::read_dir(&dir) else {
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
                fs::remove_file(&path).expect("a lost file is removed");
                lost += 1;
            }
        }
        assert_eq!(lost, digests.len(), "every file to lose was held");
    }
}

#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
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
    let lost_digests = match lost {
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
            let digests = HashSet::from([digest]);
            disk.lose_blocks(&did, &digests);
            digests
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
            added
        }
    };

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
            let named = match (&error, lost) {
                (
                    PushError::Unheld {
                        missing: Unheld::Node(hash),
                        ..
                    },
                    Lost::Node,
                )
                | (
                    PushError::Unheld {
                        missing: Unheld::Blob(hash),
                        ..
                    },
                    Lost::Blob,
                )
                | (
                    PushError::Unheld {
                        missing: Unheld::SpilledValue(hash),
                        ..
                    },
                    Lost::Spill,
                ) => hash.as_bytes().as_slice().to_base58(),
                _ => panic!("the push is refused for the lost {lost:?}, not {error:?}"),
            };
            assert!(
                lost_digests.contains(&named),
                "the refusal names what was lost: {named} is not in {lost_digests:?}"
            );
            assert_eq!(
                served, base,
                "a refused push leaves the remote's head where it was ({error})"
            );
            // Nothing of the head was written: its root is not on the
            // remote, so no node above the hole landed.
            let root = NodeHash::from(*head.tree.hash());
            let on_remote: Option<Vec<u8>> = Subject::from(reader_origin.did())
                .reader()
                .archive()
                .catalog("index")
                .get(root)
                .perform(&reader_origin.connection(&reader_operator))
                .await?;
            assert!(
                on_remote.is_none(),
                "the refused push uploaded the head's root"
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
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
async fn on_disk(s3: &S3Address, seed: u64, lost: Lost, published: bool) -> Result<()> {
    use dialog_effects::storage::Directory;
    use dialog_peer::helpers::test_owned;
    use dialog_storage::provider::storage::NativeSpace;
    let seed = Seed::new(seed);
    let _entropy = seed.entropy();
    let root = tempfile::tempdir()?;
    let storage = test_owned(Storage::<NativeSpace>::default()).await;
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
/// Native only, and run under `integration-tests` (the native job): the
/// filesystem provider is the native one, and the browser keeps a replica
/// in IndexedDB and OPFS, which this file cannot reach to lose a block.
/// Both gates are needed: the target gate keeps it out of wasm builds,
/// and the feature gate keeps the test macro's native wrapper from
/// launching a wasm inner test that does not exist. The volatile twin
/// [`it_does_not_publish_above_a_lost_node`] covers the browser and the
/// cross-target job.
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1105, Lost::Node, true).await
}

/// [`it_does_not_publish_above_a_lost_node_on_a_first_push`] on the
/// filesystem. Native only, as
/// [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_node_on_a_first_push_on_disk(
    s3: S3Address,
) -> Result<()> {
    on_disk(&s3, 1106, Lost::Node, false).await
}

/// [`it_does_not_publish_above_a_lost_blob`] on the filesystem. Native
/// only, as [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_blob_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1107, Lost::Blob, true).await
}

/// [`it_does_not_publish_above_a_lost_spill`] on the filesystem. Native
/// only, as [`it_does_not_publish_above_a_lost_node_on_disk`] says.
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
#[dialog_common::test]
async fn it_does_not_publish_above_a_lost_spill_on_disk(s3: S3Address) -> Result<()> {
    on_disk(&s3, 1108, Lost::Spill, true).await
}

/// The existence checks a push asked the remote, by what was asked: tree
/// nodes (a forked catalog get) and blobs (a forked blob read).
fn checks<P>(env: &Counting<P>) -> (u64, u64) {
    let mut nodes = 0;
    let mut blobs = 0;
    for (name, count) in env.snapshot() {
        if name.contains("Fork<") && name.contains("archive::Get") {
            nodes += count;
        }
        if name.contains("Fork<") && name.contains("blob::Read") {
            blobs += count;
        }
    }
    (nodes, blobs)
}

/// What a push from a replica that holds every block costs in existence
/// checks: a small write, then a large one with a blob and a spilled value.
#[dialog_common::test]
async fn it_counts_the_checks_of_a_push_from_a_full_replica(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repository, branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "full-checks").await?;
    for batch in 0..4 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
    }
    branch.push().perform(&operator).await?;
    let env = Counting::new(operator.clone());

    branch
        .commit(stream::iter(vec![named("user:small", "Small")]))
        .perform(&operator)
        .await?;
    env.reset();
    branch.push().perform(&env).await?;
    let small = checks(&env);

    for batch in 4..6 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
    }
    Blob::import(stream::iter(vec![Ok(b"full replica blob".repeat(64))]))
        .write((&branch).into())
        .perform(&operator)
        .await?;
    let inline = dialog_search_tree::Manifest::default().inline_n as usize;
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "doc/body".parse()?,
                of: "doc:large".parse()?,
                is: Value::String("l".repeat(inline + 1)),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    env.reset();
    branch.push().perform(&env).await?;
    let large = checks(&env);
    assert_eq!(small, (0, 0), "a small write asks the remote nothing");
    assert_eq!(
        large,
        (0, 0),
        "a large write with a blob and a spilled value asks the remote nothing"
    );
    Ok(())
}

/// What a push from a replica that adopted the remote's head by reference
/// and read none of it costs in existence checks: a small write, then a
/// large one.
#[dialog_common::test]
async fn it_counts_the_checks_of_a_push_from_a_lazy_replica(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1110);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;
    devices.name("user:bob", "Bob").await?;
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let small = checks(&devices.env);

    for batch in 4..6 {
        devices
            .bob
            .commit(stream::iter(super::residents(batch)))
            .perform(&devices.env)
            .await?;
    }
    devices.env.reset();
    devices.bob.push().perform(&devices.env).await?;
    let large = checks(&devices.env);
    // The small write is buffered against a child of the root the
    // replica never read: that child is on the push's frontier, and the
    // base names it, so the remote is not asked about it.
    assert_eq!(small, (0, 0), "a small write asks the remote nothing");
    assert_eq!(large, (0, 0), "a large write asks the remote nothing");
    Ok(())
}

/// What a push of a head adopted by reference costs in existence checks
/// when it goes to a new branch of the same remote: the push has no base,
/// so nothing local says the remote holds what the head holds by
/// reference.
#[dialog_common::test]
async fn it_counts_the_checks_of_a_push_of_an_adopted_head_to_a_new_branch(
    s3: S3Address,
) -> Result<()> {
    let seed = Seed::new(1111);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;
    let did = devices.alice.subject().did().clone();
    let origin = connect("origin", s3_site_address(&s3), did, &devices.env).await?;
    let feature = origin
        .branch("feature")
        .open()
        .perform(&devices.env)
        .await?;
    devices.env.reset();
    let pushed = devices.bob.push().to(&feature).perform(&devices.env).await;
    let adopted = checks(&devices.env);
    assert!(
        pushed?.is_some(),
        "the adopted head lands on the new branch"
    );
    assert_eq!(
        adopted,
        (1, 0),
        "one check: the root of the head, held by reference, which nothing \
         local says the remote holds"
    );
    Ok(())
}

/// The nodes under `head` this replica holds and `base` does not name,
/// the root left out, as base58 digests, each with whether it is an index
/// node: what the replica minted since `base`.
async fn minted_below<Env>(
    env: &Env,
    subject: &Did,
    head: &NodeHash,
    base: &NodeHash,
) -> Result<Vec<(String, bool)>>
where
    Env: CapabilityProvider<BlockGet> + ConditionalSync,
{
    use dialog_effects::archive::prelude::ArchiveScope;
    let held = reachable_blocks(env, subject, [head.clone()]).await?;
    let shared = reachable_blocks(env, subject, [base.clone()]).await?;
    let catalog = ArchiveScope::new(Subject::from(subject.clone())).index();
    let mut minted = Vec::new();
    for hash in held.difference(&shared).filter(|hash| *hash != head) {
        let Some(bytes) = catalog.clone().get(hash.clone()).perform(env).await? else {
            continue;
        };
        let node =
            dialog_search_tree::PersistentNode::<Key, State<Datum>>::try_from(Buffer::from(bytes))?;
        let index = matches!(node.body(), NodeBody::Index(_));
        minted.push((hash.as_bytes().as_slice().to_base58(), index));
    }
    minted.sort();
    Ok(minted)
}

/// The author of [`lost_under_an_adopted_head`]: a repository on the
/// remote whose head it published.
struct Author {
    operator: Peer<VolatileSpace, dialog_peer::Session>,
    /// The profile the author's spaces are kept under, held for the test.
    _profile: Peer<VolatileSpace>,
    origin: crate::ConnectedReplica,
    subject: Did,
    published: Revision,
    batches: usize,
}

/// Publish a repository of four batches to the remote at `s3`.
async fn author(s3: &S3Address, seed: &Seed) -> Result<Author> {
    let site = s3_site_address(s3);
    let (author_operator, author_profile) = seed.session_with_peer().await;
    author_profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&author_profile)
        .await?;
    let authored = author_profile
        .space(seed.name("adopted-author"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&author_operator)
        .await?;
    let subject = authored.did();
    let author_origin = connect("origin", site.clone(), subject.clone(), &author_operator).await?;
    let author = authored
        .branch("main")
        .open()
        .perform(&author_operator)
        .await?;
    let author_upstream = author_origin
        .branch("main")
        .open()
        .perform(&author_operator)
        .await?;
    author
        .set_upstream(author_upstream)
        .perform(&author_operator)
        .await?;
    let batches = 4;
    for batch in 0..batches {
        author
            .commit(stream::iter(super::residents(batch)))
            .perform(&author_operator)
            .await?;
    }
    let published = author
        .push()
        .perform(&author_operator)
        .await?
        .context("the author publishes")?;

    Ok(Author {
        operator: author_operator,
        _profile: author_profile,
        origin: author_origin,
        subject,
        published,
        batches,
    })
}

/// Which node the follower of [`lost_under_an_adopted_head`] loses, of
/// those it minted below its head's root, sorted by digest.
#[derive(Clone, Copy, Debug)]
enum Pick {
    /// The first leaf.
    Leaf,
    /// The node at this place, leaf or index, counted round from the
    /// first when the follower minted fewer.
    At(usize),
}

/// A replica that adopted the remote's head by root (a lazy pull that
/// reads none of it), wrote two batches on it and lost one node it minted
/// (`pick`), pushes to its sole remote: the push is refused with
/// [`Unheld::Node`] naming the lost node, the remote keeps its head, and
/// the head's root is not on the remote. Answers how many nodes the
/// follower minted below the root.
async fn lost_under_an_adopted_head(
    s3: &S3Address,
    seed: &Seed,
    author: &Author,
    pick: Pick,
) -> Result<usize> {
    let site = s3_site_address(s3);
    let Author {
        operator: author_operator,
        origin: author_origin,
        subject,
        published,
        batches,
        ..
    } = author;
    let batches = *batches;

    // The follower, on a store this test can reach to lose a block.
    let storage = test_storage().await;
    let location = Location::profile(seed.name("adopted-follower"));
    let credential: SignerCredential = seed.credential("follower").await?;
    let profile = open_peer_as(storage.clone(), location.clone(), credential.clone()).await?;
    let operator = session_of(&profile).await?;
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let space = seed.name("adopted-replica");
    let repository = profile.space(&space).open().perform(&operator).await?;
    let local = repository.did();
    let origin = connect("origin", site.clone(), subject.clone(), &operator).await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(upstream).perform(&operator).await?;
    branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .context("the follower adopts the head by root")?;
    for batch in batches..batches + 2 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
    }
    let head = branch.revision().context("the follower has a head")?;
    let root = NodeHash::from(*head.tree.hash());
    let minted = minted_below(
        &operator,
        &local,
        &root,
        &NodeHash::from(*published.tree.hash()),
    )
    .await?;
    let digest = match pick {
        Pick::Leaf => minted
            .iter()
            .find(|(_, index)| !index)
            .map(|(digest, _)| digest.clone())
            .context(format!("the write minted a leaf: {minted:?}"))?,
        Pick::At(at) => minted
            .get(at % minted.len().max(1))
            .map(|(digest, _)| digest.clone())
            .context(format!(
                "the write minted a node below the root: {minted:?}"
            ))?,
    };
    drop(operator);
    drop(profile);
    let lost = HashSet::from([digest]);
    storage.lose_blocks(&local, &lost);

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

    let served = author_origin
        .branch("main")
        .open()
        .perform(author_operator)
        .await?
        .fetch()
        .perform(author_operator)
        .await?
        .map(|revision| revision.tree);
    let root_on_remote: Option<Vec<u8>> = Subject::from(author_origin.did())
        .reader()
        .archive()
        .catalog("index")
        .get(root)
        .perform(&author_origin.connection(author_operator))
        .await?;
    assert!(
        matches!(
            &pushed,
            Err(PushError::Unheld { missing: Unheld::Node(hash), .. })
                if lost.contains(&hash.as_bytes().as_slice().to_base58())
        ),
        "the push from a follower that lost {pick:?} of {minted:?} is refused for it: \
         {pushed:?}"
    );
    assert_eq!(
        served,
        Some(published.tree.clone()),
        "the remote keeps the author's head"
    );
    assert!(
        root_on_remote.is_none(),
        "the refused push uploaded the head's root"
    );
    Ok(minted.len())
}

/// A follower that adopted the remote's head by root and lost a leaf it
/// minted on it does not publish above the leaf.
#[dialog_common::test]
async fn it_refuses_a_lost_leaf_under_an_adopted_head(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1301);
    let _entropy = seed.entropy();
    let author = author(&s3, &seed).await?;
    lost_under_an_adopted_head(&s3, &seed, &author, Pick::Leaf).await?;
    Ok(())
}

/// [`it_refuses_a_lost_leaf_under_an_adopted_head`] for every place of
/// the nodes a follower mints, one follower a place: whichever step of
/// the push meets the lost node first (the check that the head holds the
/// remote's, which reads the head's context region, or the upload's
/// closure check), the push is refused with [`Unheld::Node`] naming it,
/// not as a remote it could not read. Each follower draws identifiers of
/// its own, so the trees they mint differ. Natively, one of them loses
/// the leaf the check reads before the upload: the case the wasm run of
/// `it_refuses_a_lost_leaf_under_an_adopted_head` met, where the push
/// answered with `PushError::Unreachable`.
#[dialog_common::test]
async fn it_refuses_each_lost_node_under_an_adopted_head(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1302);
    let _entropy = seed.entropy();
    let author = author(&s3, &seed).await?;
    let (mut at, mut places) = (0, 1);
    while at < places {
        let minted = lost_under_an_adopted_head(&s3, &seed, &author, Pick::At(at)).await?;
        places = places.max(minted);
        at += 1;
    }
    Ok(())
}

/// A writer that pushed to two remotes (the second a bucket of its own)
/// and lost a node it minted since refuses the next push: with another
/// remote to forward from, a node held by no store is refused with
/// [`Unheld::Node`] too, and neither remote moves.
#[dialog_common::test]
async fn it_refuses_a_lost_node_with_two_remotes(s3: S3Address) -> Result<()> {
    let seed = Seed::new(1303);
    let _entropy = seed.entropy();
    let mirror_address = S3Address {
        bucket: format!("{}-lost-mirror", s3.bucket),
        ..s3.clone()
    };
    let storage = test_storage().await;
    let location = Location::profile(seed.name("two-remotes"));
    let credential: SignerCredential = seed.credential("writer").await?;
    let profile = open_peer_as(storage.clone(), location.clone(), credential.clone()).await?;
    let operator = session_of(&profile).await?;
    for address in [&s3, &mirror_address] {
        profile
            .secrets()
            .site(s3_site_address(address))
            .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
            .perform(&profile)
            .await?;
    }
    let space = seed.name("two-remotes-space");
    let repository = profile
        .space(&space)
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let did = repository.did();
    let origin = connect("origin", s3_site_address(&s3), did.clone(), &operator).await?;
    let mirror = connect(
        "mirror",
        s3_site_address(&mirror_address),
        did.clone(),
        &operator,
    )
    .await?;
    let branch = repository.branch("main").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    branch.set_upstream(upstream).perform(&operator).await?;
    for batch in 0..4 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
    }
    let base = branch
        .push()
        .perform(&operator)
        .await?
        .context("the first push lands")?;
    let mirrored = mirror.branch("main").open().perform(&operator).await?;
    branch
        .push()
        .to(&mirrored)
        .perform(&operator)
        .await?
        .context("the push to the mirror lands")?;

    for batch in 4..6 {
        branch
            .commit(stream::iter(super::residents(batch)))
            .perform(&operator)
            .await?;
    }
    let head = branch.revision().context("the writer has a head")?;
    let root = NodeHash::from(*head.tree.hash());
    let minted = minted_below(&operator, &did, &root, &NodeHash::from(*base.tree.hash())).await?;
    let digest = minted
        .first()
        .map(|(digest, _)| digest.clone())
        .context("the write minted a node below the root")?;
    drop(operator);
    drop(profile);
    let lost = HashSet::from([digest]);
    storage.lose_blocks(&did, &lost);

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
    let refused_for_the_lost_node = |error: &PushError| {
        matches!(
            error,
            PushError::Unheld { missing: Unheld::Node(hash), .. }
                if lost.contains(&hash.as_bytes().as_slice().to_base58())
        )
    };
    assert!(
        match &pushed {
            Err(PushError::Partial { unreached, .. }) => unreached
                .iter()
                .all(|(_, error)| refused_for_the_lost_node(error)),
            Err(error) => refused_for_the_lost_node(error),
            Ok(_) => false,
        },
        "the push is refused for the lost node: {pushed:?}"
    );
    for (name, address) in [("origin", &s3), ("mirror", &mirror_address)] {
        let remote = connect(name, s3_site_address(address), did.clone(), &operator).await?;
        let served = remote
            .branch("main")
            .open()
            .perform(&operator)
            .await?
            .fetch()
            .perform(&operator)
            .await?
            .map(|revision| revision.tree);
        assert_eq!(served, Some(base.tree.clone()), "{name} keeps its head");
        let root_on_remote: Option<Vec<u8>> = Subject::from(remote.did())
            .reader()
            .archive()
            .catalog("index")
            .get(root.clone())
            .perform(&remote.connection(&operator))
            .await?;
        assert!(
            root_on_remote.is_none(),
            "the refused push uploaded the head's root to {name}"
        );
    }
    Ok(())
}
