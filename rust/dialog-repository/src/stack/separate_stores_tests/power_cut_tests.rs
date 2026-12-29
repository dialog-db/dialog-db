//! A replica's folder as a power cut may leave it: the branch head in place,
//! and files written under new names just before it without their content, or
//! not there at all. Native only, as the folder is: a browser keeps blocks in
//! its database, which lands whole.

use std::collections::BTreeSet;
use std::env::temp_dir;
use std::path::PathBuf;

use base58::{FromBase58 as _, ToBase58 as _};

use dialog_corpus::{Asset, Instruction};
use dialog_effects::blob::{BlobError, BlobReader, ByteRange};

use super::*;
use crate::{Blob, ResolveError, Unheld};

/// How a file that was written last stands after the cut.
#[derive(Clone, Copy, Debug)]
enum Left {
    /// With its name and no content.
    Empty,
    /// With its name and the first half of its content.
    Cut,
    /// With its name and its length, and zeros for its content.
    Zeros,
    /// Not at all.
    Missing,
}

/// Leave the file at `path` as the cut does.
fn damage(path: &Path, left: Left) -> Result<()> {
    let held = fs::read(path)?;
    match left {
        Left::Empty => fs::write(path, b"")?,
        Left::Cut => fs::write(path, &held[..held.len() / 2])?,
        Left::Zeros => fs::write(path, vec![0; held.len()])?,
        Left::Missing => fs::remove_file(path)?,
    }
    Ok(())
}

/// Every file in an archive below `at`.
fn blocks(at: &Path, into: &mut BTreeSet<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(at)? {
        let path = entry?.path();
        if path.is_dir() {
            blocks(&path, into)?;
        } else if path.components().any(|part| part.as_os_str() == "archive") {
            into.insert(path);
        }
    }
    Ok(())
}

/// Two replicas in folders of their own, and what opens the first again
/// from its folder, sharing nothing in memory.
struct Homes {
    a: Apart<NativeSpace>,
    b: Apart<NativeSpace>,
    seed: Seed,
    home: PathBuf,
    /// A second remote, which neither tracks.
    mirror: SiteAddress,
}

impl Homes {
    async fn new(value: u64, root: &Path) -> Result<Homes> {
        let seed = Seed::new(value);
        let peers = filesystem_peers(&seed, 2, root).await?;
        let (replicas, mut mirrors) = apart_mirrored(&seed, peers, 1).await?;
        let (a, b) = pair(replicas);
        Ok(Homes {
            a,
            b,
            seed,
            home: root.join("replica-0"),
            mirror: mirrors.remove(0),
        })
    }

    fn blocks(&self) -> Result<BTreeSet<PathBuf>> {
        let mut found = BTreeSet::new();
        blocks(&self.home, &mut found)?;
        Ok(found)
    }

    /// Leave every block file that is not among `before` as the cut does.
    fn cut(&self, before: &BTreeSet<PathBuf>, left: Left) -> Result<Vec<PathBuf>> {
        let after = self.blocks()?;
        let new: Vec<PathBuf> = after.difference(before).cloned().collect();
        assert!(!new.is_empty(), "blocks were written");
        for path in &new {
            damage(path, left)?;
        }
        Ok(new)
    }

    /// The file the first replica keeps of the blob `entity`.
    fn blob(&self, entity: &Entity) -> Result<PathBuf> {
        let hash = entity.blob_hash().expect("a blob's entity");
        let name = hash.to_base58();
        let mut under = vec![self.home.clone()];
        while let Some(at) = under.pop() {
            for entry in fs::read_dir(at)? {
                let path = entry?.path();
                if path.is_dir() {
                    under.push(path);
                } else if path.ends_with(Path::new("blob").join(&name)) {
                    return Ok(path);
                }
            }
        }
        Err(anyhow!("no file of {name}"))
    }

    /// Take the remotes away.
    fn go_offline(&self, root: &Path) -> Result<()> {
        for (at, remote) in fs::read_dir(temp_dir())?.enumerate() {
            let remote = remote?.path();
            let name = remote.file_name().and_then(|name| name.to_str());
            if name.is_some_and(|name| name.starts_with(&self.seed.name("apart-remote")[..29])) {
                fs::rename(&remote, root.join(format!("away-{at}")))?;
            }
        }
        Ok(())
    }

    async fn open(&self) -> Result<Apart<NativeSpace>> {
        let (operator, repository) = self.repository().await?;
        let branch = repository.branch("main").open().perform(&operator).await?;
        let stack = branch.stack().perform(&operator).await?;
        Ok(Apart {
            name: self.a.name.clone(),
            profile: self.a.profile.clone(),
            operator,
            repository,
            origin: self.a.origin.clone(),
            stack,
        })
    }

    async fn repository(&self) -> Result<(Peer<NativeSpace, Session>, Repository)> {
        let own = self.seed.value().wrapping_mul(64).wrapping_add(1);
        let (operator, profile) = seeded_on_the_filesystem(&Seed::new(own), &self.home).await?;
        let name = format!("apart-replica-{:016x}-2", self.seed.value());
        let repository = profile.space(name).open().perform(&operator).await?;
        Ok((operator, repository))
    }
}

/// The cut comes after a sync, so the remote holds every block: the replica
/// opens, reads all it held, commits and syncs, and the damaged files it read
/// hold their blocks again.
#[dialog_common::test]
async fn it_fetches_the_blocks_a_power_cut_damaged_after_a_sync() -> Result<()> {
    for (at, left) in [Left::Empty, Left::Zeros, Left::Missing]
        .into_iter()
        .enumerate()
    {
        let root = tempfile::tempdir()?;
        let homes = Homes::new(2_387 + at as u64, root.path()).await?;
        homes.a.write("first").await?;
        homes.a.sync(Download::MinimalRanges).await?;
        homes.b.sync(Download::MinimalRanges).await?;
        homes.b.write("theirs").await?;
        homes.b.sync(Download::MinimalRanges).await?;
        homes.a.write("last").await?;
        let before = homes.blocks()?;
        homes.a.sync(Download::MinimalRanges).await?;
        let new = homes.cut(&before, left)?;

        let a = homes.open().await?;
        let held = ["first", "last", "theirs"];
        assert_eq!(a.read().await?, ids(&held), "{left:?}: reads what it held");
        a.write("later").await?;
        a.sync(Download::MinimalRanges).await?;
        homes.b.sync(Download::MinimalRanges).await?;
        let all = ids(&["first", "last", "later", "theirs"]);
        assert_eq!(a.read().await?, all, "{left:?}: goes on");
        assert_eq!(homes.b.read().await?, all, "{left:?}: the peer has it");

        let mut whole = 0;
        for path in new.iter().filter(|path| path.exists()) {
            let name = path.file_name().and_then(|name| name.to_str());
            let name = name.and_then(|name| name.from_base58().ok());
            let hash = Blake3Hash::hash(&fs::read(path)?);
            whole += usize::from(name.as_deref() == Some(hash.as_bytes()));
        }
        assert!(whole > 0, "{left:?}: what was read is whole again");

        // What was fetched is kept: the next opening needs no remote.
        homes.go_offline(root.path())?;
        assert_eq!(homes.open().await?.read().await?, all, "{left:?}: again");
    }
    Ok(())
}

/// The cut comes after a commit no remote has: nobody holds its blocks. The
/// replica does not open on part of them, and says which block it lacks.
#[dialog_common::test]
async fn it_says_which_block_a_power_cut_took_from_a_commit_nobody_else_has() -> Result<()> {
    for (at, left) in [Left::Empty, Left::Zeros, Left::Missing]
        .into_iter()
        .enumerate()
    {
        let root = tempfile::tempdir()?;
        let homes = Homes::new(2_397 + at as u64, root.path()).await?;
        homes.a.write("first").await?;
        homes.a.sync(Download::MinimalRanges).await?;
        let before = homes.blocks()?;
        homes.a.write("last").await?;
        let new = homes.cut(&before, left)?;

        let refused = homes.open().await.err().expect("it does not open");
        let said = format!("{refused:#}");
        let names = new.iter().filter_map(|path| path.file_name()?.to_str());
        assert!(
            names.into_iter().any(|name| said.contains(name)),
            "{left:?}: {said}"
        );
    }
    Ok(())
}

/// The file of the branch's head is empty. What it named is not known, so the
/// replica does not open as if it held less, not on what the remote has
/// either: a commit that was not synced would be gone without a word. It says
/// which file does not read, and opens again once that is put back.
#[dialog_common::test]
async fn it_says_that_a_head_does_not_read() -> Result<()> {
    let root = tempfile::tempdir()?;
    let homes = Homes::new(2_407, root.path()).await?;
    homes.a.write("first").await?;
    homes.a.sync(Download::MinimalRanges).await?;
    let replica = fs::read_dir(&homes.home)?
        .map(|entry| Ok(entry?.path()))
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .find(|path| path.to_string_lossy().contains("apart-replica"))
        .expect("the replica's folder");
    let head = replica.join("memory/branch/main/revision");
    let kept = fs::read(&head)?;
    fs::write(&head, b"")?;

    let (operator, repository) = homes.repository().await?;
    let opened = repository.branch("main").open().perform(&operator).await;
    assert!(
        matches!(
            &opened,
            Err(ResolveError::Damaged { cell, .. }) if cell == "branch/main/revision"
        ),
        "{:?}",
        opened.err()
    );
    assert_eq!(fs::read(&head)?, b"", "nothing is written over it");

    let other = repository.branch("other").open().perform(&operator).await?;
    other
        .transaction()
        .assert(AttributeStatement {
            the: QueryRelation::from("doc/title".parse::<Relation>()?),
            of: "doc:other".parse()?,
            is: Value::String("held".into()),
            cardinality: Some(Cardinality::One),
        })
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    assert!(other.revision().is_some(), "another branch goes on");

    fs::write(&head, kept)?;
    assert_eq!(homes.open().await?.read().await?, ids(&["first"]));
    Ok(())
}

/// An attached file longer than one chunk of a read.
fn attached() -> Vec<u8> {
    (0..200_000_u32).map(|at| (at % 251) as u8).collect()
}

async fn attach(to: &Apart<NativeSpace>, bytes: &[u8]) -> Result<Entity> {
    let chunks: Vec<Result<Vec<u8>, BlobError>> = vec![Ok(bytes.to_vec())];
    let write = Blob::import(stream::iter(chunks)).write(to.stack.primary().into());
    Ok(write.perform(&to.operator).await?)
}

async fn opened(at: &Apart<NativeSpace>, blob: Blob) -> Result<BlobReader, CommitError> {
    blob.read(at.stack.primary().into())
        .perform(&at.operator)
        .await
}

/// What a read of the whole of `entity` hands out, and how it ends.
async fn whole(at: &Apart<NativeSpace>, entity: &Entity) -> (Vec<u8>, Result<(), CommitError>) {
    let mut bytes = Vec::new();
    let mut reader = match opened(at, Blob::from(entity.clone())).await {
        Ok(reader) => reader,
        Err(error) => return (bytes, Err(error)),
    };
    loop {
        match reader.next().await {
            Ok(Some(chunk)) => bytes.extend(chunk),
            Ok(None) => return (bytes, Ok(())),
            Err(error) => return (bytes, Err(error.into())),
        }
    }
}

fn says_damaged<T>(read: &Result<T, CommitError>) -> bool {
    matches!(read, Err(CommitError::Blob(BlobError::Damaged { .. })))
}

/// A remote has the attached file. One that is empty, cut or gone here is
/// fetched before a byte is handed out. One with other bytes of the same
/// length ends its first read in an error, and the next read fetches it.
#[dialog_common::test]
async fn it_fetches_an_attached_file_a_power_cut_damaged() -> Result<()> {
    for (at, left) in [Left::Empty, Left::Cut, Left::Zeros, Left::Missing]
        .into_iter()
        .enumerate()
    {
        let root = tempfile::tempdir()?;
        let homes = Homes::new(2_417 + at as u64, root.path()).await?;
        let bytes = attached();
        let entity = attach(&homes.a, &bytes).await?;
        homes.a.sync(Download::MinimalRanges).await?;
        let file = homes.blob(&entity)?;
        damage(&file, left)?;
        let damaged = fs::read(&file).ok();

        let a = homes.open().await?;
        if matches!(left, Left::Zeros) {
            let (_, ended) = whole(&a, &entity).await;
            assert!(says_damaged(&ended), "{left:?}: {ended:?}");
            assert_eq!(
                fs::read(file.with_extension("damaged")).ok(),
                damaged,
                "{left:?}: what was there is kept"
            );
        }
        let (read, ended) = whole(&a, &entity).await;
        ended?;
        assert!(read == bytes, "{left:?}: {} bytes", read.len());
        assert!(fs::read(&file)? == bytes, "{left:?}: the file is whole");
        assert!(!file.with_extension("damaged").exists(), "{left:?}");

        homes.go_offline(root.path())?;
        let (read, ended) = whole(&homes.open().await?, &entity).await;
        ended?;
        assert!(read == bytes, "{left:?}: and needs no remote");
    }
    Ok(())
}

/// A read of a part checks the size: a cut file is fetched, one of the right
/// length is not looked into.
#[dialog_common::test]
async fn it_fetches_a_cut_attached_file_for_a_read_of_a_part() -> Result<()> {
    let root = tempfile::tempdir()?;
    let homes = Homes::new(2_421, root.path()).await?;
    let bytes = attached();
    let entity = attach(&homes.a, &bytes).await?;
    homes.a.sync(Download::MinimalRanges).await?;
    let file = homes.blob(&entity)?;
    let part = ByteRange {
        offset: 90_000,
        length: Some(20_000),
    };
    for (left, expected) in [
        (Left::Cut, bytes[90_000..110_000].to_vec()),
        (Left::Zeros, vec![0; 20_000]),
    ] {
        damage(&file, left)?;
        let blob = Blob::from(entity.clone()).slice(part);
        let mut reader = opened(&homes.a, blob).await?;
        let mut read = Vec::new();
        while let Some(chunk) = reader.next().await? {
            read.extend(chunk);
        }
        assert!(read == expected, "{left:?}: {} bytes", read.len());
    }
    Ok(())
}

/// Nobody else has the attached file. It is said to be damaged, not missing,
/// each time; what is left of it is kept; a push does not publish a head that
/// names it, and says why; and everything else goes on.
#[dialog_common::test]
async fn it_says_that_an_attached_file_nobody_else_has_is_damaged() -> Result<()> {
    for (at, left) in [Left::Empty, Left::Cut, Left::Zeros]
        .into_iter()
        .enumerate()
    {
        for read_first in [true, false] {
            let root = tempfile::tempdir()?;
            let value = 2_425 + 2 * at as u64 + u64::from(read_first);
            let homes = Homes::new(value, root.path()).await?;
            homes.a.write("first").await?;
            homes.a.sync(Download::MinimalRanges).await?;
            let entity = attach(&homes.a, &attached()).await?;
            let file = homes.blob(&entity)?;
            damage(&file, left)?;
            let damaged = fs::read(&file)?;

            let a = homes.open().await?;
            for _ in 0..if read_first { 2 } else { 0 } {
                let (_, ended) = whole(&a, &entity).await;
                assert!(says_damaged(&ended), "{left:?}: {ended:?}");
            }
            let pushed = a.stack.primary().push().perform(&a.operator).await;
            assert!(
                matches!(
                    &pushed,
                    Err(PushError::Unheld {
                        missing: Unheld::Damaged(_),
                        ..
                    })
                ),
                "{left:?}: {pushed:?}"
            );
            assert!(fs::read(file.with_extension("damaged"))? == damaged, "kept");

            a.write("later").await?;
            assert_eq!(a.read().await?, ids(&["first", "later"]), "{left:?}");
            homes.b.sync(Download::MinimalRanges).await?;
            assert_eq!(homes.b.read().await?, ids(&["first"]), "{left:?}");

            // The file is attached again, and the push goes through.
            assert_eq!(attach(&a, &attached()).await?, entity);
            a.sync(Download::MinimalRanges).await?;
            homes.b.sync(Download::MinimalRanges).await?;
            let (read, ended) = whole(&homes.b, &entity).await;
            ended?;
            assert!(read == attached(), "{left:?}: the peer has it");
        }
    }
    Ok(())
}

/// A push to a remote that lacks an attached file sends the good copy another
/// remote has where the one here is damaged.
#[dialog_common::test]
async fn it_pushes_a_damaged_attached_file_from_another_remote() -> Result<()> {
    for (at, left) in [Left::Empty, Left::Cut, Left::Zeros]
        .into_iter()
        .enumerate()
    {
        let root = tempfile::tempdir()?;
        let homes = Homes::new(2_433 + at as u64, root.path()).await?;
        let a = &homes.a;
        let entity = attach(a, &attached()).await?;
        a.sync(Download::MinimalRanges).await?;
        damage(&homes.blob(&entity)?, left)?;

        let mirror = connect("mirror", homes.mirror.clone(), a.origin.did(), &a.operator).await?;
        let target = mirror.branch("main").open().perform(&a.operator).await?;
        let push = a.stack.primary().push().to(&target);
        push.perform(&a.operator).await?;
        let hash = Blake3Hash::from(entity.blob_hash().expect("a blob's entity"));
        let sent = Subject::from(mirror.did())
            .reader()
            .archive()
            .blob()
            .read(hash);
        let mut sent = sent.perform(&mirror.connection(&a.operator)).await?;
        let mut bytes = Vec::new();
        while let Some(chunk) = sent.next().await? {
            bytes.extend(chunk);
        }
        assert!(bytes == attached(), "{left:?}: {} bytes", bytes.len());
    }
    Ok(())
}

/// A peer recorded a size that is not the file's. The file here is the one its
/// hash names, so it is read as before, with no remote.
#[dialog_common::test]
async fn it_reads_a_sound_attached_file_whose_size_a_peer_recorded_wrongly() -> Result<()> {
    let root = tempfile::tempdir()?;
    let homes = Homes::new(2_437, root.path()).await?;
    let entity = attach(&homes.a, &attached()).await?;
    homes.a.sync(Download::MinimalRanges).await?;
    homes.b.sync(Download::MinimalRanges).await?;
    let hash = entity.blob_hash().expect("a blob's entity");
    let wrong = Asset::stored(hash, 3).fact()?;
    let right = Asset::stored(hash, attached().len() as u64).fact()?;
    let edits = vec![Instruction::Retract(right), Instruction::Assert(wrong)];
    let commit = homes.b.stack.primary().commit(stream::iter(edits));
    commit.machinery().perform(&homes.b.operator).await?;
    homes.b.sync(Download::MinimalRanges).await?;
    homes.a.sync(Download::MinimalRanges).await?;
    let archive = homes.a.stack.primary().into();
    let size = Blob::from(entity.clone()).size(archive);
    assert_eq!(size.perform(&homes.a.operator).await?, Some(3));

    homes.go_offline(root.path())?;
    let (read, ended) = whole(&homes.a, &entity).await;
    ended?;
    assert!(read == attached());
    Ok(())
}
