//! A replica's folder as a power cut may leave it: the branch head in place,
//! and files written under new names just before it without their content, or
//! not there at all. Native only, as the folder is: a browser keeps blocks in
//! its database, which lands whole.

use std::collections::BTreeSet;
use std::env::temp_dir;
use std::path::PathBuf;

use base58::FromBase58 as _;

use super::*;
use crate::ResolveError;

/// How a file that was written last stands after the cut.
#[derive(Clone, Copy, Debug)]
enum Left {
    /// With its name and no content.
    Empty,
    /// With its name and its length, and zeros for its content.
    Zeros,
    /// Not at all.
    Missing,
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
}

impl Homes {
    async fn new(value: u64, root: &Path) -> Result<Homes> {
        let seed = Seed::new(value);
        let peers = filesystem_peers(&seed, 2, root).await?;
        let (a, b) = pair(apart(&seed, peers).await?);
        Ok(Homes {
            a,
            b,
            seed,
            home: root.join("replica-0"),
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
            match left {
                Left::Empty => fs::write(path, b"")?,
                Left::Zeros => fs::write(path, vec![0; fs::metadata(path)?.len() as usize])?,
                Left::Missing => fs::remove_file(path)?,
            }
        }
        Ok(new)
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
        for (at, remote) in fs::read_dir(temp_dir())?.enumerate() {
            let remote = remote?.path();
            let name = remote.file_name().and_then(|name| name.to_str());
            if name.is_some_and(|name| name.starts_with(&homes.seed.name("apart-remote")[..29])) {
                fs::rename(&remote, root.path().join(format!("away-{at}")))?;
            }
        }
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
