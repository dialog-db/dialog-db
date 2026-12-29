//! Memory capability provider for filesystem.
//!
//! Layout: `{space_root}/memory/{space}/{cell}`
//!
//! Implements transactional cell storage with CAS (Compare-And-Swap) semantics.
//! Uses lock files naming their holder for cross-process coordination and BLAKE3
//! content hashing for edition tracking.

use super::{FileSystem, FileSystemError, FileSystemHandle, Swap};
use dialog_capability::{Capability, Provider};
use dialog_common::Blake3Hash;
use dialog_effects::Rejection;
use dialog_effects::memory::prelude::{ListExt, PublishExt, ResolveExt, RetractExt};
use dialog_effects::memory::{
    Current, Edition, List, MemoryError, Publish, Resolve, Retract, Version,
};

const MEMORY: &str = "memory";

impl FileSystem {
    /// Returns the handle for this space's memory directory.
    pub fn memory(&self) -> Result<FileSystemHandle, FileSystemError> {
        self.resolve(MEMORY)
    }
}

/// A 32-byte content hash used as the edition for CAS operations.
type ContentHash = [u8; 32];

/// Compute BLAKE3 hash of content.
fn content_hash(content: &[u8]) -> ContentHash {
    blake3::hash(content).into()
}

impl From<FileSystemError> for MemoryError {
    /// A cell whose lock another writer holds (another process: this
    /// one's writers take turns) refuses the write as
    /// [`Rejection::Unavailable`], retryable as-is, with nothing written.
    /// Anything else is a storage error.
    fn from(e: FileSystemError) -> Self {
        match e {
            FileSystemError::Held(reason) => MemoryError::Rejected(Rejection::unavailable(reason)),
            other => MemoryError::Storage(other.to_string()),
        }
    }
}

/// Format edition bytes for error messages.
/// What a cell holds, as a write it refused reports it: `bytes` versioned
/// as a resolve versions them, or empty.
fn holding(bytes: Option<Vec<u8>>) -> Current {
    match bytes {
        Some(bytes) => {
            let version = Version::from(content_hash(&bytes).as_slice());
            Current::Holds(Edition {
                content: bytes,
                version,
            })
        }
        None => Current::Empty,
    }
}

fn format_edition(edition: Option<&[u8]>) -> Option<Version> {
    edition.map(Version::from)
}

/// Helper methods for cell-related paths.
impl FileSystemHandle {
    fn cell(&self, name: &str) -> Result<Self, FileSystemError> {
        self.resolve(name)
    }
}

#[dialog_capability::provider]
impl Provider<Resolve> for FileSystem {
    async fn execute(
        &self,
        effect: Capability<Resolve>,
    ) -> Result<Option<Edition<Vec<u8>>>, MemoryError> {
        let space = effect.space();
        let cell = effect.cell();

        let handle = self.memory()?.resolve(space)?.cell(cell)?;

        match handle.read_optional().await? {
            Some(bytes) => {
                let edition = Blake3Hash::hash(&bytes);
                Ok(Some(Edition {
                    content: bytes,
                    version: Version::from(edition.as_bytes()),
                }))
            }
            None => Ok(None),
        }
    }
}

#[dialog_capability::provider]
impl Provider<Publish> for FileSystem {
    async fn execute(&self, effect: Capability<Publish>) -> Result<Version, MemoryError> {
        let space = effect.space();
        let cell = effect.cell();
        let content = effect.content().to_vec();
        let expected_edition = effect.when().map(|e| e.as_bytes().to_vec());

        let cell_handle = self.memory()?.resolve(space)?.cell(cell)?;

        // One step, which a caller that gives up does not cut short: the CAS
        // condition is checked against what the cell holds, and the write
        // lands before anyone else reads the cell to write it.
        cell_handle
            .swap(move |held| {
                let current_edition: Option<[u8; 32]> = held.as_deref().map(content_hash);

                // Compute new edition
                let new_edition = content_hash(&content);

                // If current value already matches desired value, succeed without writing
                if current_edition.as_ref() == Some(&new_edition) {
                    return Ok((Swap::Keep, Version::from(new_edition.as_slice())));
                }

                // Check CAS condition
                match (expected_edition.as_deref(), &current_edition) {
                    // Creating new: require cell doesn't exist
                    (None, Some(_)) => {
                        return Err(MemoryError::VersionMismatch {
                            expected: None,
                            current: holding(held),
                        });
                    }
                    // Updating existing: require edition matches
                    (Some(expected), Some(current)) => {
                        if expected != current.as_slice() {
                            return Err(MemoryError::VersionMismatch {
                                expected: format_edition(Some(expected)),
                                current: holding(held),
                            });
                        }
                    }
                    // Updating non-existent: fail
                    (Some(expected), None) => {
                        return Err(MemoryError::VersionMismatch {
                            expected: format_edition(Some(expected)),
                            current: Current::Empty,
                        });
                    }
                    // Creating new when cell doesn't exist: valid
                    (None, None) => {}
                }

                // Atomically, so a concurrent reader sees either the old edition or
                // the complete new one (a direct createWritable on the web, a staged
                // temp+rename on native).
                Ok((Swap::Put(content), Version::from(new_edition.as_slice())))
            })
            .await
    }
}

#[dialog_capability::provider]
impl Provider<Retract> for FileSystem {
    async fn execute(&self, effect: Capability<Retract>) -> Result<(), MemoryError> {
        let space = effect.space();
        let cell = effect.cell();
        let expected_edition = effect.when().as_bytes().to_vec();

        let cell_handle = self.memory()?.resolve(space)?.cell(cell)?;

        // If space directory doesn't exist, the cell doesn't exist either
        if !cell_handle.exists().await {
            return Ok(());
        }

        // One step, as a publish is.
        cell_handle
            .swap(move |held| {
                let Some(current_bytes) = held else {
                    return Ok((Swap::Keep, ()));
                };

                let current_edition = content_hash(&current_bytes);

                // Check CAS condition
                if expected_edition != current_edition.as_slice() {
                    return Err(MemoryError::VersionMismatch {
                        expected: format_edition(Some(&expected_edition)),
                        current: holding(Some(current_bytes)),
                    });
                }

                // Delete the file
                Ok((Swap::Remove, ()))
            })
            .await
    }
}

#[dialog_capability::provider]
impl Provider<List> for FileSystem {
    async fn execute(&self, effect: Capability<List>) -> Result<Vec<String>, MemoryError> {
        let mut paths: Vec<String> = self
            .memory()?
            .resolve(effect.space())?
            .files()
            .await?
            .into_iter()
            // The lock a CAS holds, and the staging file an atomic write
            // renames into place, sit beside the cell; neither is one.
            .filter(|path| !path.ends_with(".lock") && !path.ends_with(".tmp"))
            .collect();
        paths.sort();
        Ok(paths)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::super::native::slow;
    use super::*;
    use crate::helpers::{unique_did, unique_name};
    use crate::resource::Resource;
    use dialog_effects::memory::Version;
    use dialog_effects::prelude::*;
    use dialog_effects::storage::{Directory, Location as StorageLocation};
    use std::future::poll_fn;
    use std::path::PathBuf;
    use std::pin::pin;
    use std::task::Poll;
    use std::time::Duration;
    use tokio::time::sleep;

    /// Poll `future` up to `polls` times, then drop it where it stands.
    async fn give_up<T>(future: impl Future<Output = T>, polls: usize) -> Option<T> {
        let mut future = pin!(future);
        let mut polled = 0;
        poll_fn(|cx| match future.as_mut().poll(cx) {
            Poll::Ready(answer) => Poll::Ready(Some(answer)),
            Poll::Pending => {
                polled += 1;
                match polled < polls {
                    true => Poll::Pending,
                    false => Poll::Ready(None),
                }
            }
        })
        .await
    }

    /// A write is given up at each of its steps, over a file system that takes
    /// a while to finish it, and another write follows. What the second one
    /// was told it wrote is what the cell holds, then and later.
    async fn given_up(retract: bool) -> anyhow::Result<()> {
        const SLOW: Duration = Duration::from_millis(40);
        let name = unique_name(&format!("fs-given-up-{retract}"));
        let provider = FileSystem::open(&StorageLocation::new(Directory::Temp, name)).await?;
        let did = unique_did().await;
        let cell = || did.clone().writer().memory().space("local").cell("head");
        let read = || did.clone().reader().memory().space("local").cell("head");
        let path = PathBuf::try_from(&provider.memory()?.resolve("local")?.cell("head")?)?;

        let mut stopped = 0;
        for polls in 1..=12 {
            let held = read().resolve().perform(&provider).await?;
            let at = held.map(|edition| edition.version);
            let base = cell().publish(format!("base {polls}").into_bytes(), at);
            let base = base.perform(&provider).await?;

            slow::next(&path, SLOW);
            let ended = if retract {
                let first = did
                    .clone()
                    .user()
                    .delete()
                    .memory()
                    .space("local")
                    .cell("head")
                    .retract(base.clone());
                give_up(first.perform(&provider), polls).await.is_some()
            } else {
                let first = format!("given up {polls}").into_bytes();
                let first = cell().publish(first, Some(base.clone()));
                give_up(first.perform(&provider), polls).await.is_some()
            };
            stopped += usize::from(!ended);

            // From what the cell holds, again where the first write landed
            // after all.
            let kept = format!("kept {polls}").into_bytes();
            loop {
                let held = read().resolve().perform(&provider).await?;
                let at = held.map(|edition| edition.version);
                match cell().publish(kept.clone(), at).perform(&provider).await {
                    Ok(_) => break,
                    Err(MemoryError::VersionMismatch { .. }) => {}
                    Err(error) => return Err(error.into()),
                }
            }
            sleep(SLOW * 2).await;
            let held = read().resolve().perform(&provider).await?;
            let held = held.map(|edition| String::from_utf8_lossy(&edition.content).into_owned());
            let kept = String::from_utf8(kept)?;
            assert_eq!(held, Some(kept), "given up after {polls} polls");
        }
        assert!(stopped > 0, "some write was given up before its end");
        Ok(())
    }

    #[tokio::test]
    async fn it_keeps_a_publish_that_follows_one_given_up() -> anyhow::Result<()> {
        given_up(false).await
    }

    #[tokio::test]
    async fn it_keeps_a_publish_that_follows_a_retract_given_up() -> anyhow::Result<()> {
        given_up(true).await
    }

    #[dialog_common::test]
    async fn it_resolves_non_existent_cell() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_resolves_non_existent_cell"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        let effect = did
            .reader()
            .memory()
            .space("local")
            .cell("missing")
            .resolve();

        let result = effect.perform(&provider).await?;
        assert!(result.is_none());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_publishes_new_content() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_publishes_new_content"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = b"hello world".to_vec();

        // Publish new content (when = None means expect empty)
        let version = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        assert!(!version.is_empty());

        // Resolve to verify
        let resolved = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?;

        let edition = resolved.expect("should have content");
        assert_eq!(edition.content, content);
        assert_eq!(edition.version.as_bytes(), version.as_bytes());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_updates_existing_content() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_updates_existing_content"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Create initial content
        let v1 = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"initial", None)
            .perform(&provider)
            .await?;

        // Update with correct edition
        let v2 = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"updated", Some(v1.clone()))
            .perform(&provider)
            .await?;

        assert_ne!(v1, v2);

        // Verify update
        let edition = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?;

        let publication = edition.expect("should have content");
        assert_eq!(publication.content, b"updated".to_vec());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_on_edition_mismatch() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_fails_on_edition_mismatch"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Create initial content
        did.clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"initial", None)
            .perform(&provider)
            .await?;

        // Try to update with wrong edition
        let wrong_edition = Version::from(Blake3Hash::hash(b"wrong"));
        let result = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"updated", Some(wrong_edition))
            .perform(&provider)
            .await;

        let held = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?
            .expect("the cell holds initial");
        assert!(
            matches!(&result, Err(MemoryError::VersionMismatch { current: Current::Holds(edition), .. }) if *edition == held),
            "the refusal says what the cell holds: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_says_a_cell_is_empty_when_an_update_finds_none() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_says_a_cell_is_empty_when_an_update_finds_none"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let result = did
            .writer()
            .memory()
            .space("local")
            .cell("missing")
            .publish(b"updated", Some(Version::from(Blake3Hash::hash(b"gone"))))
            .perform(&provider)
            .await;

        assert!(
            matches!(
                result,
                Err(MemoryError::VersionMismatch {
                    current: Current::Empty,
                    ..
                })
            ),
            "{result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_creating_when_exists() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_fails_creating_when_exists"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Create initial content
        did.clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"initial", None)
            .perform(&provider)
            .await?;

        // Try to create again (when = None means expect empty)
        let result = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"new", None)
            .perform(&provider)
            .await;

        let held = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?
            .expect("the cell holds initial");
        assert!(
            matches!(&result, Err(MemoryError::VersionMismatch { current: Current::Holds(edition), .. }) if *edition == held),
            "the refusal says what the cell holds: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_retracts_content() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-it_retracts_content"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Create content
        let version = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"to be deleted", None)
            .perform(&provider)
            .await?;

        // Retract with correct edition
        did.clone()
            .user()
            .delete()
            .memory()
            .space("local")
            .cell("test")
            .retract(version)
            .perform(&provider)
            .await?;

        // Verify deleted
        let edition = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?;

        assert!(edition.is_none());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_fails_retract_on_edition_mismatch() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_fails_retract_on_edition_mismatch"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Create content
        did.clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"content", None)
            .perform(&provider)
            .await?;

        // Try to retract with wrong edition
        let wrong_version = Version::from(Blake3Hash::hash(b"wrong"));
        let result = did
            .clone()
            .user()
            .delete()
            .memory()
            .space("local")
            .cell("test")
            .retract(wrong_version)
            .perform(&provider)
            .await;

        let held = did
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?
            .expect("the cell holds content");
        assert!(
            matches!(&result, Err(MemoryError::VersionMismatch { current: Current::Holds(edition), .. }) if *edition == held),
            "the refusal says what the cell holds: {result:?}"
        );

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_different_spaces() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_handles_different_spaces"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Publish to different spaces
        did.clone()
            .writer()
            .memory()
            .space("space1")
            .cell("cell")
            .publish(b"content1", None)
            .perform(&provider)
            .await?;

        did.clone()
            .writer()
            .memory()
            .space("space2")
            .cell("cell")
            .publish(b"content2", None)
            .perform(&provider)
            .await?;

        // Resolve from space1
        let result1 = did
            .clone()
            .reader()
            .memory()
            .space("space1")
            .cell("cell")
            .resolve()
            .perform(&provider)
            .await?;
        assert_eq!(result1.unwrap().content, b"content1".to_vec());

        // Resolve from space2
        let result2 = did
            .reader()
            .memory()
            .space("space2")
            .cell("cell")
            .resolve()
            .perform(&provider)
            .await?;
        assert_eq!(result2.unwrap().content, b"content2".to_vec());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_succeeds_with_stale_edition_when_value_matches() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            "fs-it_succeeds_with_stale_edition_when_value_matches",
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = b"desired value".to_vec();

        // Create initial content
        did.clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        // Try to publish same content with wrong edition - should succeed
        let wrong_version = Version::from(Blake3Hash::hash(b"wrong"));
        let result = did
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(content.clone(), Some(wrong_version))
            .perform(&provider)
            .await;

        assert!(result.is_ok());
        assert_eq!(result.unwrap(), Version::from(Blake3Hash::hash(&content)));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_produces_deterministic_content_hash() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_produces_deterministic_content_hash"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = b"same content".to_vec();

        // Create value at cell1
        let edition1 = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("cell1")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        // Create same value at cell2
        let edition2 = did
            .writer()
            .memory()
            .space("local")
            .cell("cell2")
            .publish(content, None)
            .perform(&provider)
            .await?;

        // Same content should produce same edition (content hash)
        assert_eq!(edition1, edition2);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_succeeds_retracting_already_retracted() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            "fs-it_succeeds_retracting_already_retracted",
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // Try to retract non-existent cell - should succeed
        let wrong_version = Version::from(Blake3Hash::hash(b"wrong"));
        let result = did
            .user()
            .delete()
            .memory()
            .space("local")
            .cell("nonexistent")
            .retract(wrong_version)
            .perform(&provider)
            .await;

        assert!(result.is_ok());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_nested_spaces() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_handles_nested_spaces"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = b"nested content".to_vec();

        // Publish to nested space path
        let edition = did
            .clone()
            .writer()
            .memory()
            .space("parent/child/grandchild")
            .cell("cell")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        assert!(!edition.is_empty());

        // Resolve to verify
        let resolved = did
            .reader()
            .memory()
            .space("parent/child/grandchild")
            .cell("cell")
            .resolve()
            .perform(&provider)
            .await?;

        let publication = resolved.expect("should have content");
        assert_eq!(publication.content, content);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_publishes_to_nested_cell() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_publishes_to_nested_cell"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = b"nested cell content".to_vec();

        // Publish to a cell with a path separator, without pre-creating dirs.
        // This mirrors how Branch::mount uses "local/main" as an address.
        let version = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("subdir/cell")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        assert!(!version.is_empty());

        let resolved = did
            .reader()
            .memory()
            .space("local")
            .cell("subdir/cell")
            .resolve()
            .perform(&provider)
            .await?;

        let publication = resolved.expect("should have content");
        assert_eq!(publication.content, content);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_empty_content() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_handles_empty_content"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let content = vec![];

        let version = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("empty")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        assert!(!version.is_empty());

        let edition = did
            .reader()
            .memory()
            .space("local")
            .cell("empty")
            .resolve()
            .perform(&provider)
            .await?;

        let publication = edition.expect("should have content");
        assert_eq!(publication.content, content);

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_large_content() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_handles_large_content"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        // 1MB content
        let content: Vec<u8> = (0..1024 * 1024).map(|i| (i % 256) as u8).collect();

        let version = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("large")
            .publish(content.clone(), None)
            .perform(&provider)
            .await?;

        assert!(!version.is_empty());

        let resolved = did
            .reader()
            .memory()
            .space("local")
            .cell("large")
            .resolve()
            .perform(&provider)
            .await?;

        let edition = resolved.expect("should have content");
        assert_eq!(edition.content, content);

        Ok(())
    }

    /// How many writers race in the tests of racing publishes.
    const RACING: usize = 8;

    /// [`RACING`] writers publish the cell `raced` of `did` on `provider`
    /// at once, each from the version it is at: exactly one lands, every
    /// other loses the compare-and-swap with `VersionMismatch`, and the
    /// cell holds what the one that landed wrote.
    async fn race_publishes<P>(provider: &P, did: &dialog_capability::Did) -> anyhow::Result<()>
    where
        P: Provider<Publish> + Provider<Resolve> + dialog_common::ConditionalSync,
    {
        let base = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("raced")
            .publish(b"base".to_vec(), None)
            .perform(provider)
            .await?;
        let results = futures_util::future::join_all((0..RACING).map(|writer| {
            did.clone()
                .writer()
                .memory()
                .space("local")
                .cell("raced")
                .publish(format!("writer {writer}").into_bytes(), Some(base.clone()))
                .perform(provider)
        }))
        .await;

        let mut landed = Vec::new();
        for (writer, result) in results.into_iter().enumerate() {
            match result {
                Ok(_) => landed.push(writer),
                Err(MemoryError::VersionMismatch { .. }) => {}
                Err(other) => {
                    anyhow::bail!("writer {writer} failed other than by losing the race: {other:?}")
                }
            }
        }
        assert_eq!(landed.len(), 1, "exactly one writer lands: {landed:?}");
        let held = did
            .clone()
            .reader()
            .memory()
            .space("local")
            .cell("raced")
            .resolve()
            .perform(provider)
            .await?
            .map(|edition| edition.content);
        assert_eq!(
            held,
            Some(format!("writer {}", landed[0]).into_bytes()),
            "the cell holds what the writer that landed wrote"
        );
        Ok(())
    }

    /// Writers of one process racing to publish one cell take turns at
    /// its lock: the losers lose the compare-and-swap, as on the volatile
    /// provider ([`it_takes_turns_at_a_cell_in_memory`]), and none is
    /// refused because another of the same process holds the lock file.
    #[dialog_common::test]
    async fn it_takes_turns_at_a_cell_on_the_filesystem() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-racing-publishes"));
        let provider = FileSystem::open(&location).await?;
        race_publishes(&provider, &unique_did().await).await
    }

    /// The volatile run of [`it_takes_turns_at_a_cell_on_the_filesystem`].
    #[dialog_common::test]
    async fn it_takes_turns_at_a_cell_in_memory() -> anyhow::Result<()> {
        let provider = crate::provider::Volatile::new();
        race_publishes(&provider, &unique_did().await).await
    }

    /// A cell whose lock file another writer holds refuses a publish as
    /// `Rejection::Unavailable`, which a caller can tell from any other
    /// failure and try again, and nothing is written. Only the writers of
    /// one process take turns; a holder this process's turns know nothing
    /// of, such as another process, is not waited for.
    ///
    /// The lock file is written as a holder writes it, `{pid} {token}`,
    /// naming a running process: this one, whose turns do not know the
    /// file, so it reads as held, as another process's would.
    #[dialog_common::test]
    async fn it_refuses_a_publish_while_another_holder_has_the_cell() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-held-elsewhere"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;
        let base = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("held")
            .publish(b"base".to_vec(), None)
            .perform(&provider)
            .await?;

        let cell_handle = provider.memory()?.resolve("local")?.cell("held")?;
        let cell_path: std::path::PathBuf = cell_handle.try_into()?;
        let lock_path = super::super::native::lock_path(&cell_path);
        let holder = format!("{} 7", std::process::id());
        std::fs::write(&lock_path, &holder)?;

        let refused = did
            .clone()
            .writer()
            .memory()
            .space("local")
            .cell("held")
            .publish(b"refused".to_vec(), Some(base))
            .perform(&provider)
            .await;
        assert!(
            matches!(
                refused,
                Err(MemoryError::Rejected(Rejection::Unavailable { .. }))
            ),
            "a cell held elsewhere refuses the write as unavailable: {refused:?}"
        );
        let held = did
            .reader()
            .memory()
            .space("local")
            .cell("held")
            .resolve()
            .perform(&provider)
            .await?
            .map(|edition| edition.content);
        assert_eq!(held, Some(b"base".to_vec()), "nothing was written");
        assert_eq!(
            std::fs::read_to_string(&lock_path)?,
            holder,
            "the holder's lock file is left as it was"
        );
        std::fs::remove_file(&lock_path)?;
        Ok(())
    }

    #[dialog_common::test]
    async fn it_publishes_despite_stale_lock_file() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_publishes_despite_stale_lock"),
        );
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        // First publish to create the directory structure
        did.clone()
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"initial", None)
            .perform(&provider)
            .await?;

        // Manually create a stale lock file (as if a process crashed)
        let cell_handle = provider.memory()?.resolve("local")?.cell("test")?;
        let cell_path: std::path::PathBuf = cell_handle.try_into()?;
        let lock_path = super::super::native::lock_path(&cell_path);
        // The lock file of a writer on the previous release that crashed
        // holding it: a bare PID, one no process has
        std::fs::write(&lock_path, b"999999999")?;
        assert!(lock_path.exists(), "stale lock file should exist");

        // Publish should succeed: a gone holder's lock is recovered
        let edition = did
            .clone()
            .reader()
            .memory()
            .space("local")
            .cell("test")
            .resolve()
            .perform(&provider)
            .await?;
        let edition = edition.unwrap().version;

        let v2 = did
            .writer()
            .memory()
            .space("local")
            .cell("test")
            .publish(b"after stale lock", Some(edition))
            .perform(&provider)
            .await?;

        assert!(!v2.is_empty());
        Ok(())
    }

    /// Listing a space names every cell under it, nested spaces
    /// included, by path relative to it, and nothing from a space that
    /// only shares its name as a prefix.
    #[dialog_common::test]
    async fn it_lists_the_cells_under_a_space() -> anyhow::Result<()> {
        let location = StorageLocation::new(Directory::Temp, unique_name("fs-memory-list"));
        let provider = FileSystem::open(&location).await?;
        let did = unique_did().await;

        for (space, cell) in [
            ("remote/origin", "address"),
            ("remote/origin", "branch/main/revision"),
            ("remote", "top"),
            ("remotes", "elsewhere"),
            ("branch/main", "revision"),
        ] {
            did.clone()
                .writer()
                .memory()
                .space(space)
                .cell(cell)
                .publish(b"x".to_vec(), None)
                .perform(&provider)
                .await?;
        }

        let listed = did
            .clone()
            .reader()
            .memory()
            .space("remote")
            .list()
            .perform(&provider)
            .await?;
        assert_eq!(
            listed,
            vec!["origin/address", "origin/branch/main/revision", "top"]
        );

        let missing = did
            .reader()
            .memory()
            .space("nowhere")
            .list()
            .perform(&provider)
            .await?;
        assert!(missing.is_empty(), "{missing:?}");
        Ok(())
    }
}
