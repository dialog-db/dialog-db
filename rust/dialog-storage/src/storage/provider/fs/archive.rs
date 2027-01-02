//! Archive capability provider for filesystem.
//!
//! Layout: `{space_root}/archive/{catalog}/{base58(digest)}`

use super::{FileSystem, FileSystemError, FileSystemHandle};
use base58::ToBase58;
use dialog_capability::{Capability, Provider};
use dialog_effects::archive::prelude::{GetExt, ImportExt, PutExt};
use dialog_effects::archive::{ArchiveError, Get, Import, Put};
use futures_util::future::try_join_all;

const ARCHIVE: &str = "archive";

impl FileSystem {
    /// Returns the handle for this space's archive directory.
    pub fn archive(&self) -> Result<FileSystemHandle, FileSystemError> {
        self.resolve(ARCHIVE)
    }
}

impl FileSystemHandle {
    /// Keep a block under the name of its content, which this handle is.
    ///
    /// A file that is there holds the same bytes, and is left, unless it is
    /// damaged: a power cut can leave a file without its content, empty or
    /// of its length and all zeros. So it is read and compared, and replaced
    /// where it differs.
    async fn keep_block(&self, content: &[u8]) -> Result<(), FileSystemError> {
        if self.size().await? == Some(content.len() as u64)
            && self.read_optional().await?.as_deref() == Some(content)
        {
            return Ok(());
        }
        self.write_atomic(content).await
    }
}

impl From<FileSystemError> for ArchiveError {
    fn from(e: FileSystemError) -> Self {
        ArchiveError::Storage(e.to_string())
    }
}

#[dialog_capability::provider]
impl Provider<Get> for FileSystem {
    async fn execute(&self, effect: Capability<Get>) -> Result<Option<Vec<u8>>, ArchiveError> {
        let catalog = effect.catalog();
        let digest = effect.digest();

        let handle = self
            .archive()?
            .resolve(catalog)?
            .resolve(&digest.as_bytes().to_base58())?;

        Ok(handle.read_optional().await?)
    }
}

#[dialog_capability::provider]
impl Provider<Put> for FileSystem {
    async fn execute(&self, effect: Capability<Put>) -> Result<(), ArchiveError> {
        let catalog = effect.catalog();
        let digest = effect.digest();
        let content = effect.content();

        let key = digest.as_bytes().to_base58();
        let handle = self.archive()?.resolve(catalog)?.resolve(&key)?;

        Ok(handle.keep_block(content).await?)
    }
}

#[dialog_capability::provider]
impl Provider<Import> for FileSystem {
    async fn execute(&self, effect: Capability<Import>) -> Result<(), ArchiveError> {
        let catalog = effect.catalog();
        let blocks = effect.blocks();

        if blocks.is_empty() {
            return Ok(());
        }

        // Content addressing derives each key from the bytes (the buffer
        // memoizes its hash). Write concurrently: blocks are independent
        // files.
        let destination = self.archive()?.resolve(catalog)?;
        try_join_all(blocks.iter().map(|buffer| {
            let destination = &destination;
            async move {
                let key = buffer.blake3_hash().as_bytes().to_base58();
                let handle = destination.resolve(&key)?;

                handle.keep_block(buffer.as_ref()).await?;
                Ok(()) as Result<(), ArchiveError>
            }
        }))
        .await?;

        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::helpers::{unique_did, unique_name};
    use crate::resource::Resource;
    use dialog_common::{Blake3Hash, Buffer};
    use dialog_effects::prelude::*;
    use dialog_effects::storage::{Directory, Location as StorageLocation};

    #[dialog_common::test]
    async fn it_returns_none_for_missing_content() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_returns_none_for_missing_content"),
        );
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        let digest = Blake3Hash::hash(b"nonexistent");

        let result = subject
            .reader()
            .archive()
            .catalog("index")
            .get(digest)
            .perform(&provider)
            .await?;
        assert!(result.is_none());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_stores_and_retrieves_content() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_stores_and_retrieves_content"),
        );
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        let content = b"hello world".to_vec();
        let digest = Blake3Hash::hash(&content);

        // Put content
        let put_effect = subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content.clone()));

        put_effect.perform(&provider).await?;

        // Get content
        let result = subject
            .reader()
            .archive()
            .catalog("index")
            .get(digest)
            .perform(&provider)
            .await?;
        assert_eq!(result, Some(content));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_different_catalogs() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_handles_different_catalogs"),
        );
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        let content1 = b"content for catalog 1".to_vec();
        let content2 = b"content for catalog 2".to_vec();
        let digest1 = Blake3Hash::hash(&content1);
        let digest2 = Blake3Hash::hash(&content2);

        // Store in different catalogs
        subject
            .clone()
            .writer()
            .archive()
            .catalog("catalog1")
            .put(Buffer::from(content1.clone()))
            .perform(&provider)
            .await?;

        subject
            .clone()
            .writer()
            .archive()
            .catalog("catalog2")
            .put(Buffer::from(content2.clone()))
            .perform(&provider)
            .await?;

        // Retrieve from catalog1
        let result1 = subject
            .clone()
            .reader()
            .archive()
            .catalog("catalog1")
            .get(digest1)
            .perform(&provider)
            .await?;
        assert_eq!(result1, Some(content1));

        // Retrieve from catalog2
        let result2 = subject
            .clone()
            .reader()
            .archive()
            .catalog("catalog2")
            .get(digest2.clone())
            .perform(&provider)
            .await?;
        assert_eq!(result2, Some(content2));

        // Cross-catalog lookup should return None
        let cross = subject
            .reader()
            .archive()
            .catalog("catalog1")
            .get(digest2)
            .perform(&provider)
            .await?;
        assert!(cross.is_none());

        Ok(())
    }

    #[dialog_common::test]
    async fn it_is_idempotent_for_same_content() -> anyhow::Result<()> {
        let location = StorageLocation::new(
            Directory::Temp,
            unique_name("fs-it_is_idempotent_for_same_content"),
        );
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        let content = b"idempotent content".to_vec();
        let digest = Blake3Hash::hash(&content);

        // Put twice - should succeed both times
        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content.clone()))
            .perform(&provider)
            .await?;

        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content.clone()))
            .perform(&provider)
            .await?;

        // Should still be retrievable
        let result = subject
            .reader()
            .archive()
            .catalog("index")
            .get(digest)
            .perform(&provider)
            .await?;
        assert_eq!(result, Some(content));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_empty_content() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_handles_empty_content"));
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        let content = vec![];
        let digest = Blake3Hash::hash(&content);

        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content.clone()))
            .perform(&provider)
            .await?;

        let result = subject
            .reader()
            .archive()
            .catalog("index")
            .get(digest)
            .perform(&provider)
            .await?;
        assert_eq!(result, Some(content));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_handles_large_content() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_handles_large_content"));
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;
        // 1MB content
        let content: Vec<u8> = (0..1024 * 1024).map(|i| (i % 256) as u8).collect();
        let digest = Blake3Hash::hash(&content);

        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .put(Buffer::from(content.clone()))
            .perform(&provider)
            .await?;

        let result = subject
            .reader()
            .archive()
            .catalog("index")
            .get(digest)
            .perform(&provider)
            .await?;
        assert_eq!(result, Some(content));

        Ok(())
    }

    #[dialog_common::test]
    async fn it_imports_blocks_in_bulk() -> anyhow::Result<()> {
        let location =
            StorageLocation::new(Directory::Temp, unique_name("fs-it_imports_blocks_in_bulk"));
        let provider = FileSystem::open(&location).await?;
        let subject = unique_did().await;

        let blocks: Vec<Buffer> = (0..8u8).map(|i| Buffer::from(vec![i; 64])).collect();
        let digests: Vec<_> = blocks
            .iter()
            .map(|buffer| buffer.blake3_hash().clone())
            .collect();

        subject
            .clone()
            .writer()
            .archive()
            .catalog("index")
            .import(blocks)
            .perform(&provider)
            .await?;

        for (i, digest) in digests.into_iter().enumerate() {
            let content = subject
                .clone()
                .reader()
                .archive()
                .catalog("index")
                .get(digest)
                .perform(&provider)
                .await?;
            assert_eq!(content, Some(vec![i as u8; 64]));
        }

        Ok(())
    }

    /// A file a power cut left without its content, empty or of zeros, does
    /// not stand in the way of the block: a put and an import replace it.
    #[dialog_common::test]
    async fn it_replaces_a_block_whose_file_is_damaged() -> anyhow::Result<()> {
        let name = unique_name("fs-it_replaces_a_block_whose_file_is_damaged");
        let provider = FileSystem::open(&StorageLocation::new(Directory::Temp, name)).await?;
        let subject = dialog_capability::Subject::from(unique_did().await);
        let index = dialog_effects::archive::prelude::ArchiveScope::new(subject).index();
        let block = Buffer::from(b"what the block holds".to_vec());
        let digest = block.blake3_hash().clone();
        let kept = provider.archive()?.resolve("index")?;
        let kept = kept.resolve(&digest.as_bytes().to_base58())?;
        for damage in [vec![], vec![0; block.as_ref().len()]] {
            for import in [false, true] {
                kept.write(&damage).await?;
                match import {
                    true => {
                        index
                            .clone()
                            .import([block.clone()])
                            .perform(&provider)
                            .await?
                    }
                    false => index.clone().put(block.clone()).perform(&provider).await?,
                }
                let held = index.clone().get(digest.clone()).perform(&provider).await?;
                assert_eq!(held.as_deref(), Some(block.as_ref()), "{damage:?} {import}");
            }
        }
        Ok(())
    }
}
