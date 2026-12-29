//! Blob capability provider for filesystem.
//!
//! Layout: `{space_root}/blob/{base58(digest)}` — whole, hash-addressable
//! binary objects, parallel to the block archive at `{space_root}/archive/...`.
//!
//! Bytes stream rather than buffer: [`Read`] hands back a [`BlobSource`] over
//! the file (optionally ranged), and [`Write`]/[`Import`] hand back a
//! [`BlobSink`] that stages into a temp file, hashes as it goes, and commits
//! atomically — to the discovered hash for an ingest, or the declared (and
//! verified) digest for an import.
//!
//! A file here can be damaged: a power cut leaves it empty, cut or full of
//! zeros. A read of a whole blob hashes what it hands out and ends in
//! [`BlobError::Damaged`] when that is not the blob. The file is then set
//! aside under `{base58(digest)}.damaged`, never deleted, until a good copy is
//! written. A ranged read cannot tell, and does not try.

use super::{FileReader, FileSystem, FileSystemError, FileSystemHandle, FileWriter};
use async_trait::async_trait;
use base58::ToBase58;
use blake3::Hasher;
use dialog_capability::{Capability, Provider};
use dialog_common::Blake3Hash;
use dialog_effects::blob::prelude::{BlobImportExt as _, BlobReadExt as _, BlobSizeExt as _};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobSink, BlobSource, BlobWriter, Import, Read, Size, Write,
};
use futures_util::StreamExt;

const BLOB: &str = "blob";
/// Base name for the staging handle. Only its uniquely-suffixed temp file is
/// ever created; the content commits straight to the hash path.
const STAGING: &str = "_staging";
/// What the name of a blob's file ends in once it is set aside as damaged.
const DAMAGED: &str = "damaged";

impl FileSystem {
    /// The handle for this space's blob directory.
    pub fn blob(&self) -> Result<FileSystemHandle, FileSystemError> {
        self.resolve(BLOB)
    }
}

impl From<FileSystemError> for BlobError {
    fn from(e: FileSystemError) -> Self {
        BlobError::Storage(e.to_string())
    }
}

fn blob_key(digest: &Blake3Hash) -> String {
    digest.as_bytes().to_base58()
}

/// A [`BlobSource`] over a file's streaming reader.
struct FileBlobSource(FileReader);

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSource for FileBlobSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        match self.0.next().await {
            Some(Ok(chunk)) => Ok(Some(chunk)),
            Some(Err(e)) => Err(BlobError::Storage(e.to_string())),
            None => Ok(None),
        }
    }
}

/// A [`BlobSink`] that stages bytes into a temp file while hashing, then
/// commits to the content-addressed path on [`finish`](BlobSink::finish).
struct FileBlobSink {
    writer: FileWriter,
    blob_dir: FileSystemHandle,
    hasher: Hasher,
    /// `Some` for an import (the declared digest, verified at finish); `None`
    /// for an ingest (the hash is discovered).
    expected: Option<Blake3Hash>,
}

/// A [`BlobSource`] over a whole blob's file, which hashes what it hands out
/// and ends in [`BlobError::Damaged`] when that is not the blob.
struct WholeBlobSource {
    file: FileBlobSource,
    hasher: Hasher,
    digest: Blake3Hash,
    blob_dir: FileSystemHandle,
    ended: bool,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSource for WholeBlobSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        if self.ended {
            return Ok(None);
        }
        if let Some(chunk) = self.file.next().await? {
            self.hasher.update(&chunk);
            return Ok(Some(chunk));
        }
        self.ended = true;
        if self.hasher.finalize().as_bytes() == self.digest.as_bytes() {
            return Ok(None);
        }
        set_aside(&self.blob_dir, &self.digest).await?;
        Err(damaged(&self.digest))
    }
}

fn damaged(digest: &Blake3Hash) -> BlobError {
    BlobError::Damaged {
        digest: blob_key(digest),
    }
}

/// Where the damaged file of the blob `digest` is kept.
fn aside(blob_dir: &FileSystemHandle, digest: &Blake3Hash) -> Result<FileSystemHandle, BlobError> {
    Ok(blob_dir.resolve(&format!("{}.{DAMAGED}", blob_key(digest)))?)
}

/// Move the file of the blob `digest`, read and found damaged, out of the way.
///
/// A good copy may have taken its place while it was read. So it is what was
/// moved that is judged, and a good copy is put back.
async fn set_aside(blob_dir: &FileSystemHandle, digest: &Blake3Hash) -> Result<(), BlobError> {
    let kept = blob_dir.resolve(&blob_key(digest))?;
    if !kept.exists().await {
        return Ok(());
    }
    let aside = aside(blob_dir, digest)?;
    if let Err(error) = kept.rename(&aside).await {
        // Another reader of the same file moved it first.
        return match kept.exists().await {
            true => Err(error.into()),
            false => Ok(()),
        };
    }
    if let Some(length) = aside.size().await?
        && holds(&aside, digest, length).await?
    {
        aside.rename(&kept).await?;
    }
    Ok(())
}

/// Whether the file at `at` is the blob `hash`, of `length` bytes.
async fn holds(at: &FileSystemHandle, hash: &Blake3Hash, length: u64) -> Result<bool, BlobError> {
    if at.size().await? != Some(length) {
        return Ok(false);
    }
    let mut reader = FileBlobSource(at.reader().await?);
    let mut hasher = Hasher::new();
    while let Some(chunk) = reader.next().await? {
        hasher.update(&chunk);
    }
    Ok(hasher.finalize().as_bytes() == hash.as_bytes())
}

impl FileSystem {
    /// Open a staging sink in the blob directory.
    async fn open_blob_sink(
        &self,
        expected: Option<Blake3Hash>,
    ) -> Result<FileBlobSink, BlobError> {
        let blob_dir = self.blob()?;
        blob_dir.ensure_dir().await?;
        let writer = blob_dir.resolve(STAGING)?.writer().await?;
        Ok(FileBlobSink {
            writer,
            blob_dir,
            hasher: Hasher::new(),
            expected,
        })
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSink for FileBlobSink {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), BlobError> {
        self.hasher.update(bytes);
        self.writer
            .write_all(bytes)
            .await
            .map_err(|e| BlobError::Storage(e.to_string()))
    }

    async fn finish(self: Box<Self>) -> Result<Blake3Hash, BlobError> {
        let FileBlobSink {
            writer,
            blob_dir,
            hasher,
            expected,
        } = *self;

        let length = hasher.count();
        let hash = Blake3Hash::from(*hasher.finalize().as_bytes());

        if let Some(expected) = expected
            && hash != expected
        {
            let _ = writer.discard().await;
            return Err(BlobError::DigestMismatch {
                expected: expected.as_bytes().to_base58(),
                actual: hash.as_bytes().to_base58(),
            });
        }

        let dest = blob_dir.resolve(&blob_key(&hash))?;
        // Content addressing is idempotent: an existing blob has identical
        // bytes, so drop the staged copy rather than rewrite. One whose bytes
        // are others is damaged, and is replaced.
        if holds(&dest, &hash, length).await? {
            let _ = writer.discard().await;
        } else {
            writer.finish_to(&dest).await?;
        }
        // With the blob in place, what was damaged of it is of no use.
        aside(&blob_dir, &hash)?.remove().await?;
        Ok(hash)
    }
}

#[dialog_capability::provider]
impl Provider<Read> for FileSystem {
    async fn execute(&self, effect: Capability<Read>) -> Result<BlobReader, BlobError> {
        let digest = effect.digest();
        let blob_dir = self.blob()?;
        let handle = blob_dir.resolve(&blob_key(digest))?;
        if !handle.exists().await {
            return Err(match aside(&blob_dir, digest)?.exists().await {
                true => damaged(digest),
                false => BlobError::NotFound(blob_key(digest)),
            });
        }
        let reader: BlobReader = match effect.range() {
            Some(range) => {
                let file = handle.reader_range(range.offset, range.length).await?;
                Box::new(FileBlobSource(file))
            }
            None => Box::new(WholeBlobSource {
                file: FileBlobSource(handle.reader().await?),
                hasher: Hasher::new(),
                digest: digest.clone(),
                blob_dir,
                ended: false,
            }),
        };
        Ok(reader)
    }
}

/// The blob file's length, from its metadata (natively) or its `File`
/// (on the web); its bytes are not read.
#[dialog_capability::provider]
impl Provider<Size> for FileSystem {
    async fn execute(&self, effect: Capability<Size>) -> Result<Option<u64>, BlobError> {
        let handle = self.blob()?.resolve(&blob_key(effect.digest()))?;
        Ok(handle.size().await?)
    }
}

#[dialog_capability::provider]
impl Provider<Write> for FileSystem {
    async fn execute(&self, _effect: Capability<Write>) -> Result<BlobWriter, BlobError> {
        Ok(Box::new(self.open_blob_sink(None).await?))
    }
}

#[dialog_capability::provider]
impl Provider<Import> for FileSystem {
    async fn execute(&self, effect: Capability<Import>) -> Result<BlobWriter, BlobError> {
        let expected = effect.digest().clone();
        Ok(Box::new(self.open_blob_sink(Some(expected)).await?))
    }
}

#[cfg(test)]
mod tests {
    // On wasm these run in a worker against OPFS, exercising the true-streaming
    // web writer (createWritable + staging + rename) and the Blob.stream reader
    // — the ranged-read and import-verify paths the WebSpace round-trip test
    // doesn't cover.
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    use super::*;
    use crate::resource::Resource;
    use dialog_capability::Subject;
    use dialog_effects::prelude::*;
    use dialog_effects::storage::{Directory, Location as StorageLocation};

    async fn test_space(name: &str) -> FileSystem {
        let location = StorageLocation::new(Directory::Temp, crate::helpers::unique_name(name));
        FileSystem::open(&location).await.unwrap()
    }

    fn subject() -> Subject {
        Subject::from(dialog_capability::did!("key:z6MkBlobProvider"))
    }

    async fn drain(mut reader: BlobReader) -> Vec<u8> {
        let mut out = Vec::new();
        while let Some(chunk) = reader.next().await.unwrap() {
            out.extend(chunk);
        }
        out
    }

    #[dialog_common::test]
    async fn it_ingests_then_reads_a_blob() {
        let fs = test_space("blob-ingest").await;
        let payload: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        let expected_hash = Blake3Hash::from(*blake3::hash(&payload).as_bytes());

        // Ingest: stream in, get the discovered hash back.
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .write()
            .perform(&fs)
            .await
            .unwrap();
        for chunk in payload.chunks(8192) {
            sink.write_all(chunk).await.unwrap();
        }
        let hash = sink.finish().await.unwrap();
        assert_eq!(hash, expected_hash);

        // Read the whole blob back by hash.
        let reader = subject()
            .reader()
            .archive()
            .blob()
            .read(hash.clone())
            .perform(&fs)
            .await
            .unwrap();
        assert_eq!(drain(reader).await, payload);

        // Ranged read: 9 bytes from offset 10.
        let reader = subject()
            .reader()
            .archive()
            .blob()
            .invoke(Read::range(hash, 10, Some(9)))
            .perform(&fs)
            .await
            .unwrap();
        assert_eq!(drain(reader).await, payload[10..19]);
    }

    #[dialog_common::test]
    async fn it_reports_missing_blobs() {
        let fs = test_space("blob-missing").await;
        let result = subject()
            .reader()
            .archive()
            .blob()
            .read([9u8; 32])
            .perform(&fs)
            .await;
        assert!(matches!(result, Err(BlobError::NotFound(_))));
    }

    #[dialog_common::test]
    async fn it_imports_a_known_blob_and_verifies_the_digest() {
        let fs = test_space("blob-import").await;
        let payload = b"a known blob".to_vec();
        let digest = Blake3Hash::from(*blake3::hash(&payload).as_bytes());

        // Import under the correct digest succeeds.
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .import(digest.clone(), payload.len() as u64)
            .perform(&fs)
            .await
            .unwrap();
        sink.write_all(&payload).await.unwrap();
        assert_eq!(sink.finish().await.unwrap(), digest.clone());

        let reader = subject()
            .reader()
            .archive()
            .blob()
            .read(digest)
            .perform(&fs)
            .await
            .unwrap();
        assert_eq!(drain(reader).await, payload);

        // Import claiming a wrong digest is rejected at finish.
        let wrong = Blake3Hash::from([0u8; 32]);
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .import(wrong, payload.len() as u64)
            .perform(&fs)
            .await
            .unwrap();
        sink.write_all(&payload).await.unwrap();
        assert!(matches!(
            sink.finish().await,
            Err(BlobError::DigestMismatch { .. })
        ));
    }

    /// A whole read of a damaged file never ends as if it had read the blob.
    /// The file is set aside with what it holds, the store says that the blob
    /// is damaged and not that it is missing, and a good copy replaces both.
    #[dialog_common::test]
    async fn it_ends_a_whole_read_of_a_damaged_blob_in_an_error() {
        let fs = test_space("blob-read-damaged").await;
        let payload = vec![7; 200_000];
        let hash = Blake3Hash::hash(&payload);
        let blobs = fs.blob().unwrap();
        let kept = blobs.resolve(&blob_key(&hash)).unwrap();
        let moved = aside(&blobs, &hash).unwrap();
        let zeros = vec![0; payload.len()];
        for damage in [vec![], payload[..100_000].to_vec(), zeros] {
            kept.write(&damage).await.unwrap();
            let read = || subject().reader().archive().blob().read(hash.clone());

            let mut reader = read().perform(&fs).await.unwrap();
            let mut handed = Vec::new();
            let ended = loop {
                match reader.next().await {
                    Ok(Some(chunk)) => handed.extend(chunk),
                    ended => break ended,
                }
            };
            assert!(matches!(ended, Err(BlobError::Damaged { .. })));
            assert_eq!(handed, damage);

            assert!(!kept.exists().await);
            assert_eq!(moved.read().await.unwrap(), damage, "it is kept");
            let again = read().perform(&fs).await;
            assert!(matches!(again, Err(BlobError::Damaged { .. })));

            let import = subject().writer().archive().blob();
            let import = import.import(hash.clone(), payload.len() as u64);
            let mut sink = import.perform(&fs).await.unwrap();
            sink.write_all(&payload).await.unwrap();
            sink.finish().await.unwrap();
            assert_eq!(drain(read().perform(&fs).await.unwrap()).await, payload);
            assert!(!moved.exists().await);
        }
    }

    /// A good copy written while the damaged one is read stays.
    #[dialog_common::test]
    async fn it_does_not_set_aside_a_good_copy_that_took_the_damaged_ones_place() {
        let fs = test_space("blob-replaced-while-read").await;
        let payload = b"what the blob holds".to_vec();
        let hash = Blake3Hash::hash(&payload);
        let blobs = fs.blob().unwrap();
        let kept = blobs.resolve(&blob_key(&hash)).unwrap();
        kept.write(&payload).await.unwrap();
        set_aside(&blobs, &hash).await.unwrap();
        assert_eq!(kept.read().await.unwrap(), payload);
        assert!(!aside(&blobs, &hash).unwrap().exists().await);
    }

    /// A kept blob whose bytes are others is replaced by an import of it.
    #[dialog_common::test]
    async fn it_replaces_a_blob_whose_file_is_damaged() {
        let fs = test_space("blob-damaged").await;
        let payload = b"what the blob holds".to_vec();
        let hash = Blake3Hash::hash(&payload);
        let kept = fs.blob().unwrap().resolve(&blob_key(&hash)).unwrap();
        for damage in [vec![], vec![0; payload.len()]] {
            kept.write(&damage).await.unwrap();
            let import = subject().writer().archive().blob();
            let import = import.import(hash.clone(), payload.len() as u64);
            let mut sink = import.perform(&fs).await.unwrap();
            sink.write_all(&payload).await.unwrap();
            assert_eq!(sink.finish().await.unwrap(), hash);
            assert_eq!(kept.read().await.unwrap(), payload, "{damage:?}");
        }
    }
}
