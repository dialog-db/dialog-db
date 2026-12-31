//! Blob capability provider for filesystem.
//!
//! Layout: `{space_root}/blob/{base58(digest)}` — whole, hash-addressable
//! binary objects, parallel to the block archive at `{space_root}/archive/...`.
//! Beside each blob over one group of 16 KiB is its outboard,
//! `{space_root}/blob/{base58(digest)}.outboard`: the hashes of the Bao tree
//! of the blob, which prove any range of it against the digest alone (see
//! [`crate::bao`]).
//!
//! Bytes stream rather than buffer: [`Read`] hands back a [`BlobSource`] over
//! the file (optionally ranged), and [`Write`]/[`Import`] hand back a
//! [`BlobSink`] that stages into a temp file, hashes as it goes, and commits
//! atomically — to the discovered hash for an ingest, or the declared (and
//! verified) digest for an import. The sink builds the outboard in the same
//! pass, into a second temp file, and commits it before the blob, so a blob
//! that the store holds always has its outboard. A sink dropped before its
//! end removes what it staged.
//!
//! A blob that the store holds in part, from [`ImportRange`], is three files
//! beside the blobs: `{base58(digest)}.{part}.partial`, the bytes of the
//! groups that it holds at their offsets, with holes between;
//! `.{part}.partial.outboard`, the hashes that verified them at their places
//! in the outboard; and `{base58(digest)}.held`, the record of the groups that
//! it holds (see [`Record`]). A group counts as held only once the record
//! names it, and the record is written after the bytes. Once the record names
//! each group, the store moves the outboard and the bytes to the places of a
//! whole blob, and removes the record.
//!
//! `{part}` is a random name that the record gives. A part that is begun again
//! after it was removed has another, so a sink or a reader of the part before
//! never meets its files. The files are made once, when the part begins, and
//! a write to one that is gone fails: no file stands at the name of a part
//! with holes where the record named bytes.

use super::{FileReader, FileSystem, FileSystemError, FileSystemHandle, FileWriter};
use crate::bao::{self, Decoder, Encoder, Groups, Item, Need, OutboardBuilder};
use async_trait::async_trait;
use base58::ToBase58;
use dialog_capability::{Capability, Provider};
use dialog_common::Blake3Hash;
use dialog_effects::blob::prelude::{
    BlobHeldExt as _, BlobImportExt as _, BlobImportRangeExt as _, BlobProofExt as _,
    BlobReadExt as _, BlobSizeExt as _,
};
use dialog_effects::blob::{
    BlobError, BlobReader, BlobSink, BlobSource, BlobWriter, Encoding, Held, Holding, Import,
    ImportRange, Proof, Read, Size, Usage, Write,
};
use futures_util::StreamExt;

const BLOB: &str = "blob";
/// Base name for the staging handle. Only its uniquely-suffixed temp file is
/// ever created; the content commits straight to the hash path.
const STAGING: &str = "_staging";
/// The extension of the outboard of a blob, beside it.
const OUTBOARD: &str = "outboard";
/// The extension of the bytes of a blob that the store holds in part.
const PARTIAL: &str = "partial";
/// The extension of the record of the groups of a partial blob.
const HELD: &str = "held";
/// The bytes of groups that a sink of a range keeps between two writes of the
/// record of a partial blob: 1 MiB. A crash loses at most these, which a
/// later read fetches again.
const RECORD_EVERY: u64 = 1024 * 1024;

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

/// The name of the outboard of the blob `digest`, in the blob directory.
fn outboard_key(digest: &Blake3Hash) -> String {
    format!("{}.{OUTBOARD}", blob_key(digest))
}

/// The name of the record of the blob `digest` that the store holds in part,
/// in the blob directory.
fn record_key(digest: &Blake3Hash) -> String {
    format!("{}.{HELD}", blob_key(digest))
}

/// The random name of one part of a blob, from its first group until it is
/// removed or the blob is whole.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Part([u8; 16]);

impl Part {
    /// A name that no part had.
    fn unique() -> Result<Self, BlobError> {
        let mut name = [0; 16];
        dialog_common::random::fill(&mut name)
            .map_err(|error| BlobError::Storage(error.to_string()))?;
        Ok(Self(name))
    }

    /// The name of the bytes of this part of the blob whose name is `key`.
    fn data(&self, key: &str) -> String {
        format!("{key}.{}.{PARTIAL}", self.0.to_base58())
    }

    /// The bytes and the outboard of this part of the blob `digest`.
    fn files(
        &self,
        blob_dir: &FileSystemHandle,
        digest: &Blake3Hash,
    ) -> Result<[FileSystemHandle; 2], BlobError> {
        let data = self.data(&blob_key(digest));
        Ok([
            blob_dir.resolve(&data)?,
            blob_dir.resolve(&format!("{data}.{OUTBOARD}"))?,
        ])
    }
}

/// The record of a blob that the store holds in part: the name of the part,
/// and then the size of the blob and the groups (see [`Groups::encode`]).
struct Record {
    part: Part,
    size: u64,
    groups: Groups,
}

impl Record {
    fn encode(&self) -> Vec<u8> {
        [&self.part.0[..], &self.groups.encode(self.size)].concat()
    }

    /// The record at `at`, if one is there that reads.
    async fn read(at: &FileSystemHandle) -> Result<Option<Self>, BlobError> {
        let bytes = at.read_optional().await?;
        Ok(bytes.as_deref().and_then(|bytes| {
            let (part, rest) = bytes.split_first_chunk()?;
            let (size, groups) = Groups::decode(rest)?;
            Some(Self {
                part: Part(*part),
                size,
                groups,
            })
        }))
    }

    /// Which bytes of the blob the part holds. A part that began holds none
    /// until its first record.
    fn holding(&self) -> Option<Holding> {
        (!self.groups.is_empty()).then(|| Holding {
            size: self.size,
            ranges: self.groups.bytes(self.size),
        })
    }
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
/// commits to the content-addressed path on [`finish`](BlobSink::finish). It
/// stages the outboard of the blob beside it, from its first parent on.
struct FileBlobSink {
    writer: FileWriter,
    blob_dir: FileSystemHandle,
    /// The hash and the outboard of the bytes so far.
    builder: OutboardBuilder,
    /// The staged outboard, once the blob has more than one group.
    outboard: Option<FileWriter>,
    /// `Some` for an import (the declared digest, verified at finish); `None`
    /// for an ingest (the hash is discovered).
    expected: Option<Blake3Hash>,
}

/// Whether the file at `at` is the blob `hash`, of `length` bytes.
async fn holds(at: &FileSystemHandle, hash: &Blake3Hash, length: u64) -> Result<bool, BlobError> {
    if at.size().await? != Some(length) {
        return Ok(false);
    }
    let mut reader = FileBlobSource(at.reader().await?);
    let mut hasher = blake3::Hasher::new();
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
            builder: OutboardBuilder::new(),
            outboard: None,
            expected,
        })
    }
}

impl FileBlobSink {
    /// Appends `pairs`, the next bytes of the outboard, to its staged file.
    async fn stage_outboard(&mut self, pairs: &[u8]) -> Result<(), BlobError> {
        if pairs.is_empty() {
            return Ok(());
        }
        let outboard = match &mut self.outboard {
            Some(outboard) => outboard,
            None => self
                .outboard
                .insert(self.blob_dir.resolve(STAGING)?.writer().await?),
        };
        outboard.write_all(pairs).await?;
        Ok(())
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSink for FileBlobSink {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), BlobError> {
        let pairs = self.builder.update(bytes);
        self.stage_outboard(&pairs).await?;
        self.writer
            .write_all(bytes)
            .await
            .map_err(|e| BlobError::Storage(e.to_string()))
    }

    async fn finish(mut self: Box<Self>) -> Result<Blake3Hash, BlobError> {
        let builder = std::mem::take(&mut self.builder);
        let length = builder.size();
        let (hash, pairs) = builder.finish();
        self.stage_outboard(&pairs).await?;
        let FileBlobSink {
            writer,
            blob_dir,
            outboard,
            expected,
            ..
        } = *self;

        if let Some(expected) = expected
            && hash != expected
        {
            let _ = writer.discard().await;
            if let Some(outboard) = outboard {
                let _ = outboard.discard().await;
            }
            return Err(BlobError::DigestMismatch {
                expected: expected.as_bytes().to_base58(),
                actual: hash.as_bytes().to_base58(),
            });
        }

        let dest = blob_dir.resolve(&blob_key(&hash))?;
        // The outboard first: a blob that the store holds has its outboard.
        // A blob that a store held before it kept outboards gets one here.
        if let Some(outboard) = outboard {
            let place = blob_dir.resolve(&outboard_key(&hash))?;
            if place.exists().await {
                let _ = outboard.discard().await;
            } else {
                outboard.finish_to(&place).await?;
            }
        }
        // Content addressing is idempotent: an existing blob has identical
        // bytes, so drop the staged copy rather than rewrite. One whose bytes
        // are others is damaged, and is replaced.
        if holds(&dest, &hash, length).await? {
            let _ = writer.discard().await;
        } else {
            writer.finish_to(&dest).await?;
        }
        // The blob is stored, whether or not what is left of its part goes.
        let _ = drop_partial(&blob_dir, &hash).await;
        Ok(hash)
    }
}

/// Removes what the store held of the blob `digest` in part, once it holds the
/// blob whole. A sink of a range that still writes finds its files gone, and
/// goes on with the whole blob.
async fn drop_partial(blob_dir: &FileSystemHandle, digest: &Blake3Hash) -> Result<(), BlobError> {
    let record = blob_dir.resolve(&record_key(digest))?;
    if !record.exists().await {
        return Ok(());
    }
    locked(&record, async || {
        if let Some(kept) = Record::read(&record).await? {
            for leftover in kept.part.files(blob_dir, digest)? {
                leftover.remove().await?;
            }
        }
        Ok(record.remove().await?)
    })
    .await
}

impl FileSystem {
    /// Which bytes of the blob `digest` the store holds.
    async fn holding(&self, digest: &Blake3Hash) -> Result<Option<Holding>, BlobError> {
        let blob_dir = self.blob()?;
        if let Some(size) = blob_dir.resolve(&blob_key(digest))?.size().await? {
            return Ok(Some(Holding {
                size,
                ranges: vec![(0, size)],
            }));
        }
        Ok(self.partial(digest).await?.map(|(_, holding)| holding))
    }

    /// The part that the store holds of the blob `digest`, and which bytes it
    /// has. A record that does not read names no group: the store holds
    /// nothing that it can answer for, and the next import begins a new part.
    async fn partial(&self, digest: &Blake3Hash) -> Result<Option<(Part, Holding)>, BlobError> {
        let record = Record::read(&self.blob()?.resolve(&record_key(digest))?).await?;
        Ok(record.and_then(|record| Some((record.part, record.holding()?))))
    }
}

/// Runs `then` with the record `record` of a partial blob to itself: in this
/// process, and against another process that holds the store.
async fn locked<T>(
    record: &FileSystemHandle,
    then: impl AsyncFnOnce() -> Result<T, BlobError>,
) -> Result<T, BlobError> {
    let _lock = shared_lock(record).await?;
    then().await
}

/// The lock of the file system of `record`, once no other process holds it.
/// The tasks of this process take turns at it; another process does not, so
/// this asks again until that one is done.
#[cfg(not(target_arch = "wasm32"))]
async fn shared_lock(record: &FileSystemHandle) -> Result<super::LockGuard, BlobError> {
    let mut waited = std::time::Duration::ZERO;
    loop {
        match super::lock(record).await {
            Ok(guard) => return Ok(guard),
            Err(FileSystemError::Held(_)) if waited < std::time::Duration::from_secs(10) => {
                let pause = std::time::Duration::from_millis(5);
                tokio::time::sleep(pause).await;
                waited += pause;
            }
            Err(error) => return Err(error.into()),
        }
    }
}

/// The lock of the file system of `record`: the web locks wait their turn.
#[cfg(target_arch = "wasm32")]
async fn shared_lock(record: &FileSystemHandle) -> Result<super::LockGuard, BlobError> {
    Ok(super::lock(record).await?)
}

/// A [`BlobSink`] of the Bao encoding of a range of a blob: it keeps each
/// group that verifies, and the hashes that verified it, in the partial blob,
/// and records them at most [`RECORD_EVERY`] bytes apart, and at its end.
struct RangeSink {
    blob_dir: FileSystemHandle,
    digest: Blake3Hash,
    size: u64,
    tree: bao_tree::BaoTree,
    decoder: Decoder,
    /// The groups that the sink kept and did not record yet.
    kept: Groups,
    /// The bytes of `kept`.
    unrecorded: u64,
    /// Whether the store holds the blob whole, from the start or since another
    /// sink completed it: the sink still verifies each part, and writes a
    /// group only where the bytes of the blob went bad.
    whole: bool,
    /// The part of the blob that this sink writes, once it has one. See
    /// [`RangeSink::claim`].
    part: Option<Part>,
    /// The items that verified before the first group, which the sink keeps
    /// once it claims the record: the pairs of one path of the tree.
    pending: Vec<Item>,
    /// Whether a part did not verify: the sink takes no more.
    failed: bool,
}

impl FileSystem {
    /// Open a sink of the range `range` of the blob `digest` of `size` bytes.
    async fn open_range_sink(
        &self,
        digest: Blake3Hash,
        size: u64,
        range: dialog_effects::blob::ByteRange,
    ) -> Result<RangeSink, BlobError> {
        let end = bao::group_range(size, range.offset, range.length).map_err(BlobError::Storage)?;
        let blob_dir = self.blob()?;
        blob_dir.ensure_dir().await?;
        let whole = blob_dir.resolve(&blob_key(&digest))?.exists().await;
        Ok(RangeSink {
            decoder: Decoder::new(&digest, size, range.offset, end),
            tree: bao::tree(size),
            blob_dir,
            digest,
            size,
            kept: Groups::new(),
            unrecorded: 0,
            whole,
            part: None,
            pending: Vec::new(),
            failed: false,
        })
    }
}

impl RangeSink {
    /// Takes each item of the encoding that the decoder holds, and keeps it,
    /// unless the store holds the blob whole. The items before the first
    /// group wait until the sink claims the record.
    async fn keep(&mut self) -> Result<(), BlobError> {
        while let Some(item) = self.decoder.next_item() {
            match item {
                Ok(item) if !self.whole && self.part.is_none() => {
                    let group = matches!(item, Item::Group { .. });
                    self.pending.push(item);
                    if group {
                        self.claim().await?;
                        for item in std::mem::take(&mut self.pending) {
                            self.put(item).await?;
                        }
                    }
                }
                Ok(item) => self.put(item).await?,
                Err(unverified) => {
                    self.failed = true;
                    // A sink that claimed no record kept nothing to record.
                    if self.part.is_some() {
                        self.record().await?;
                    }
                    return Err(BlobError::Unverified {
                        digest: blob_key(&self.digest),
                        reason: unverified.to_string(),
                    });
                }
            }
        }
        if self.decoder.excess() > 0 {
            self.failed = true;
            if self.part.is_some() {
                self.record().await?;
            }
            return Err(BlobError::Unverified {
                digest: blob_key(&self.digest),
                reason: "the encoding runs past the end of its range".into(),
            });
        }
        if self.unrecorded >= RECORD_EVERY {
            self.record().await?;
        }
        Ok(())
    }

    /// Writes the group `item` into the whole blob if the blob has other bytes
    /// there, as one that went bad on the disk has. The hash of a group binds
    /// its place, so a verified group belongs there.
    async fn mend(&mut self, item: Item) -> Result<(), BlobError> {
        if let Item::Group { offset, bytes } = item {
            let blob = self.blob_dir.resolve(&blob_key(&self.digest))?;
            if blob.read_at(offset, bytes.len()).await? != bytes {
                blob.write_at(offset, &bytes).await?;
            }
        }
        Ok(())
    }

    /// Writes `item`, a pair of the outboard or a group of the blob, into the
    /// part that the sink claimed, or [mends](Self::mend) the whole blob.
    async fn put(&mut self, item: Item) -> Result<(), BlobError> {
        let Some(part) = self.part.filter(|_| !self.whole) else {
            return self.mend(item).await;
        };
        let [data, outboard] = part.files(&self.blob_dir, &self.digest)?;
        let (file, offset, bytes) = match &item {
            Item::Parent { node, pair } => match bao::pair_offset(&self.tree, *node) {
                Some(offset) => (outboard, offset, &pair[..]),
                None => return Ok(()),
            },
            Item::Group { offset, bytes } => (data, *offset, &bytes[..]),
        };
        match file.write_at(offset, bytes).await {
            Ok(()) => {
                if let Item::Group { offset, bytes } = item {
                    self.kept.insert(offset / bao::GROUP);
                    self.unrecorded += bytes.len() as u64;
                }
                Ok(())
            }
            Err(error) if file.exists().await => Err(error.into()),
            // The part is gone: the blob is whole, or a sink of another size
            // took the place.
            Err(_) if self.place()?.exists().await => {
                self.whole = true;
                self.mend(item).await
            }
            Err(_) => Err(self.displaced()),
        }
    }

    /// The place of the whole blob.
    fn place(&self) -> Result<FileSystemHandle, BlobError> {
        Ok(self.blob_dir.resolve(&blob_key(&self.digest))?)
    }

    /// Why a sink fails whose part another one removed.
    fn displaced(&self) -> BlobError {
        BlobError::Storage(format!(
            "an import of the blob {} at another size than {} bytes took the place of this one",
            blob_key(&self.digest),
            self.size
        ))
    }

    /// Joins the part of the blob that the record names, or begins one if the
    /// record names none of the size of this sink, once its first group
    /// verified, before the sink writes a pair or a group. The tree depends on the size, so a part of another size has
    /// its pairs at other places of the outboard. Bao proves a size only
    /// with the last group, so a group of the start verifies at more than
    /// one size, and a part of the blob does not prove its size. So the size
    /// whose group verified last wins: the part of another size goes, and a
    /// sink of that part that still writes fails, also where a sink of its
    /// own size began another part since. A sink whose size no group proved
    /// writes nothing, and binds no size.
    async fn claim(&mut self) -> Result<(), BlobError> {
        let (blob_dir, digest, size) = (&self.blob_dir, &self.digest, self.size);
        let whole = self.place()?;
        let record = blob_dir.resolve(&record_key(digest))?;
        self.part = locked(&record, async || {
            if whole.exists().await {
                return Ok(None);
            }
            let before = Record::read(&record).await?;
            if let Some(before) = &before
                && before.size == size
            {
                let [data, outboard] = before.part.files(blob_dir, digest)?;
                // A crash between the two moves of a completion left the
                // outboard at the place of a whole blob's.
                let moved = blob_dir.resolve(&outboard_key(digest))?;
                if !outboard.exists().await && moved.exists().await {
                    moved.rename(&outboard).await?;
                }
                if data.exists().await && outboard.exists().await {
                    return Ok(Some(before.part));
                }
            }
            // The files before the record, so a part that a record names has
            // its files.
            let part = Part::unique()?;
            for file in part.files(blob_dir, digest)? {
                file.write(&[]).await?;
            }
            let begun = Record {
                part,
                size,
                groups: Groups::new(),
            };
            record.write_atomic(&begun.encode()).await?;
            if let Some(before) = before {
                for leftover in before.part.files(blob_dir, digest)? {
                    leftover.remove().await?;
                }
            }
            Ok(Some(part))
        })
        .await?;
        self.whole = self.part.is_none();
        Ok(())
    }

    /// Adds the groups that the sink kept to the record of the partial blob,
    /// and moves the blob to its place once the record names each group. The
    /// bytes and the hashes reach the disk before the record names them, so a
    /// record never names a group whose bytes a power loss left out.
    async fn record(&mut self) -> Result<(), BlobError> {
        let kept = std::mem::take(&mut self.kept);
        self.unrecorded = 0;
        let Some(part) = self.part.filter(|_| !self.whole) else {
            return Ok(());
        };
        let (blob_dir, digest, size) = (&self.blob_dir, &self.digest, self.size);
        let dest = self.place()?;
        let record = blob_dir.resolve(&record_key(digest))?;
        let whole = locked(&record, async || {
            let [data, outboard] = part.files(blob_dir, digest)?;
            let ours = Record::read(&record)
                .await?
                .filter(|record| record.part == part);
            if dest.exists().await {
                // Another sink completed the blob: what this one wrote since
                // is a copy of bytes that the blob holds.
                for leftover in [&data, &outboard] {
                    leftover.remove().await?;
                }
                if ours.is_some() {
                    record.remove().await?;
                }
                return Ok(true);
            }
            let Some(Record { mut groups, .. }) = ours else {
                return Err(self.displaced());
            };
            data.sync().await?;
            outboard.sync().await?;
            groups.extend(&kept);
            if !groups.covers(bao::groups(size)) {
                if !kept.is_empty() {
                    let named = Record { part, size, groups };
                    record.write_atomic(&named.encode()).await?;
                }
                return Ok(false);
            }
            // The outboard first: a blob that the store holds has its
            // outboard. An outboard that is there already is whole, as one
            // that a crash left between the two moves is: the partial one,
            // which can hold the pairs of one range alone, does not replace
            // it.
            let whole_outboard = blob_dir.resolve(&outboard_key(digest))?;
            if size <= bao::GROUP || whole_outboard.exists().await {
                outboard.remove().await?;
            } else {
                outboard.rename(&whole_outboard).await?;
            }
            data.rename(&dest).await?;
            record.remove().await?;
            Ok(true)
        })
        .await?;
        self.whole = whole;
        Ok(())
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSink for RangeSink {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), BlobError> {
        if self.failed {
            return Err(BlobError::Unverified {
                digest: blob_key(&self.digest),
                reason: "an earlier part of the range did not verify".into(),
            });
        }
        self.decoder.push(bytes);
        self.keep().await
    }

    async fn finish(mut self: Box<Self>) -> Result<Blake3Hash, BlobError> {
        if self.size == 0 {
            // The empty blob has no group to verify, and its hash says all.
            if self.digest != Blake3Hash::hash(&[]) {
                return Err(BlobError::Unverified {
                    digest: blob_key(&self.digest),
                    reason: "it is not the hash of an empty blob".into(),
                });
            }
            self.place()?.write(&[]).await?;
        } else if !self.kept.is_empty() {
            self.record().await?;
        }
        Ok(self.digest.clone())
    }
}

/// The most bytes that one call of [`HeldSource::next`] gives.
const HELD_CHUNK: u64 = 1024 * 1024;

/// A [`BlobSource`] of a range of a blob that the store holds in part, which
/// holds each group of the range. It reads the file a chunk at a time, and
/// not as one stream: an import of another range that writes the file
/// meanwhile ends a stream of it in a browser.
struct HeldSource {
    partial: FileSystemHandle,
    /// The place of the whole blob, where the bytes move once a sink
    /// completes it.
    whole: FileSystemHandle,
    at: u64,
    end: u64,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSource for HeldSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        if self.at >= self.end {
            return Ok(None);
        }
        let length = (self.end - self.at).min(HELD_CHUNK) as usize;
        let bytes = match self.partial.read_at(self.at, length).await {
            Ok(bytes) => bytes,
            Err(_) if self.whole.exists().await => self.whole.read_at(self.at, length).await?,
            Err(error) => return Err(error.into()),
        };
        if bytes.len() != length {
            return Err(BlobError::Storage(format!(
                "the store holds {length} bytes of the blob at {}, and read {}",
                self.at,
                bytes.len()
            )));
        }
        self.at += length as u64;
        Ok(Some(bytes))
    }
}

/// The most bytes of the encoding of a verified range that one call of
/// [`VerifiedSource::next`] gives.
const VERIFIED_CHUNK: usize = 1024 * 1024;

/// A [`BlobSource`] of a verified range: its header, and then the encoding of
/// its groups, which the store reads a group and a pair at a time. A part
/// that does not verify, as a group that went bad on the disk, ends the
/// source with an error after the parts before it.
struct VerifiedSource {
    header: Option<[u8; bao::HEADER]>,
    encoder: Encoder,
    digest: Blake3Hash,
    data: FileSystemHandle,
    outboard: FileSystemHandle,
    /// Whether the blob is whole: a pair of its outboard that does not verify
    /// then removes the outboard, which the next read builds again from the
    /// bytes.
    whole: bool,
    /// Why the next call fails, after a call that gave the parts before it.
    failure: Option<BlobError>,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSource for VerifiedSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        if let Some(header) = self.header.take() {
            return Ok(Some(header.to_vec()));
        }
        if let Some(failure) = self.failure.take() {
            return Err(failure);
        }
        let mut encoded = Vec::new();
        while let Some(need) = self.encoder.need() {
            let bytes = match need {
                Need::Pair { offset } => self.outboard.read_at(offset, bao::PAIR).await?,
                Need::Group { offset, length } => self.data.read_at(offset, length).await?,
            };
            match self.encoder.take(&bytes) {
                Ok(item) => encoded.extend(item),
                Err(unverified) => {
                    if self.whole && matches!(unverified, bao::Unverified::Parent(_)) {
                        let _ = self.outboard.remove().await;
                    }
                    let failure = BlobError::Unverified {
                        digest: blob_key(&self.digest),
                        reason: format!("the store holds a part that went bad: {unverified}"),
                    };
                    if encoded.is_empty() {
                        return Err(failure);
                    }
                    self.failure = Some(failure);
                    break;
                }
            }
            if encoded.len() >= VERIFIED_CHUNK {
                break;
            }
        }
        Ok((!encoded.is_empty()).then_some(encoded))
    }
}

impl FileSystem {
    /// A verified range of the blob `digest`, from `offset`, for `length`
    /// bytes or to its end: of a whole blob, or of the held part of a partial
    /// one from the start of the range. See [`Encoding::Bao`].
    async fn verified(
        &self,
        digest: &Blake3Hash,
        offset: u64,
        length: Option<u64>,
    ) -> Result<BlobReader, BlobError> {
        let blob_dir = self.blob()?;
        let whole = blob_dir.resolve(&blob_key(digest))?;
        let whole_size = whole.size().await?;
        let whole_blob = whole_size.is_some();
        let (holding, data, outboard) = if let Some(size) = whole_size {
            let outboard = blob_dir.resolve(&outboard_key(digest))?;
            if size > bao::GROUP && !outboard.exists().await {
                rebuild_outboard(digest, &whole, &blob_dir, &outboard).await?;
            }
            let ranges = vec![(0, size)];
            (Holding { size, ranges }, whole, outboard)
        } else if let Some((part, holding)) = self.partial(digest).await? {
            let [data, outboard] = part.files(&blob_dir, digest)?;
            (holding, data, outboard)
        } else {
            return Err(BlobError::NotFound(blob_key(digest)));
        };
        let size = holding.size;
        if !bao::is_walkable(size) {
            return Err(BlobError::Storage(bao::too_large(size)));
        }
        let end = length.map_or(size, |length| offset.saturating_add(length).min(size));
        let (first, last) = if end > offset {
            bao::groups_of(size, offset, end)
        } else {
            let first = bao::groups_of(size, offset, offset).0;
            (first, first)
        };
        let covered = last.min(holding.held_from(first)).max(first);
        Ok(Box::new(VerifiedSource {
            header: Some(bao::header(size, covered)),
            encoder: Encoder::new(digest, size, first, covered),
            digest: digest.clone(),
            whole: whole_blob,
            data,
            outboard,
            failure: None,
        }))
    }
}

/// Builds the outboard of the whole blob `whole`, which a store wrote before
/// it kept outboards, and keeps it at `place`, if its bytes hash to `digest`.
async fn rebuild_outboard(
    digest: &Blake3Hash,
    whole: &FileSystemHandle,
    blob_dir: &FileSystemHandle,
    place: &FileSystemHandle,
) -> Result<(), BlobError> {
    let mut builder = OutboardBuilder::new();
    let mut staged = blob_dir.resolve(STAGING)?.writer().await?;
    let mut reader = whole.reader().await?;
    while let Some(chunk) = reader.next().await {
        let pairs = builder.update(&chunk?);
        staged.write_all(&pairs).await?;
    }
    let (hash, pairs) = builder.finish();
    staged.write_all(&pairs).await?;
    if &hash != digest {
        let _ = staged.discard().await;
        return Err(BlobError::DigestMismatch {
            expected: blob_key(digest),
            actual: blob_key(&hash),
        });
    }
    staged.finish_to(place).await?;
    Ok(())
}

#[dialog_capability::provider]
impl Provider<Read> for FileSystem {
    async fn execute(&self, effect: Capability<Read>) -> Result<BlobReader, BlobError> {
        let digest = effect.digest();
        let handle = self.blob()?.resolve(&blob_key(digest))?;
        let (offset, length) = match effect.range() {
            Some(range) => (range.offset, range.length),
            None => (0, None),
        };
        if effect.encoding() == Some(Encoding::Bao) {
            return self.verified(digest, offset, length).await;
        }
        if handle.exists().await {
            let reader = handle.reader_range(offset, length).await?;
            return Ok(Box::new(FileBlobSource(reader)));
        }
        // Raw bytes cannot say that they end short, so the store answers a
        // range that it holds each byte of, and no other.
        let Some((part, (offset, end))) = self
            .partial(digest)
            .await?
            .and_then(|(part, holding)| Some((part, holding.range(offset, length)?)))
        else {
            return Err(BlobError::NotFound(blob_key(digest)));
        };
        let [partial, _] = part.files(&self.blob()?, digest)?;
        Ok(Box::new(HeldSource {
            partial,
            whole: handle,
            at: offset,
            end,
        }))
    }
}

/// The bytes that the blob store keeps: the length of each whole blob and
/// outboard, and of each partial blob the bytes of the groups that its record
/// names, with its outboard. A staged write, a lock, and a temporary file
/// keep nothing yet. The store reads the record of each partial blob, and no
/// blob.
#[dialog_capability::provider]
impl Provider<Usage> for FileSystem {
    async fn execute(&self, _effect: Capability<Usage>) -> Result<u64, BlobError> {
        let blob_dir = self.blob()?;
        let mut kept = 0u64;
        let names: std::collections::HashSet<_> = blob_dir.list().await?.into_iter().collect();
        for name in &names {
            // The outboard of a partial blob is sparse: what it keeps is the
            // pairs that verify the groups of the record.
            if name.starts_with(STAGING)
                || name.ends_with(".lock")
                || name.ends_with(".tmp")
                || name.ends_with(&format!(".{PARTIAL}.{OUTBOARD}"))
            {
                continue;
            }
            let file = blob_dir.resolve(name)?;
            // The bytes of a partial blob have holes: what it keeps is the
            // groups that its record names, and their pairs.
            if name.ends_with(&format!(".{PARTIAL}")) {
                continue;
            }
            if let Some(key) = name.strip_suffix(&format!(".{HELD}")) {
                kept += file.size().await?.unwrap_or(0);
                if let Some(Record { part, size, groups }) = Record::read(&file).await?
                    && names.contains(&part.data(key))
                {
                    kept += groups
                        .bytes(size)
                        .iter()
                        .map(|(start, end)| end - start)
                        .sum::<u64>()
                        + groups.pairs(size);
                }
                continue;
            }
            kept += file.size().await?.unwrap_or(0);
        }
        Ok(kept)
    }
}

/// Which bytes of a blob the store holds: from the length of a whole blob,
/// or from the record of a partial one.
#[dialog_capability::provider]
impl Provider<Held> for FileSystem {
    async fn execute(&self, effect: Capability<Held>) -> Result<Option<Holding>, BlobError> {
        self.holding(effect.digest()).await
    }
}

/// The proof of a range of a blob, from the pairs of its outboard on the
/// paths to the first and the last group of the range: of the outboard of a
/// whole blob, which the store builds first for a blob that it wrote before
/// it kept outboards, or of the outboard of a partial blob that holds each
/// group whose path the proof reads. A pair of the outboard of a whole blob
/// that does not verify removes the outboard, which the next read builds
/// again.
#[dialog_capability::provider]
impl Provider<Proof> for FileSystem {
    async fn execute(
        &self,
        effect: Capability<Proof>,
    ) -> Result<Option<Vec<Blake3Hash>>, BlobError> {
        let (digest, size, range) = (effect.digest(), effect.size(), effect.range());
        let end = range
            .length
            .map_or(size, |length| range.offset.saturating_add(length).min(size));
        if range.offset >= end {
            return Err(BlobError::Storage(format!(
                "a proof covers at least one byte of the blob, of {size} bytes"
            )));
        }
        if !bao::is_walkable(size) {
            return Err(BlobError::Storage(bao::too_large(size)));
        }
        let proof = bao::Proof::new(size, range.offset, end);
        let blob_dir = self.blob()?;
        let whole = blob_dir.resolve(&blob_key(digest))?;
        // A sink can complete the blob while the proof reads its partial
        // outboard: the proof then reads the outboard of the whole blob.
        for _ in 0..2 {
            let (outboard, whole_blob) = match whole.size().await? {
                Some(held) if held != size => return Ok(None),
                Some(_) => {
                    let outboard = blob_dir.resolve(&outboard_key(digest))?;
                    if size > bao::GROUP && !outboard.exists().await {
                        rebuild_outboard(digest, &whole, &blob_dir, &outboard).await?;
                    }
                    (outboard, true)
                }
                None => {
                    let (part, holding) = match self.partial(digest).await? {
                        Some((part, holding)) if holding.size == size => (part, holding),
                        // Another sink completed the blob since.
                        None if whole.exists().await => continue,
                        _ => return Ok(None),
                    };
                    if !proof.groups().all(|group| holding.held_from(group) > group) {
                        return Ok(None);
                    }
                    let [_, outboard] = part.files(&blob_dir, digest)?;
                    (outboard, false)
                }
            };
            let mut pairs = std::collections::HashMap::new();
            let mut moved = false;
            for offset in proof.pairs() {
                match outboard.read_at(offset, bao::PAIR).await {
                    Ok(pair) => {
                        pairs.insert(offset, pair);
                    }
                    Err(_) if !whole_blob && whole.exists().await => {
                        moved = true;
                        break;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            if moved {
                continue;
            }
            let pair = |offset| {
                pairs
                    .get(&offset)
                    .and_then(|pair| <[u8; bao::PAIR]>::try_from(pair.as_slice()).ok())
            };
            return match proof.hashes(digest, pair) {
                Ok(hashes) => {
                    Ok(hashes.map(|hashes| hashes.into_iter().map(Blake3Hash::from).collect()))
                }
                Err(unverified) => {
                    if whole_blob {
                        let _ = outboard.remove().await;
                    }
                    Err(BlobError::Unverified {
                        digest: blob_key(digest),
                        reason: format!("the store holds a part that went bad: {unverified}"),
                    })
                }
            };
        }
        Ok(None)
    }
}

#[dialog_capability::provider]
impl Provider<ImportRange> for FileSystem {
    async fn execute(&self, effect: Capability<ImportRange>) -> Result<BlobWriter, BlobError> {
        let sink = self
            .open_range_sink(effect.digest().clone(), effect.size(), effect.range())
            .await?;
        Ok(Box::new(sink))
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

    /// Writes `payload` as a blob through an ingest sink, in pieces of 8 KiB.
    async fn ingest(fs: &FileSystem, payload: &[u8]) -> Blake3Hash {
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .write()
            .perform(fs)
            .await
            .unwrap();
        for chunk in payload.chunks(8192) {
            sink.write_all(chunk).await.unwrap();
        }
        sink.finish().await.unwrap()
    }

    /// The names of the files in the blob directory of `fs`.
    async fn blob_files(fs: &FileSystem) -> Vec<String> {
        let mut files = fs.blob().unwrap().list().await.unwrap();
        files.sort();
        files
    }

    #[dialog_common::test]
    async fn it_keeps_an_outboard_for_a_blob_of_more_than_one_group() {
        let fs = test_space("blob-outboard").await;
        let payload: Vec<u8> = (0..16 * 1024 + 1).map(|i| (i % 251) as u8).collect();

        let hash = ingest(&fs, &payload).await;

        let outboard = fs
            .blob()
            .unwrap()
            .resolve(&outboard_key(&hash))
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(outboard.len(), 64);
        assert_eq!(outboard, crate::bao::outboard(&payload).1);
        assert_eq!(
            blob_files(&fs).await,
            [blob_key(&hash), outboard_key(&hash)]
        );
    }

    #[dialog_common::test]
    async fn it_keeps_no_outboard_for_a_blob_of_one_group() {
        let fs = test_space("blob-one-group").await;
        let payload = vec![7u8; 16 * 1024];

        let hash = ingest(&fs, &payload).await;

        assert_eq!(blob_files(&fs).await, [blob_key(&hash)]);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_keeps_nothing_of_a_write_that_does_not_end() {
        let fs = test_space("blob-dropped").await;
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .write()
            .perform(&fs)
            .await
            .unwrap();
        sink.write_all(&vec![3u8; 100 * 1024]).await.unwrap();

        drop(sink);

        assert_eq!(blob_files(&fs).await, Vec::<String>::new());
    }

    #[dialog_common::test]
    async fn it_keeps_no_outboard_of_an_import_that_does_not_verify() {
        let fs = test_space("blob-forged-outboard").await;
        let payload = vec![5u8; 100 * 1024];
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .import(Blake3Hash::from([0u8; 32]), payload.len() as u64)
            .perform(&fs)
            .await
            .unwrap();
        sink.write_all(&payload).await.unwrap();

        assert!(matches!(
            sink.finish().await,
            Err(BlobError::DigestMismatch { .. })
        ));
        assert_eq!(blob_files(&fs).await, Vec::<String>::new());
    }

    #[dialog_common::test]
    async fn it_keeps_the_groups_of_the_middle_of_a_blob_alone() {
        let fs = test_space("blob-partial-middle").await;
        crate::bao::conformance::it_keeps_the_groups_of_the_middle_alone(&fs, &subject()).await;
    }

    #[dialog_common::test]
    async fn it_holds_a_blob_whole_once_it_keeps_each_group() {
        let fs = test_space("blob-partial-whole").await;
        crate::bao::conformance::it_holds_a_blob_whole_once_it_keeps_each_group(&fs, &subject())
            .await;
        // The partial blob gave its place to the whole blob and its outboard.
        let mut files = blob_files(&fs).await;
        files.retain(|name| !name.ends_with(".lock"));
        assert_eq!(files.len(), 2, "{files:?}");
        assert!(
            files.iter().any(|name| name.ends_with(".outboard")),
            "{files:?}"
        );
    }

    #[dialog_common::test]
    async fn it_refuses_a_group_that_does_not_verify() {
        let fs = test_space("blob-partial-unverified").await;
        crate::bao::conformance::it_refuses_a_group_that_does_not_verify(&fs, &subject()).await;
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

    #[dialog_common::test]
    async fn it_keeps_both_of_two_imports_of_one_blob_at_once() {
        let fs = test_space("blob-partial-two").await;
        crate::bao::conformance::it_keeps_both_of_two_imports_at_once(&fs, &subject()).await;
    }

    #[dialog_common::test]
    async fn it_imports_a_blob_after_a_sink_of_another_size_kept_nothing() {
        let fs = test_space("blob-partial-nothing").await;
        crate::bao::conformance::it_imports_a_blob_after_a_sink_of_another_size_kept_nothing(
            &fs,
            &subject(),
        )
        .await;
    }

    #[dialog_common::test]
    async fn it_holds_the_part_of_the_size_whose_group_verified_last() {
        let fs = test_space("blob-partial-size").await;
        crate::bao::conformance::it_holds_the_part_of_the_size_whose_group_verified_last(
            &fs,
            &subject(),
        )
        .await;
    }

    #[dialog_common::test]
    async fn it_proves_a_range_of_a_blob_that_it_holds_whole() {
        let fs = test_space("blob-proof-whole").await;
        crate::bao::conformance::it_proves_a_range_of_a_blob_that_it_holds_whole(&fs, &subject())
            .await;
    }

    #[dialog_common::test]
    async fn it_proves_a_range_of_a_blob_that_it_holds_in_part() {
        let fs = test_space("blob-proof-partial").await;
        crate::bao::conformance::it_proves_a_range_of_a_blob_that_it_holds_in_part(&fs, &subject())
            .await;
    }

    #[dialog_common::test]
    async fn it_verifies_a_range_of_a_blob_that_it_holds_whole() {
        let fs = test_space("blob-partial-verify-whole").await;
        crate::bao::conformance::it_verifies_a_range_of_a_blob_that_it_holds_whole(&fs, &subject())
            .await;
    }

    /// A crash between the two moves of a completion leaves the whole
    /// outboard in place and the record of the partial blob: the outboard of
    /// a later import, which holds the pairs of its range alone, does not
    /// replace it.
    #[dialog_common::test]
    async fn it_keeps_a_whole_outboard_that_a_crash_left_beside_a_partial_blob() {
        use crate::bao::conformance::{blob, encoding, import};
        let fs = test_space("blob-partial-crash").await;
        let bytes = blob(8 * crate::bao::GROUP as usize);
        let size = bytes.len() as u64;
        let digest = Blake3Hash::from(*blake3::hash(&bytes).as_bytes());
        let half = 4 * crate::bao::GROUP;
        import(&fs, &subject(), &bytes, 0, half, &encoding(&bytes, 0, half))
            .await
            .unwrap();
        // The crash: the whole outboard moved to its place, and the partial
        // outboard with it.
        let blob_dir = fs.blob().unwrap();
        let outboard = crate::bao::outboard(&bytes).1;
        let record = blob_dir.resolve(&record_key(&digest)).unwrap();
        let part = Record::read(&record).await.unwrap().unwrap().part;
        let [_, partial_outboard] = part.files(&blob_dir, &digest).unwrap();
        partial_outboard.remove().await.unwrap();
        blob_dir
            .resolve(&outboard_key(&digest))
            .unwrap()
            .write(&outboard)
            .await
            .unwrap();

        import(
            &fs,
            &subject(),
            &bytes,
            half,
            size,
            &encoding(&bytes, half, size),
        )
        .await
        .unwrap();

        let kept = blob_dir
            .resolve(&outboard_key(&digest))
            .unwrap()
            .read()
            .await
            .unwrap();
        assert_eq!(kept, outboard);
        assert_eq!(
            blob_dir
                .resolve(&blob_key(&digest))
                .unwrap()
                .read()
                .await
                .unwrap(),
            bytes
        );
    }

    #[dialog_common::test]
    async fn it_drops_the_part_of_a_blob_that_it_takes_in_whole() {
        let fs = test_space("blob-partial-whole").await;
        crate::bao::conformance::it_drops_the_part_of_a_blob_that_it_takes_in_whole(
            &fs,
            &subject(),
        )
        .await;
        assert_eq!(blob_files(&fs).await.len(), 2, "the blob and its outboard");
    }

    /// A record of a partial blob that does not read says nothing of what the
    /// store holds: a read does not find the blob, and the next import starts
    /// the record again.
    #[dialog_common::test]
    async fn it_sets_aside_a_record_that_does_not_read() {
        use crate::bao::conformance::{blob, encoding, import};
        let fs = test_space("blob-partial-record").await;
        let bytes = blob(8 * crate::bao::GROUP as usize);
        let digest = Blake3Hash::hash(&bytes);
        let half = 4 * crate::bao::GROUP;
        let held = record_key(&digest);
        let record = fs.blob().unwrap().resolve(&held).unwrap();
        for damage in [&b"not a record"[..], &[0xff; 24], &[0xff; 40]] {
            record.write(damage).await.unwrap();

            let read = subject().reader().archive().blob();
            let read = read.read(digest.clone()).perform(&fs).await;
            assert!(matches!(read, Err(BlobError::NotFound(_))));

            import(&fs, &subject(), &bytes, 0, half, &encoding(&bytes, 0, half))
                .await
                .unwrap();
            let holding = fs.holding(&digest).await.unwrap().unwrap();
            assert_eq!(holding.ranges, [(0, half)]);
        }
    }

    /// A sink whose part was removed, and begun again at its own size, says so
    /// at its end, and records none of what it wrote.
    #[dialog_common::test]
    async fn it_refuses_the_end_of_an_import_whose_part_began_again() {
        use crate::bao::GROUP;
        use crate::bao::conformance::{blob, encoding, import, import_at};
        use dialog_effects::blob::ByteRange;
        let fs = test_space("blob-partial-again").await;
        let bytes = blob(6 * GROUP as usize - 100);
        let size = bytes.len() as u64;
        let digest = Blake3Hash::hash(&bytes);
        let part = |start, end| encoding(&bytes, start, end);
        let range = ByteRange {
            offset: 2 * GROUP,
            length: Some(2 * GROUP),
        };
        let mut sink = subject()
            .writer()
            .archive()
            .blob()
            .import_range(digest.clone(), size, range)
            .perform(&fs)
            .await
            .unwrap();
        sink.write_all(&part(2 * GROUP, 4 * GROUP)).await.unwrap();
        let (other, group) = (size + 1, 2 * GROUP);
        let start = part(0, group);
        import_at(&fs, &subject(), digest.clone(), other, 0, group, &start)
            .await
            .unwrap();
        let end = part(4 * GROUP, size);
        import(&fs, &subject(), &bytes, 4 * GROUP, size, &end)
            .await
            .unwrap();

        let ended = sink.finish().await;

        assert!(matches!(ended, Err(BlobError::Storage(_))), "{ended:?}");
        let holding = fs.holding(&digest).await.unwrap().unwrap();
        assert_eq!(holding.ranges, [(4 * GROUP, size)]);
        let mut files = blob_files(&fs).await;
        files.retain(|name| !name.ends_with(".lock"));
        assert_eq!(files.len(), 3, "one part and its record: {files:?}");
    }

    /// A reader of a part that an import of another size removes fails, and
    /// gives no bytes that the store doesn't hold.
    #[dialog_common::test]
    async fn it_ends_a_read_of_a_part_that_was_removed() {
        use crate::bao::GROUP;
        use crate::bao::conformance::{blob, encoding, import, import_at};
        let fs = test_space("blob-partial-removed").await;
        let bytes = blob(6 * GROUP as usize - 100);
        let size = bytes.len() as u64;
        let digest = Blake3Hash::hash(&bytes);
        let (half, end) = (2 * GROUP, 4 * GROUP);
        let start = encoding(&bytes, 0, half);
        import(&fs, &subject(), &bytes, 0, half, &start)
            .await
            .unwrap();
        let read = Read::range(digest.clone(), 0, Some(half));
        let read = subject().reader().archive().blob().invoke(read);
        let mut reader = read.perform(&fs).await.unwrap();

        let later = encoding(&bytes, half, end);
        import_at(&fs, &subject(), digest, size + 1, half, end, &later)
            .await
            .unwrap();

        let read = reader.next().await;
        assert!(matches!(read, Err(BlobError::Storage(_))), "{read:?}");
    }

    #[dialog_common::test]
    async fn it_keeps_the_bytes_of_a_blob_right_where_its_part_began_again() {
        let fs = test_space("blob-partial-begun").await;
        crate::bao::conformance::it_keeps_the_bytes_right_where_a_part_began_again(&fs, &subject())
            .await;
    }

    #[dialog_common::test]
    async fn it_reads_on_while_two_imports_complete_the_blob() {
        let fs = test_space("blob-partial-completed").await;
        crate::bao::conformance::it_reads_on_while_two_imports_complete_the_blob(&fs, &subject())
            .await;
    }

    #[dialog_common::test]
    async fn it_holds_an_empty_blob_that_it_imports_as_a_range() {
        let fs = test_space("blob-partial-empty").await;
        crate::bao::conformance::it_holds_an_empty_blob_that_it_imports(&fs, &subject()).await;
    }

    /// A verified group replaces the bytes of a whole blob that went bad on
    /// the disk, so a reader that finds the damage can fetch that part alone.
    #[dialog_common::test]
    async fn it_mends_a_group_of_a_whole_blob_that_went_bad() {
        use crate::bao::conformance::{blob, encoding, import};
        let fs = test_space("blob-mend").await;
        let group = crate::bao::GROUP;
        let bytes = blob(8 * group as usize + 5);
        let digest = ingest(&fs, &bytes).await;
        let kept = fs.blob().unwrap().resolve(&blob_key(&digest)).unwrap();
        kept.write_at(3 * group + 9, b"damage").await.unwrap();
        assert_ne!(kept.read().await.unwrap(), bytes);

        let (start, end) = (3 * group, 4 * group);
        import(
            &fs,
            &subject(),
            &bytes,
            start,
            end,
            &encoding(&bytes, start, end),
        )
        .await
        .unwrap();

        assert_eq!(kept.read().await.unwrap(), bytes);
    }

    /// An import waits while another process holds the lock of the record.
    /// In a browser the web locks wait their turn, as
    /// `it_keeps_both_of_two_imports_of_one_blob_at_once` shows there.
    #[cfg(not(target_arch = "wasm32"))]
    #[dialog_common::test]
    async fn it_waits_for_another_process_that_holds_the_record() {
        use crate::bao::conformance::{blob, encoding, import};
        let fs = test_space("blob-partial-lock").await;
        let bytes = blob(8 * crate::bao::GROUP as usize);
        let digest = Blake3Hash::hash(&bytes);
        let half = 4 * crate::bao::GROUP;
        let held = record_key(&digest);
        let lock = fs.blob().unwrap().resolve(&format!("{held}.lock")).unwrap();
        // A lock file that does not name its holder is held.
        lock.write(b"another process").await.unwrap();

        let encoded = encoding(&bytes, 0, half);
        let importer = subject();
        let importing = import(&fs, &importer, &bytes, 0, half, &encoded);
        let released = async {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            lock.remove().await.unwrap();
        };
        let (imported, ()) = futures_util::join!(importing, released);

        imported.unwrap();
        let holding = fs.holding(&digest).await.unwrap().unwrap();
        assert_eq!(holding.ranges, [(0, half)]);
    }

    #[dialog_common::test]
    async fn it_counts_the_bytes_that_it_keeps() {
        let fs = test_space("blob-usage").await;
        crate::bao::conformance::it_counts_the_bytes_that_it_keeps(&fs, &subject()).await;
    }

    #[dialog_common::test]
    async fn it_answers_a_verified_range_of_a_whole_blob() {
        let fs = test_space("blob-verified-whole").await;
        crate::bao::conformance::it_answers_a_verified_range_of_a_whole_blob(&fs, &subject()).await;
    }

    #[dialog_common::test]
    async fn it_answers_the_held_start_of_a_range() {
        let fs = test_space("blob-verified-partial").await;
        crate::bao::conformance::it_answers_the_held_start_of_a_range(&fs, &subject()).await;
    }

    /// A group that went bad on the disk ends a verified range before it:
    /// the store sends the groups before it, and then an error, and never a
    /// group that does not verify.
    #[dialog_common::test]
    async fn it_ends_a_verified_range_before_a_group_that_went_bad() {
        let fs = test_space("blob-verified-bad").await;
        let payload: Vec<u8> = (0..10 * crate::bao::GROUP as usize)
            .map(|i| (i % 249) as u8)
            .collect();
        let digest = ingest(&fs, &payload).await;
        let file = fs.blob().unwrap().resolve(&blob_key(&digest)).unwrap();
        file.write_at(4 * crate::bao::GROUP + 9, &[payload[4 * 16384 + 9] ^ 1])
            .await
            .unwrap();
        let mut reader = subject()
            .reader()
            .archive()
            .blob()
            .invoke(Read::verified(digest.clone(), 0, None))
            .perform(&fs)
            .await
            .unwrap();

        let mut bytes = Vec::new();
        let ended = loop {
            match reader.next().await {
                Ok(Some(chunk)) => bytes.extend(chunk),
                Ok(None) => break None,
                Err(error) => break Some(error),
            }
        };

        assert!(
            matches!(ended, Some(BlobError::Unverified { .. })),
            "{ended:?}"
        );
        let mut decoder =
            crate::bao::Decoder::new(&digest, payload.len() as u64, 0, payload.len() as u64);
        decoder.push(&bytes[crate::bao::HEADER..]);
        let mut groups = 0;
        while let Some(item) = decoder.next_item() {
            if let crate::bao::Item::Group { .. } = item.unwrap() {
                groups += 1;
            }
        }
        assert_eq!(groups, 4, "the groups before the bad one");
    }

    /// A whole blob whose outboard holds a pair that does not verify, as one
    /// that went bad on the disk does, ends its verified range at that pair once, and removes the outboard. The next read
    /// builds it again from the bytes, and answers the whole range.
    #[dialog_common::test]
    async fn it_builds_again_an_outboard_whose_pair_does_not_verify() {
        let fs = test_space("blob-verified-pair").await;
        let payload = crate::bao::conformance::blob(10 * crate::bao::GROUP as usize);
        let digest = ingest(&fs, &payload).await;
        let outboard = fs.blob().unwrap().resolve(&outboard_key(&digest)).unwrap();
        outboard.write_at(0, &[7; crate::bao::PAIR]).await.unwrap();
        let mut reader = subject()
            .reader()
            .archive()
            .blob()
            .invoke(Read::verified(digest.clone(), 0, None))
            .perform(&fs)
            .await
            .unwrap();

        let ended = loop {
            match reader.next().await {
                Ok(Some(_)) => {}
                Ok(None) => break None,
                Err(error) => break Some(error),
            }
        };
        let again = crate::bao::conformance::verified(&fs, &subject(), &digest, 0, None).await;

        assert!(
            matches!(ended, Some(BlobError::Unverified { .. })),
            "{ended:?}"
        );
        let ((size, covered), _) = again.unwrap();
        assert_eq!(
            (size, covered),
            (payload.len() as u64, payload.len() as u64)
        );
        assert_eq!(
            outboard.read().await.unwrap(),
            crate::bao::outboard(&payload).1
        );
    }

    /// A proof of a whole blob whose outboard holds a pair on its path that
    /// does not verify fails once, and removes the outboard. The next proof
    /// builds it again from the bytes.
    #[dialog_common::test]
    async fn it_builds_again_an_outboard_whose_pair_fails_a_proof() {
        use dialog_effects::blob::ByteRange;
        let fs = test_space("blob-proof-pair").await;
        let group = crate::bao::GROUP;
        let payload = crate::bao::conformance::blob(10 * group as usize);
        let size = payload.len() as u64;
        let digest = ingest(&fs, &payload).await;
        let outboard = fs.blob().unwrap().resolve(&outboard_key(&digest)).unwrap();
        // The pair of the root comes last in post order.
        let root = crate::bao::outboard_size(size) - crate::bao::PAIR as u64;
        outboard
            .write_at(root, &[7; crate::bao::PAIR])
            .await
            .unwrap();
        let range = ByteRange {
            offset: 3 * group,
            length: Some(4 * group),
        };
        let prove = || {
            subject()
                .reader()
                .archive()
                .blob()
                .proof(digest.clone(), size, range)
                .perform(&fs)
        };

        let failed = prove().await;
        let again = prove().await.unwrap().expect("a proof of the whole blob");

        assert!(
            matches!(failed, Err(BlobError::Unverified { .. })),
            "{failed:?}"
        );
        let again: Vec<[u8; 32]> = again.iter().map(|hash| *hash.as_bytes()).collect();
        assert_eq!(
            crate::bao::conformance::root_of(&payload, 3 * group, 7 * group, &again),
            Some(*digest.as_bytes())
        );
    }

    /// A blob that a store wrote before it kept outboards gets one at its
    /// first verified read.
    #[dialog_common::test]
    async fn it_builds_the_outboard_of_an_older_blob_at_its_first_verified_read() {
        let fs = test_space("blob-verified-older").await;
        let payload = crate::bao::conformance::blob(3 * crate::bao::GROUP as usize);
        let digest = ingest(&fs, &payload).await;
        let outboard = fs.blob().unwrap().resolve(&outboard_key(&digest)).unwrap();
        outboard.remove().await.unwrap();

        let read = crate::bao::conformance::verified(&fs, &subject(), &digest, 0, None).await;

        assert!(read.is_ok(), "{:?}", read.err());
        assert_eq!(
            outboard.read().await.unwrap(),
            crate::bao::outboard(&payload).1
        );
    }
}
