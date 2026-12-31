//! Blob providers for S3.
//!
//! Mirrors the archive providers, but for the streaming blob effects:
//! `Read` streams the (optionally ranged) GET response body without buffering;
//! `Import` (single-part) verifies the streamed bytes hash to the declared
//! digest, then PUTs them. Multipart upload is not yet implemented, so a large
//! `Import` is a single PUT (bounded by S3's 5 GiB single-object limit).

use async_trait::async_trait;
use base58::ToBase58;
use dialog_capability::access::AuthorizeError;
use dialog_capability::{ForkInvocation, Provider};
use dialog_common::{Blake3Hash, ConditionalSend};
use dialog_effects::blob::prelude::{BlobImportExt as _, BlobReadExt as _};
use dialog_effects::blob::{BlobError, BlobReader, BlobSink, BlobSource, BlobWriter, Import, Read};
use futures_util::{Stream, StreamExt};
use reqwest::StatusCode;
use std::pin::Pin;

use crate::S3Error;
use crate::s3::{Permit, S3, S3Invocation};

/// A stream of decoded byte chunks. The `ConditionalSend` supertrait keeps the
/// boxed stream `Send` off the web (and drops the bound on wasm) without a
/// per-target type alias.
trait ByteChunks: Stream<Item = Result<Vec<u8>, BlobError>> + ConditionalSend {}
impl<T: Stream<Item = Result<Vec<u8>, BlobError>> + ConditionalSend> ByteChunks for T {}

/// A boxed [`ByteChunks`] stream.
type ByteStream = Pin<Box<dyn ByteChunks>>;

// --- Fork entry points: redeem the authorization, then execute over S3 -----

#[dialog_capability::provider]
impl Provider<ForkInvocation<S3, Read>> for S3 {
    async fn execute(&self, input: ForkInvocation<S3, Read>) -> Result<BlobReader, BlobError> {
        input
            .authorization
            .redeem(&input.address)
            .await?
            .invoke(input.capability)
            .perform(self)
            .await
    }
}

#[dialog_capability::provider]
impl Provider<ForkInvocation<S3, Import>> for S3 {
    async fn execute(&self, input: ForkInvocation<S3, Import>) -> Result<BlobWriter, BlobError> {
        input
            .authorization
            .redeem(&input.address)
            .await?
            .invoke(input.capability)
            .perform(self)
            .await
    }
}

// --- HTTP execution ---------------------------------------------------------

#[dialog_capability::provider]
impl Provider<S3Invocation<Read>> for S3 {
    async fn execute(&self, input: S3Invocation<Read>) -> Result<BlobReader, BlobError> {
        // An object of S3 has no outboard to verify a range with.
        if input.capability.encoding().is_some() {
            return Err(BlobError::Storage(
                "an S3 bucket serves no verified range of a blob".into(),
            ));
        }
        let mut permit = input.permit;
        if let Some(range) = input.capability.range() {
            let value = match range.length {
                Some(length) => {
                    format!(
                        "bytes={}-{}",
                        range.offset,
                        range.offset + length.max(1) - 1
                    )
                }
                None => format!("bytes={}-", range.offset),
            };
            permit.headers.push(("range".to_string(), value));
        }

        // The web's fetch has no body that streams, so there the reader is
        // the whole body, read with the request (see `crate::fetch`): one
        // left for later would hold its connection until somebody read it.
        #[cfg(target_arch = "wasm32")]
        let (status, body) = crate::fetch::fetch(permit).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let (status, body) = permit
            .send()
            .await
            .map(|response| (response.status(), response))?;
        if status == StatusCode::NOT_FOUND {
            return Err(BlobError::NotFound(
                input.capability.digest().as_bytes().to_base58(),
            ));
        }
        if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
            return Err(BlobError::Authorization(AuthorizeError::UnavailableProof {
                link: format!("blob read failed: {status}"),
            }));
        }
        if !status.is_success() {
            return Err(BlobError::Storage(format!("blob read failed: {status}")));
        }

        Ok(Box::new(S3BlobSource::from(body)))
    }
}

#[dialog_capability::provider]
impl Provider<S3Invocation<Import>> for S3 {
    async fn execute(&self, input: S3Invocation<Import>) -> Result<BlobWriter, BlobError> {
        Ok(Box::new(S3BlobSink {
            permit: input.permit,
            expected: input.capability.digest().clone(),
            buffer: Vec::new(),
            hasher: blake3::Hasher::new(),
        }))
    }
}

/// Streams a GET response body as decoded chunks. On native this is reqwest's
/// chunked `bytes_stream`; on the web (where the fetch backend has no streaming
/// body) it degrades to the whole body as one chunk.
struct S3BlobSource {
    stream: ByteStream,
}

#[cfg(not(target_arch = "wasm32"))]
impl From<reqwest::Response> for S3BlobSource {
    fn from(response: reqwest::Response) -> Self {
        Self {
            stream: Box::pin(response.bytes_stream().map(|chunk| {
                chunk
                    .map(|b| b.to_vec())
                    .map_err(|e| S3Error::from(e).into())
            })),
        }
    }
}

#[cfg(target_arch = "wasm32")]
impl From<bytes::Bytes> for S3BlobSource {
    fn from(body: bytes::Bytes) -> Self {
        Self {
            stream: Box::pin(futures_util::stream::once(async move { Ok(body.to_vec()) })),
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSource for S3BlobSource {
    async fn next(&mut self) -> Result<Option<Vec<u8>>, BlobError> {
        self.stream.next().await.transpose()
    }
}

/// Buffers the streamed bytes, verifies they hash to the declared digest, then
/// PUTs them in one request on `finish`. Single-part only for now.
struct S3BlobSink {
    permit: Permit,
    expected: Blake3Hash,
    buffer: Vec<u8>,
    hasher: blake3::Hasher,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl BlobSink for S3BlobSink {
    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), BlobError> {
        self.hasher.update(bytes);
        self.buffer.extend_from_slice(bytes);
        Ok(())
    }

    async fn finish(self: Box<Self>) -> Result<Blake3Hash, BlobError> {
        let S3BlobSink {
            permit,
            expected,
            buffer,
            hasher,
        } = *self;

        let hash = Blake3Hash::from(*hasher.finalize().as_bytes());
        if hash != expected {
            return Err(BlobError::DigestMismatch {
                expected: expected.as_bytes().to_base58(),
                actual: hash.as_bytes().to_base58(),
            });
        }

        let response = permit.upload(buffer).await?;
        if response.status().is_success() {
            Ok(hash)
        } else if matches!(
            response.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ) {
            Err(BlobError::Authorization(AuthorizeError::UnavailableProof {
                link: format!("blob import failed: {}", response.status()),
            }))
        } else {
            Err(BlobError::Storage(format!(
                "blob import failed: {}",
                response.status()
            )))
        }
    }
}
