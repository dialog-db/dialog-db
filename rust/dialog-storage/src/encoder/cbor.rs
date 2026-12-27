use crate::DialogStorageError;

use super::Encoder;
use async_trait::async_trait;
use dialog_common::ConditionalSync;
use serde::{Serialize, de::DeserializeOwned};

/// What is made room for before a value is encoded, in bytes. Most cells, a
/// branch's head and what its rules are owed among them, are a few hundred:
/// from nothing, the buffer would be grown seven times to hold one.
const ENCODED: usize = 512;

/// A basic [`Encoder`] implementation that encodes data as IPLD-compatible CBOR
#[derive(Debug, Clone)]
pub struct CborEncoder;

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl Encoder for CborEncoder {
    type Bytes = Vec<u8>;
    type Hash = [u8; 32];
    type Error = DialogStorageError;

    async fn encode<T>(&self, block: &T) -> Result<(Self::Hash, Self::Bytes), Self::Error>
    where
        T: Serialize + ConditionalSync + std::fmt::Debug,
    {
        let mut bytes = Vec::with_capacity(ENCODED);
        serde_ipld_dagcbor::to_writer(&mut bytes, block)
            .map_err(|error| DialogStorageError::EncodeFailed(format!("{error}")))?;
        let hash = blake3::hash(&bytes).as_bytes().to_owned();

        Ok((hash, bytes))
    }

    async fn decode<T>(&self, bytes: &[u8]) -> Result<T, Self::Error>
    where
        T: DeserializeOwned + ConditionalSync,
    {
        serde_ipld_dagcbor::from_slice::<T>(bytes)
            .map_err(|error| DialogStorageError::DecodeFailed(format!("{error}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The room made for a value beforehand is no part of what is stored: an
    /// empty one, one that fits and one that outgrows it are the bytes the
    /// serializer writes into a buffer made from nothing.
    #[dialog_common::test]
    async fn it_encodes_the_same_bytes_whatever_room_it_makes() -> anyhow::Result<()> {
        for length in [0, 1, ENCODED - 3, ENCODED, ENCODED * 9] {
            let value = vec!["a".repeat(length)];
            let (hash, bytes) = CborEncoder.encode(&value).await?;
            assert_eq!(bytes, serde_ipld_dagcbor::to_vec(&value)?, "{length}");
            assert_eq!(hash, *blake3::hash(&bytes).as_bytes());
            assert_eq!(CborEncoder.decode::<Vec<String>>(&bytes).await?, value);
        }
        Ok(())
    }
}
