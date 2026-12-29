//! Answers a remote packed for the wire with HTTP's `Content-Encoding`.
//!
//! A block is named by the hash of its own bytes, so packing it on the way
//! changes no name: it is unpacked here, before anything hashes it.
//!
//! A browser asks for this and unpacks by itself. Elsewhere this module does,
//! for the bodies read whole through [`whole`], and only a read of a block
//! asks for it. The client's own support ([`reqwest`]'s `gzip` feature) is
//! left off: it unpacks every answer, blobs and ranges among them, without
//! a limit, and it is on or off for a whole program, so turning it on here
//! would turn it on for every client of whoever embeds this crate.

use std::io::Read as _;

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use reqwest::Response;
use reqwest::header::CONTENT_ENCODING;

use crate::S3Error;

/// The `Accept-Encoding` of a read of a block.
pub const BLOCK_ENCODING: &str = "gzip";

/// The most bytes an answer may unpack to, 16 MiB: far above any block, and
/// far below what a small answer can be made to unpack to. An answer that
/// is not packed has no such limit, so a remote sends a larger one plain.
pub const UNPACKED_LIMIT: usize = 16 * 1024 * 1024;

/// The whole body of `response`, unpacked where the remote packed it.
pub async fn whole(response: Response) -> Result<Bytes, S3Error> {
    // A browser unpacked it already, and still shows the header.
    let packed = cfg!(not(target_arch = "wasm32"))
        && response
            .headers()
            .get(CONTENT_ENCODING)
            .is_some_and(|said| {
                said.as_bytes()
                    .eq_ignore_ascii_case(BLOCK_ENCODING.as_bytes())
            });
    let body = response.bytes().await?;
    if packed { unpack(&body) } else { Ok(body) }
}

/// The bytes `packed` was made from, unless there are more of them than
/// [`UNPACKED_LIMIT`].
fn unpack(packed: &[u8]) -> Result<Bytes, S3Error> {
    let mut plain = Vec::new();
    MultiGzDecoder::new(packed)
        .take(UNPACKED_LIMIT as u64 + 1)
        .read_to_end(&mut plain)
        .map_err(|error| S3Error::Serialization(format!("a packed answer: {error}")))?;
    if plain.len() > UNPACKED_LIMIT {
        return Err(S3Error::Serialization(format!(
            "a packed answer of {} bytes unpacks to more than {UNPACKED_LIMIT}",
            packed.len()
        )));
    }
    Ok(plain.into())
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    fn pack(plain: &[u8]) -> Vec<u8> {
        let mut packer = GzEncoder::new(Vec::new(), Compression::fast());
        packer.write_all(plain).expect("packs");
        packer.finish().expect("packs")
    }

    #[dialog_common::test]
    fn it_refuses_a_packed_answer_cut_short() {
        let packed = pack(b"a block");
        assert_eq!(unpack(&packed).expect("whole"), &b"a block"[..]);
        for length in [0, 5, packed.len() - 1] {
            assert!(matches!(
                unpack(&packed[..length]),
                Err(S3Error::Serialization(_))
            ));
        }
    }
}
