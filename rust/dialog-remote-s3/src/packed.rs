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
use reqwest::header::{CONTENT_ENCODING, HeaderMap};

use crate::S3Error;

/// The `Accept-Encoding` of a read of a block.
pub const BLOCK_ENCODING: &str = "gzip";

/// Whether this build unpacks answers, and so may ask for packed ones. A
/// browser does both by itself, and still shows the header of an answer it
/// unpacked.
pub const UNPACKS: bool = cfg!(not(target_arch = "wasm32"));

/// The most bytes a packed answer may have, packed and unpacked: 16 MiB, far
/// below what a small answer can be made to unpack to.
///
/// An answer that is not packed has no such limit, so whoever packs has to
/// send a larger block plain, or no native client can read it. Such blocks
/// exist: a space from before large values were blobs holds each as a block,
/// of whatever size.
pub const UNPACKED_LIMIT: usize = 16 * 1024 * 1024;

/// How many times over an answer may be packed: once by who stored it, and
/// once more by what sends it.
const LAYERS: usize = 2;

/// The whole body of `response`, unpacked where its `Content-Encoding` says
/// the remote packed it. An encoding this can't undo is an error.
pub async fn whole(response: Response) -> Result<Bytes, S3Error> {
    if !UNPACKS {
        return Ok(response.bytes().await?);
    }
    let layers = layers(response.headers())?;
    unpack(response.bytes().await?, layers)
}

/// How many times over an answer with `headers` is packed.
fn layers(headers: &HeaderMap) -> Result<usize, S3Error> {
    let mut layers = 0;
    // Several lines of this header mean the same as one line that lists all.
    for line in headers.get_all(CONTENT_ENCODING) {
        for coding in String::from_utf8_lossy(line.as_bytes()).split(',') {
            match coding.trim().to_ascii_lowercase().as_str() {
                // `aws-chunked` is about how the object was uploaded. Some
                // stores keep it with the object.
                "" | "identity" | "aws-chunked" => {}
                "gzip" | "x-gzip" => layers += 1,
                other => {
                    return Err(S3Error::Serialization(format!(
                        "an answer packed as {other:?}, which was not asked for"
                    )));
                }
            }
        }
    }
    if layers > LAYERS {
        return Err(S3Error::Serialization(format!(
            "an answer packed {layers} times over"
        )));
    }
    Ok(layers)
}

/// The bytes `body` was made from by packing them `layers` times, unless
/// there are more of them than [`UNPACKED_LIMIT`].
fn unpack(mut body: Bytes, layers: usize) -> Result<Bytes, S3Error> {
    for _ in 0..layers {
        // An answer of many empty members unpacks to nothing, and is work.
        if body.len() > UNPACKED_LIMIT {
            return Err(S3Error::Serialization(format!(
                "a packed answer of {} bytes, more than {UNPACKED_LIMIT}",
                body.len()
            )));
        }
        let mut plain = Vec::new();
        MultiGzDecoder::new(&body[..])
            .take(UNPACKED_LIMIT as u64 + 1)
            .read_to_end(&mut plain)
            .map_err(|error| S3Error::Serialization(format!("a packed answer: {error}")))?;
        if plain.len() > UNPACKED_LIMIT {
            return Err(S3Error::Serialization(format!(
                "a packed answer of {} bytes unpacks to more than {UNPACKED_LIMIT}",
                body.len()
            )));
        }
        body = plain.into();
    }
    Ok(body)
}

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use flate2::Compression;
    use flate2::write::GzEncoder;
    use reqwest::header::HeaderValue;

    use super::*;

    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

    fn pack(plain: &[u8]) -> Vec<u8> {
        let mut packer = GzEncoder::new(Vec::new(), Compression::fast());
        packer.write_all(plain).expect("packs");
        packer.finish().expect("packs")
    }

    /// What `body` is read as under these lines of `Content-Encoding`.
    fn read(lines: &[&'static str], body: &[u8]) -> Result<Bytes, S3Error> {
        let mut headers = HeaderMap::new();
        for line in lines {
            headers.append(CONTENT_ENCODING, HeaderValue::from_static(line));
        }
        unpack(Bytes::copy_from_slice(body), layers(&headers)?)
    }

    #[dialog_common::test]
    fn it_refuses_a_packed_answer_cut_short() {
        let packed = pack(b"a block");
        assert_eq!(read(&["gzip"], &packed).expect("whole"), &b"a block"[..]);
        for length in [0, 5, packed.len() - 1] {
            assert!(matches!(
                read(&["gzip"], &packed[..length]),
                Err(S3Error::Serialization(_))
            ));
        }
    }

    #[dialog_common::test]
    fn it_unpacks_as_often_as_the_header_says() {
        let plain = b"a block";
        let once = pack(plain);
        let twice = pack(&once);
        let cases: [(&[&'static str], &[u8]); 10] = [
            (&[], plain),
            (&["identity"], plain),
            (&["aws-chunked"], plain),
            (&["gzip"], &once),
            (&["GZIP"], &once),
            (&["x-gzip"], &once),
            (&["aws-chunked,gzip"], &once),
            (&["gzip, gzip"], &twice),
            (&["gzip", "gzip"], &twice),
            (&["aws-chunked", "gzip, x-gzip"], &twice),
        ];
        for (lines, body) in cases {
            let block = read(lines, body).unwrap_or_else(|error| panic!("{lines:?}: {error}"));
            assert_eq!(block, &plain[..], "{lines:?}");
        }
    }

    #[dialog_common::test]
    fn it_names_an_encoding_it_cannot_undo() {
        for (line, named) in [
            ("br", "\"br\""),
            ("gzip, zstd", "\"zstd\""),
            ("gzip, gzip, gzip", "3 times"),
        ] {
            let refused = read(&[line], b"a block");
            assert!(
                matches!(&refused, Err(S3Error::Serialization(why)) if why.contains(named)),
                "{line}: {refused:?}"
            );
        }
    }

    #[dialog_common::test]
    fn it_refuses_a_packed_answer_larger_than_the_limit() {
        let empty = pack(b"");
        let members = empty.repeat(UNPACKED_LIMIT / empty.len() + 1);
        let refused = read(&["gzip"], &members);
        assert!(
            matches!(&refused, Err(S3Error::Serialization(why)) if why.contains("more than")),
            "{refused:?}"
        );
    }
}
