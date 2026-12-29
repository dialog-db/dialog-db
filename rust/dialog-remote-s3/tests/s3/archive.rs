//! Integration tests for archive (content-addressed) operations with S3 backend.

#![cfg(feature = "s3-integration-tests")]

use dialog_common::Blake3Hash;
use dialog_common::Buffer;
use dialog_effects::archive::prelude::*;

use super::environment::Environment;
use dialog_effects::MethodExt as _;
#[cfg(not(target_arch = "wasm32"))]
use dialog_remote_s3::{BLOCK_ENCODING, S3Request};
#[cfg(not(target_arch = "wasm32"))]
use flate2::{Compression, write::GzEncoder};
#[cfg(not(target_arch = "wasm32"))]
use std::io::Write as _;

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[dialog_common::test]
async fn it_returns_none_for_missing_content() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog = &Environment::unique("get-missing");

    let digest = Blake3Hash::hash(b"nonexistent content");

    let result = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    assert!(result.is_none());
    Ok(())
}

#[dialog_common::test]
async fn it_puts_and_gets_content() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog = &Environment::unique("put-get");
    let content = b"hello world".to_vec();
    let digest = Blake3Hash::hash(&content);

    env.subject()
        .writer()
        .archive()
        .catalog(catalog)
        .put(Buffer::from(content.clone()))
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    let retrieved = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    assert_eq!(retrieved, Some(content));
    Ok(())
}

#[dialog_common::test]
async fn it_handles_binary_content() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog = &Environment::unique("binary");
    let content: Vec<u8> = (0..=255).collect();
    let digest = Blake3Hash::hash(&content);

    env.subject()
        .writer()
        .archive()
        .catalog(catalog)
        .put(Buffer::from(content.clone()))
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    let retrieved = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    assert_eq!(retrieved, Some(content));
    Ok(())
}

#[dialog_common::test]
async fn it_isolates_catalogs() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog_a = &Environment::unique("catalog-a");
    let catalog_b = &Environment::unique("catalog-b");
    let content = b"isolated content".to_vec();
    let digest = Blake3Hash::hash(&content);

    // Put in catalog A
    env.subject()
        .writer()
        .archive()
        .catalog(catalog_a)
        .put(Buffer::from(content.clone()))
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    // Should exist in catalog A
    let result_a = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog_a)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;
    assert_eq!(result_a, Some(content));

    // Should not exist in catalog B
    let result_b = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog_b)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;
    assert!(result_b.is_none());

    Ok(())
}

#[dialog_common::test]
async fn it_handles_large_content() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog = &Environment::unique("large");
    let content: Vec<u8> = (0..100_000).map(|i| (i % 256) as u8).collect();
    let digest = Blake3Hash::hash(&content);

    env.subject()
        .writer()
        .archive()
        .catalog(catalog)
        .put(Buffer::from(content.clone()))
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    let retrieved = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog)
        .get(digest.clone())
        .fork(&env.address)
        .perform(&env.network)
        .await?;

    assert_eq!(retrieved, Some(content));
    Ok(())
}

/// A block stored gzipped, under the digest of its plain bytes, reads as the
/// block. No release writes one yet. A bucket that packed it a second time, or
/// left out its `Content-Encoding`, would fail here.
///
/// Native only, because a page may send only the headers the bucket's CORS
/// rules name, and this one writes `Content-Encoding`. In a browser the
/// browser unpacks the answer itself, which `it_reads_a_block_sent_packed`
/// covers.
#[cfg(not(target_arch = "wasm32"))]
#[dialog_common::test]
async fn it_reads_a_block_stored_packed() -> anyhow::Result<()> {
    let env = Environment::open();
    let catalog = &Environment::unique("packed");
    let content = b"a block that repeats itself, ".repeat(400);
    let digest = Blake3Hash::hash(&content);

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&content)?;
    let packed = encoder.finish()?;

    let block = env
        .subject()
        .reader()
        .archive()
        .catalog(catalog)
        .get(digest.clone());
    let mut request = S3Request::from(
        &env.subject()
            .writer()
            .archive()
            .catalog(catalog)
            .put(Buffer::from(packed.clone())),
    );
    request.path = S3Request::from(&block).path;

    let mut permit = env.credential.authorize(&request, &env.address).await?;
    permit
        .headers
        .push(("content-encoding".into(), BLOCK_ENCODING.into()));
    let stored = permit.upload(packed).await?;
    assert!(stored.status().is_success(), "{}", stored.text().await?);

    let retrieved = block.fork(&env.address).perform(&env.network).await?;
    assert_eq!(retrieved, Some(content));
    Ok(())
}
