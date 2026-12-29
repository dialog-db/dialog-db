//! Integration tests using provisioned S3 and UCAN test servers.
//!
//! These tests require `--features integration-tests` and spin up real
//! local S3 (and UCAN access) servers via `#[dialog_common::test]`.

#[cfg(target_arch = "wasm32")]
wasm_bindgen_test::wasm_bindgen_test_configure!(run_in_dedicated_worker);
#[cfg(not(feature = "web-integration-tests"))]
use dialog_corpus::tree::CorpusNode;
#[cfg(not(feature = "web-integration-tests"))]
use dialog_effects::archive::Load as ArchiveLoad;
#[cfg(not(feature = "web-integration-tests"))]
use dialog_effects::blob::Load as BlobLoad;
use dialog_effects::storage::Location;
#[cfg(not(feature = "web-integration-tests"))]
use dialog_search_tree::nodes;

use dialog_effects::MethodExt as _;
use dialog_effects::archive::prelude::ArchiveExt as _;
use dialog_effects::blob::prelude::{ArchiveBlobExt as _, ReadBlobExt as _};
use std::collections::HashSet;
use std::ops::Range;

use crate::contact;
use crate::helpers::{Counting, connect};
use crate::schema::DidExt as _;
use crate::{
    Blob, Branch, Index, Item, Repository, RepositoryExt as _, Revision, SiteAddress,
    SnapshotError, peer_did,
};
use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_common::Blake3Hash as NodeHash;
use dialog_common::Buffer;
use dialog_corpus::Asset;
use dialog_corpus::Entity;
#[cfg(not(feature = "web-integration-tests"))]
use dialog_corpus::{Changes, Update as _};
use dialog_corpus::{
    Datum, ENTITY_KEY_TAG, Fact, HISTORY_KEY_TAG, Instruction, Key, Selector, State, Value,
};
use dialog_credentials::SignerCredential;
use dialog_effects::blob::BlobError;
use dialog_effects::peer::prelude::*;
use dialog_peer::helpers::{
    Seed, open_peer, open_peer_as, test_grant, test_session_with_peer, test_state, test_storage,
    unique_name,
};
// The first-contact rig builds its sites on temp storage; native-only
// like every test that does.
#[cfg(not(feature = "web-integration-tests"))]
use dialog_storage::NativeTempSpace;
// The aborted-push rig and its closure audit are native-only, like the
// tests that use them.
#[cfg(not(feature = "web-integration-tests"))]
use crate::{CommitError, ConnectedReplica, RemoteSite};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_capability::{Fork, Provider};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_corpus::{ShipmentRef, shipment_ref};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_effects::archive::prelude::{CatalogExt as _, GetBlockExt as _};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_effects::{
    Rejection,
    blob::{BlobWriter, Import as BlobImportEffect},
};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_peer::helpers::test_owned;
use dialog_peer::{Peer, PeerSpace};
use dialog_remote_s3::helpers::S3Address;
use dialog_remote_s3::{Address as S3SiteAddress, S3Credential};
#[cfg(not(feature = "web-integration-tests"))]
use dialog_search_tree::Manifest;
#[cfg(not(feature = "web-integration-tests"))]
use dialog_search_tree::NoveltyOp;
use dialog_search_tree::{NodeBody, Traversable as _, Visit, into_owned};
use dialog_storage::provider::storage::{Storage, VolatileSpace};
use futures_util::{StreamExt, stream};

fn s3_site_address(s3: &S3Address) -> S3SiteAddress {
    S3SiteAddress::builder(&s3.endpoint)
        .region("us-east-1")
        .bucket(&s3.bucket)
        .build()
        .unwrap()
}

async fn setup_repo_with_s3_remote(
    operator: &Peer<VolatileSpace, dialog_peer::Session>,
    profile: &Peer<VolatileSpace>,
    s3: &S3Address,
    name: &str,
) -> Result<(Repository<SignerCredential>, Branch)> {
    let repo = profile
        .space(unique_name(name))
        .create()
        .perform(operator)
        .await?;
    let branch = track_s3_remote(operator, profile, s3, &repo).await?;
    Ok((repo, branch))
}

/// The branch `main` of `repo`, tracking its remote on `s3`.
async fn track_s3_remote(
    operator: &Peer<VolatileSpace, dialog_peer::Session>,
    profile: &Peer<VolatileSpace>,
    s3: &S3Address,
    repo: &Repository<SignerCredential>,
) -> Result<Branch> {
    let site_address = s3_site_address(s3);

    // The peer keeps the S3 credential; its session syncs with it through
    // the peer, which opens it.
    let authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
    profile
        .secrets()
        .site(&site_address)
        .save(authorization)
        .perform(profile)
        .await?;

    let origin = connect("origin", site_address, repo.did(), operator).await?;

    let branch = repo.branch("main").open().perform(operator).await?;
    let remote_branch = origin.branch("main").open().perform(operator).await?;
    branch.set_upstream(remote_branch).perform(operator).await?;

    Ok(branch)
}

#[dialog_common::test]
async fn it_pushes_to_s3_remote(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repo, branch) = setup_repo_with_s3_remote(&operator, &profile, &s3, "push").await?;

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:1".parse()?,
        is: Value::String("Alice".into()),
    };
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    let result = branch.push().perform(&operator).await?;
    assert!(result.is_some(), "push should succeed");

    Ok(())
}

#[dialog_common::test]
async fn it_fetches_from_s3_remote(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repo, branch) = setup_repo_with_s3_remote(&operator, &profile, &s3, "fetch").await?;

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:1".parse()?,
        is: Value::String("Alice".into()),
    };
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    branch.push().perform(&operator).await?;

    let fetched = branch
        .fetch()
        .perform(&operator)
        .await?
        .into_iter()
        .next()
        .and_then(|fetched| fetched.revision);
    assert!(fetched.is_some(), "fetch should find remote state");

    Ok(())
}

#[dialog_common::test]
async fn it_push_and_pull_roundtrip(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repo, branch) = setup_repo_with_s3_remote(&operator, &profile, &s3, "roundtrip").await?;

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:1".parse()?,
        is: Value::String("Alice".into()),
    };
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    branch.push().perform(&operator).await?;

    assert!(
        !branch.pushes().is_empty(),
        "should have upstream after push"
    );

    Ok(())
}

/// A peer reached at two addresses, the first of which nothing listens
/// on: the push, and the fetch after it, go through the second.
#[dialog_common::test]
async fn it_fails_over_to_an_address_that_answers(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = profile
        .space(unique_name("failover"))
        .create()
        .perform(&operator)
        .await?;

    let live = s3_site_address(&s3);
    // Nothing listens on port 1 of the loopback, so connecting is refused.
    let dead = S3SiteAddress::builder("http://127.0.0.1:1")
        .region("us-east-1")
        .bucket(&s3.bucket)
        .build()?;
    // Both have credentials, so what fails at the dead address is the
    // connection, not authorization (which would be an answer).
    for site in [&live, &dead] {
        profile
            .secrets()
            .site(site)
            .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
            .perform(&profile)
            .await?;
    }

    let peer = peer_did(&SiteAddress::from(live.clone()))?;
    contact(&peer)
        .add_address(dead.clone())
        .name("origin")
        .perform(&operator)
        .await?;
    contact(&peer).add_address(live).perform(&operator).await?;
    let origin = contact("origin")
        .connect()
        .repository(repo.did())
        .open()
        .perform(&operator)
        .await?;
    assert_eq!(
        origin.addresses()[0],
        SiteAddress::from(dead),
        "the dead address must come first for this test to exercise failover"
    );

    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:1".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    let pushed = branch.push().perform(&operator).await?;
    assert!(pushed.is_some(), "push should reach the live address");

    // The host's connection learned which address answered, so the next
    // sync with the peer starts there.
    let connection = crate::host(&operator)
        .await?
        .reader()
        .peers()
        .connect(peer.this())
        .perform(&operator)
        .await?;
    assert_eq!(connection.answered(), 1, "the live address answered");

    let fetched = branch
        .fetch()
        .perform(&operator)
        .await?
        .into_iter()
        .next()
        .and_then(|fetched| fetched.revision);
    assert_eq!(fetched, branch.revision());

    Ok(())
}

/// The push ships what its nodes reference (blob bytes and spilled value
/// blocks) BEFORE the nodes, and those shipments must overlap: a push of
/// a few dozen large values that awaits each shipment in turn costs one
/// round trip per value, which on the sign-in path measured as the
/// single largest cost (28 spilled blocks at 4.2 s each over a throttled
/// link, strictly one after another, while the node upload right after
/// them fanned out six wide).
///
/// The measurement is the longest run of remote forks with nothing else
/// in flight, on the same `Counting` gauge the login-path tests use. A
/// serial shipment loop measures one solo fork per shipped block, so
/// with 24 spilled values and 4 blobs the run is at least 28; overlapped
/// shipments leave only the push's inherent head (the upstream resolve
/// and the differential's first reads).
// Native only: built on `Storage::temp()` so the real filesystem backend
// is exercised, not the in-memory one. See the note on
// `it_ships_blobs_on_push_and_hydrates_on_read` for why the gate is on
// the feature rather than the target.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_ships_blobs_and_spilled_values_concurrently_on_push(s3: S3Address) -> Result<()> {
    use crate::helpers::Counting;

    let storage = test_owned(Storage::temp()).await;
    let profile = open_peer(
        storage.clone(),
        Location::profile(unique_name("ship-overlap")),
    )
    .await?;
    let operator = profile
        .session(b"test")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    let repo = profile
        .space(unique_name("ship-overlap"))
        .create()
        .perform(&operator)
        .await?;
    let site = s3_site_address(&s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let origin = connect("origin", site, repo.did(), &operator).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // Distinct values past the inline threshold: each spills to its own
    // block, so the push has SPILLED distinct blocks to ship.
    const SPILLED: usize = 24;
    const BLOBS: usize = 4;
    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let facts: Vec<_> = (0..SPILLED)
        .map(|i| {
            Instruction::Assert(
                Fact {
                    the: "doc/body".parse().expect("valid attribute"),
                    of: format!("doc:{i}").parse().expect("valid entity"),
                    is: Value::String(format!("{i:04}{}", "x".repeat(inline_n))),
                },
                dialog_corpus::Cardinality::Many,
            )
        })
        .collect();
    branch
        .commit(stream::iter(facts))
        .perform(&operator)
        .await?;
    for i in 0..BLOBS {
        let payload: Vec<u8> = (0..20_000u32)
            .map(|j| ((j + i as u32) % 199) as u8)
            .collect();
        let chunks: Vec<Result<Vec<u8>, BlobError>> =
            payload.chunks(8192).map(|c| Ok(c.to_vec())).collect();
        Blob::import(stream::iter(chunks))
            .write((&branch).into())
            .perform(&operator)
            .await?;
    }

    let env = Counting::new(operator.clone());
    assert!(branch.push().perform(&env).await?.is_some());

    let forks = env.count("fork::Fork");
    let peak = env.peak_forks_in_flight();
    let serial_run = env.longest_serial_fetch_run();
    println!(
        "SHIP forks={forks} peak={peak} serial_run={serial_run} effects={:?}",
        env.longest_serial_fetch_run_effects()
    );
    assert!(
        forks as usize >= SPILLED + BLOBS,
        "every spilled value and blob must cross the wire (forks={forks})"
    );
    // A serial shipment loop measures SPILLED + BLOBS solo forks in a row.
    // The push's inherent head is a handful (the upstream resolve and
    // the first dependent reads); 8 leaves room for the gauge's load
    // sensitivity (see the login-path tests) while staying well under 28.
    assert!(
        serial_run < 8,
        "the push shipped {forks} blocks and {serial_run} of them crossed one at a time \
         with nothing else in flight (peak {peak}): the shipment loop is serial again"
    );
    Ok(())
}

/// Push ships newly-referenced blob bytes to the remote before publishing, so a
/// second site sharing the remote can pull the revision and read a blob it never
/// wrote — exercising the push blob-upload hook and Task 4's remote-hydration
/// path end to end.
///
/// Both sites run over their own temp-dir native space (`Storage::temp()`): the
/// volatile space used elsewhere has no blob provider, and the two sites need
/// independent local blob stores so site B's read is a genuine local miss.
// Native only: this test builds its sites on `Storage::temp()`, which is
// `cfg(not(target_arch = "wasm32"))` because it needs a real temp
// directory. The wasm equivalent is OPFS-backed and not interchangeable.
//
// Gated on the feature rather than the target: under
// `web-integration-tests` the macro emits a *native* wrapper that shells
// out to a wasm subprocess, so a target gate keeps the wrapper while
// removing the test it launches, and the wrapper then fails finding
// nothing to run.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_ships_blobs_on_push_and_hydrates_on_read(s3: S3Address) -> Result<()> {
    // --- Site A: write a blob, reference it, push. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("blob-ship-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;

    let repo_a = profile_a
        .space(unique_name("blob-ship"))
        .create()
        .perform(&operator_a)
        .await?;

    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;

    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let payload: Vec<u8> = (0..50_000u32).map(|i| (i % 199) as u8).collect();
    let chunks: Vec<Result<Vec<u8>, BlobError>> =
        payload.chunks(8192).map(|c| Ok(c.to_vec())).collect();
    let blob = Blob::import(stream::iter(chunks))
        .write((&branch_a).into())
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B: same remote subject, separate local store; pull then read. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("blob-ship-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;

    let repo_b = profile_b
        .space(unique_name("blob-ship-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;

    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;

    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    assert_eq!(
        Blob::from(blob.clone())
            .size((&branch_b).into())
            .perform(&operator_b)
            .await?,
        Some(payload.len() as u64)
    );

    let mut reader = Blob::from(blob)
        .read((&branch_b).into())
        .perform(&operator_b)
        .await?;
    let mut out = Vec::new();
    while let Some(chunk) = reader.next().await? {
        out.extend(chunk);
    }
    assert_eq!(out, payload);

    Ok(())
}

/// An imported asset replicates through its fact: push ships the bytes with
/// the revision that records the asset, and a replica that pulls reads the
/// fact pointing at the asset and hydrates the bytes through its entity.
// Native only, feature-gated: same reasoning as
// `it_ships_blobs_on_push_and_hydrates_on_read` above.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_ships_an_imported_asset_on_push_and_hydrates_on_read(s3: S3Address) -> Result<()> {
    // Site A: import content and point a fact at it in one transaction, push.
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("asset-ship-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;
    let repo_a = profile_a
        .space(unique_name("asset-ship"))
        .create()
        .perform(&operator_a)
        .await?;
    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;
    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let payload: Vec<u8> = (0..30_000u32).map(|i| (i % 211) as u8).collect();
    let chunks: Vec<Result<Vec<u8>, BlobError>> =
        payload.chunks(4096).map(|c| Ok(c.to_vec())).collect();
    let asset = branch_a
        .asset(stream::iter(chunks))
        .import()
        .perform(&operator_a)
        .await?;
    let content = asset.entity()?;
    let attachment = "doc/attachment".parse()?;
    let document: Entity = "doc:1".parse()?;
    let mut facts = Changes::new();
    facts.associate(
        attachment,
        document.clone(),
        Value::Entity(content.clone()),
        dialog_corpus::Cardinality::One,
    );
    branch_a
        .transaction()
        .assert(asset.clone())
        .assert(facts)
        .commit()
        .publish()
        .perform(&operator_a)
        .await?;
    // Bytes imported but never recorded: they stay on this replica.
    let unrecorded = branch_a
        .asset(stream::iter(vec![Ok(b"never recorded".to_vec())]))
        .import()
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // Site B: same remote subject, its own store. Pull, read the fact, and
    // hydrate the content through the entity it names.
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("asset-ship-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("asset-ship-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    let facts: Vec<_> = branch_b
        .claims()
        .select(Selector::new().of(document))
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(facts.len(), 1);
    let Value::Entity(named) = &facts[0].is else {
        panic!("the attachment fact names an entity: {:?}", facts[0].is);
    };
    assert_eq!(named, &content);

    // Before hydrating anything: the pulled asset is reachable by reference,
    // so re-asserting it with a fact pointing at it commits, while a
    // misstated size and bytes this line never recorded are refused.
    let mut pointer = Changes::new();
    pointer.associate(
        "doc/cover".parse()?,
        "doc:2".parse::<Entity>()?,
        Value::Entity(content.clone()),
        dialog_corpus::Cardinality::One,
    );
    branch_b
        .transaction()
        .assert(Asset::stored(*asset.hash(), asset.size()))
        .assert(pointer)
        .commit()
        .publish()
        .perform(&operator_b)
        .await?;
    let head = branch_b.revision();
    let misstated = branch_b
        .transaction()
        .assert(Asset::stored(*asset.hash(), asset.size() + 1))
        .commit()
        .publish()
        .perform(&operator_b)
        .await;
    assert!(
        matches!(
            misstated,
            Err(CommitError::Blob(BlobError::SizeMismatch { expected, held, .. }))
                if expected == asset.size() + 1 && held == asset.size()
        ),
        "a misstated size is refused: {misstated:?}"
    );
    assert_eq!(branch_b.revision(), head, "the head does not move");
    let never_recorded = branch_b
        .transaction()
        .assert(unrecorded)
        .commit()
        .publish()
        .perform(&operator_b)
        .await;
    assert!(
        matches!(
            never_recorded,
            Err(CommitError::Blob(BlobError::NotFound(_)))
        ),
        "bytes this line never recorded are unreachable: {never_recorded:?}"
    );

    let mut reader = Blob::from(named.clone())
        .read((&branch_b).into())
        .perform(&operator_b)
        .await?;
    let mut out = Vec::new();
    while let Some(chunk) = reader.next().await? {
        out.extend(chunk);
    }
    assert_eq!(out, payload);
    Ok(())
}

/// Retracting an asset drops only the asset's own reference to its bytes.
/// When a fact still holds the same bytes as a spilled value, push ships
/// them as that spill, and a replica with its own store reads the value
/// back in full while no longer recording the asset.
// Native only, feature-gated: same reasoning as
// `it_ships_blobs_on_push_and_hydrates_on_read` above.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_ships_a_spill_of_a_retracted_assets_bytes(s3: S3Address) -> Result<()> {
    // Site A: assert an asset and a fact whose value is the same bytes, large
    // enough to spill; retract the asset in a later transaction; push once.
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("asset-spill-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;
    let repo_a = profile_a
        .space(unique_name("asset-spill"))
        .create()
        .perform(&operator_a)
        .await?;
    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;
    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let inline_n = Manifest::default().inline_n as usize;
    let payload: Vec<u8> = (0..(inline_n * 3) as u32)
        .map(|i| (i % 197) as u8)
        .collect();
    let asset = Asset::from(payload.clone());
    let body = "doc/body".parse()?;
    let document: Entity = "doc:spilled".parse()?;
    let mut spilled = Changes::new();
    spilled.associate(
        body,
        document.clone(),
        Value::Bytes(payload.clone()),
        dialog_corpus::Cardinality::One,
    );

    branch_a
        .transaction()
        .assert(asset.clone())
        .assert(spilled)
        .commit()
        .publish()
        .perform(&operator_a)
        .await?;
    branch_a
        .transaction()
        .retract(asset.clone())
        .commit()
        .publish()
        .perform(&operator_a)
        .await?;
    assert_eq!(
        Blob::from(asset.entity()?)
            .size((&branch_a).into())
            .perform(&operator_a)
            .await?,
        None,
        "the asset is retracted before the push"
    );
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // Site B: same remote subject, its own empty store.
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("asset-spill-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("asset-spill-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    let facts: Vec<_> = branch_b
        .claims()
        .select(Selector::new().of(document))
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(facts.len(), 1);
    assert_eq!(
        facts[0].is,
        Value::Bytes(payload),
        "the spilled value reads back in full on a replica with its own store"
    );
    assert_eq!(
        Blob::from(asset.entity()?)
            .size((&branch_b).into())
            .perform(&operator_b)
            .await?,
        None,
        "the replica does not record the retracted asset"
    );
    Ok(())
}

/// A blob retraction replicates on pull: the tombstoned index entry travels
/// with the tree nodes, so a replica that pulls it stops referencing the
/// blob (`size` answers `None`) and a replica that never hydrated the bytes
/// can no longer fetch them from the remote. Bytes already held locally are
/// untouched: retraction removes the reference, not the content, so a
/// replica that hydrated before the retraction still reads its local copy.
// Native only, feature-gated: same reasoning as
// `it_ships_blobs_on_push_and_hydrates_on_read` above.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_replicates_a_blob_retraction_on_pull(s3: S3Address) -> Result<()> {
    // --- Site A: write a blob, push. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("blob-retract-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;

    let repo_a = profile_a
        .space(unique_name("blob-retract"))
        .create()
        .perform(&operator_a)
        .await?;

    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;

    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let payload: Vec<u8> = (0..50_000u32).map(|i| (i % 199) as u8).collect();
    let chunks: Vec<Result<Vec<u8>, BlobError>> =
        payload.chunks(8192).map(|c| Ok(c.to_vec())).collect();
    let blob = Blob::import(stream::iter(chunks))
        .write((&branch_a).into())
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B: pull and hydrate the bytes while still referenced. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("blob-retract-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("blob-retract-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;
    let mut reader = Blob::from(blob.clone())
        .read((&branch_b).into())
        .perform(&operator_b)
        .await?;
    let mut out = Vec::new();
    while let Some(chunk) = reader.next().await? {
        out.extend(chunk);
    }
    assert_eq!(out, payload, "site B hydrates the bytes before retraction");

    // --- Site A retracts the blob and pushes the retraction. ---
    Blob::from(blob.clone())
        .retract((&branch_a).into())
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B pulls the retraction: the reference is gone, the hydrated
    // bytes are not. ---
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;
    assert_eq!(
        Blob::from(blob.clone())
            .size((&branch_b).into())
            .perform(&operator_b)
            .await?,
        None,
        "a pulled retraction removes the index reference"
    );
    let mut reader = Blob::from(blob.clone())
        .read((&branch_b).into())
        .perform(&operator_b)
        .await?;
    let mut out = Vec::new();
    while let Some(chunk) = reader.next().await? {
        out.extend(chunk);
    }
    assert_eq!(
        out, payload,
        "locally hydrated bytes survive the retraction"
    );

    // --- Site C: fresh replica, pulls after the retraction; it can neither
    // see the reference nor hydrate the bytes. ---
    let storage_c = test_owned(Storage::temp()).await;
    let profile_c = open_peer(
        storage_c.clone(),
        Location::profile(unique_name("blob-retract-c")),
    )
    .await?;
    let operator_c = profile_c
        .session(b"test")
        .space(profile_c.state())
        .allow(Subject::any())
        .await?;
    let repo_c = profile_c
        .space(unique_name("blob-retract-c-repo"))
        .open()
        .perform(&operator_c)
        .await?;
    let site_c = s3_site_address(&s3);
    profile_c
        .secrets()
        .site(&site_c)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_c)
        .await?;
    let origin_c = connect("origin", site_c, repo_a.did(), &operator_c).await?;
    let branch_c = repo_c.branch("main").open().perform(&operator_c).await?;
    let remote_branch_c = origin_c.branch("main").open().perform(&operator_c).await?;
    branch_c
        .set_upstream(remote_branch_c)
        .perform(&operator_c)
        .await?;

    branch_c
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_c)
        .await?;
    assert_eq!(
        Blob::from(blob.clone())
            .size((&branch_c).into())
            .perform(&operator_c)
            .await?,
        None,
        "a fresh replica pulls no reference to the retracted blob"
    );
    let refused = Blob::from(blob)
        .read((&branch_c).into())
        .perform(&operator_c)
        .await;
    assert!(
        matches!(
            refused,
            Err(crate::CommitError::Blob(BlobError::NotFound(_)))
        ),
        "an unreferenced blob cannot hydrate: {:?}",
        refused.as_ref().err()
    );

    Ok(())
}

/// A retained delegation replicates like any data: site A retains a chain
/// (facts + envelope blob in one commit) and pushes; site B pulls, finds the
/// delegation by an ordinary value-bound query on `dialog.ucan/audience` (the
/// shape a prover uses), and reads the envelope back byte-identical through
/// blob hydration. A retraction then replicates the same way: after B pulls
/// it, the facts and the blob reference are gone.
// Native only, feature-gated: same reasoning as
// `it_ships_blobs_on_push_and_hydrates_on_read` above.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_replicates_retained_delegations(s3: S3Address) -> Result<()> {
    use crate::DELEGATION_AUDIENCE;
    use dialog_capability::access::{Certificate as _, Delegation as _};
    use dialog_credentials::Ed25519Signer;

    // --- Site A: retain a delegation, push. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("delegation-ship-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;
    let repo_a = profile_a
        .space(unique_name("delegation-ship"))
        .create()
        .perform(&operator_a)
        .await?;
    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;
    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let space = Ed25519Signer::generate().await?;
    let holder = Ed25519Signer::generate().await?;
    let delegation = dialog_ucan_core::DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(space.clone()))
        .audience(&holder)
        .subject(dialog_ucan_core::subject::Subject::Specific(
            dialog_varsig::Principal::did(&space),
        ))
        .command(vec!["storage".to_string()])
        .try_build()
        .await?;
    let chain =
        dialog_ucan::UcanDelegation::new(dialog_ucan_core::DelegationChain::new(delegation));
    let certificate = chain.certificates().pop().unwrap();
    let envelope = certificate.encode().unwrap();

    let entities = branch_a
        .delegations()
        .retain(chain.clone())
        .perform(&operator_a)
        .await?;
    assert_eq!(entities.len(), 1);
    let entity = entities[0].clone();
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B: pull, query by audience, read the envelope. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("delegation-ship-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("delegation-ship-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    // Value-bound query on the audience: the shape a prover's candidate
    // lookup takes, over facts site B never wrote.
    let holder_did = dialog_varsig::Principal::did(&holder).to_string();
    let found: Vec<_> = branch_b
        .claims()
        .select(
            Selector::new()
                .the(DELEGATION_AUDIENCE.parse()?)
                .is(Value::String(holder_did.clone())),
        )
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(found.len(), 1, "site B finds the delegation by audience");
    assert_eq!(found[0].of, entity);

    // The envelope hydrates from the remote and reads back byte-identical.
    let mut reader = Blob::from(entity.clone())
        .read((&branch_b).into())
        .perform(&operator_b)
        .await?;
    let mut bytes = Vec::new();
    while let Some(chunk) = reader.next().await? {
        bytes.extend(chunk);
    }
    assert_eq!(bytes, envelope, "the envelope replicates byte-identical");

    // --- Site A retracts and pushes; B pulls the retraction. ---
    branch_a
        .delegations()
        .retract(chain)
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    let after: Vec<_> = branch_b
        .claims()
        .select(
            Selector::new()
                .the(DELEGATION_AUDIENCE.parse()?)
                .is(Value::String(holder_did)),
        )
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert!(after.is_empty(), "a pulled retraction removes the facts");
    assert_eq!(
        Blob::from(entity)
            .size((&branch_b).into())
            .perform(&operator_b)
            .await?,
        None,
        "a pulled retraction removes the blob reference"
    );

    Ok(())
}

/// Push ships a spilling scalar value's bytes to the remote before publishing.
///
/// A value larger than the tree's inline threshold does not travel in the key
/// or the fact payload; its bytes are a blob in the archive, keyed by the
/// value's 32-byte reference. The push spilled-ref differential must surface
/// that blob so it lands on the remote alongside the tree nodes.
///
/// Proven two ways: (1) the bytes are directly readable from the remote blob
/// store under its value reference, byte-equal to the value's bytes; and (2) a second
/// site with an entirely separate local store pulls the revision and selects
/// the fact back, reconstructing the exact `Value` it never wrote locally —
/// only possible if the spilled block reached the remote. A same-store local
/// select on site A confirms the round-trip end too.
// Native only: this test builds its sites on `Storage::temp()`, which is
// `cfg(not(target_arch = "wasm32"))` because it needs a real temp
// directory. The wasm equivalent is OPFS-backed and not interchangeable.
//
// Gated on the feature rather than the target: under
// `web-integration-tests` the macro emits a *native* wrapper that shells
// out to a wasm subprocess, so a target gate keeps the wrapper while
// removing the test it launches, and the wrapper then fails finding
// nothing to run.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_ships_spilled_values_on_push_and_hydrates_on_read(s3: S3Address) -> Result<()> {
    // A value comfortably larger than the inline threshold, so its key spills to
    // a 32-byte reference and its bytes become a separate archive block.
    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let big = "x".repeat(inline_n + 1);
    let value = Value::String(big.clone());
    let reference = value.to_reference();

    // --- Site A: commit a spilling fact, push. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("spill-ship-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;

    let repo_a = profile_a
        .space(unique_name("spill-ship"))
        .create()
        .perform(&operator_a)
        .await?;

    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;

    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    let fact = Fact {
        the: "doc/body".parse()?,
        of: "doc:1".parse()?,
        is: value.clone(),
    };
    branch_a
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_a)
        .await?;

    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // A same-store local select reconstructs the spilled value.
    let local: Vec<_> = branch_a
        .claims()
        .select(Selector::new().the("doc/body".parse()?))
        .to_owned()
        .perform(&operator_a)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(local.len(), 1, "site A should read its own spilled fact");
    assert_eq!(local[0].is, value, "local select reconstructs the value");

    // The spilled value itself is in the REMOTE blob store, byte-equal to the
    // value's bytes, under the value's 32-byte reference, and not beside the
    // tree nodes in its block catalog.
    let mut reader = Subject::from(origin_a.did())
        .reader()
        .archive()
        .blob()
        .read(NodeHash::from(reference))
        .perform(&origin_a.connection(&operator_a))
        .await?;
    let mut remote_bytes = Vec::new();
    while let Some(chunk) = reader.next().await? {
        remote_bytes.extend(chunk);
    }
    assert_eq!(
        remote_bytes,
        value.to_bytes(),
        "the spilled value must be in the remote blob store after push"
    );
    let remote_block = origin_a
        .archive()
        .index()
        .get(reference)
        .perform(&operator_a)
        .await?;
    assert_eq!(
        remote_block, None,
        "a spilled value is not shipped as a block"
    );

    // --- Site B: same remote subject, separate local store; pull then select. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("spill-ship-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;

    let repo_b = profile_b
        .space(unique_name("spill-ship-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;

    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;

    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    // Site B never wrote the value locally; reconstructing it from its own store
    // proves the spilled block was shipped to the remote and hydrated on pull.
    let remote_side: Vec<_> = branch_b
        .claims()
        .select(Selector::new().the("doc/body".parse()?))
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(remote_side.len(), 1, "site B should read the pulled fact");
    assert_eq!(
        remote_side[0].is, value,
        "site B reconstructs the spilled value from the remote-shipped block"
    );

    Ok(())
}

/// A replica that pulled a spilled fact (pull ships tree nodes, never value
/// blocks) can retract it and push WITHOUT ever having read the value: a
/// retraction writes tombstones at the spilled keys, and tombstones must not
/// demand the value block from the local archive — requiring it would wedge
/// this replica's push forever, since nothing ever writes the block locally.
// Native only: this test builds its sites on `Storage::temp()`, which is
// `cfg(not(target_arch = "wasm32"))` because it needs a real temp
// directory. The wasm equivalent is OPFS-backed and not interchangeable.
//
// Gated on the feature rather than the target: under
// `web-integration-tests` the macro emits a *native* wrapper that shells
// out to a wasm subprocess, so a target gate keeps the wrapper while
// removing the test it launches, and the wrapper then fails finding
// nothing to run.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_pushes_a_retraction_of_a_pulled_spilled_fact(s3: S3Address) -> Result<()> {
    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let fact = Fact {
        the: "doc/body".parse()?,
        of: "doc:1".parse()?,
        is: Value::String("x".repeat(inline_n + 1)),
    };

    // --- Site A: commit the spilling fact, push. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("spill-retract-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;
    let repo_a = profile_a
        .space(unique_name("spill-retract"))
        .create()
        .perform(&operator_a)
        .await?;
    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;
    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;
    branch_a
        .commit(stream::iter(vec![Instruction::Assert(
            fact.clone(),
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B: separate local store; pull, retract WITHOUT selecting, push. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("spill-retract-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("spill-retract-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    // The retraction is constructed from application state; site B never
    // selected the fact, so its local archive has no spilled block.
    branch_b
        .commit(stream::iter(vec![Instruction::Retract(fact.clone())]))
        .perform(&operator_b)
        .await?;
    assert!(
        branch_b.push().perform(&operator_b).await?.is_some(),
        "a tombstone push must not demand the spilled block locally"
    );

    // --- Site A observes the retraction. ---
    branch_a
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_a)
        .await?;
    let remaining: Vec<_> = branch_a
        .claims()
        .select(Selector::new().the("doc/body".parse()?))
        .to_owned()
        .perform(&operator_a)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        remaining.is_empty(),
        "the retraction round-trips: {remaining:?}"
    );

    Ok(())
}

/// A subscription's change poll can see a spilled fact that arrived via pull:
/// pull replicates tree nodes but never value blocks, so the poll's spilled
/// fetch must fall back to the branch's remote exactly as a select does.
// Native only: this test builds its sites on `Storage::temp()`, which is
// `cfg(not(target_arch = "wasm32"))` because it needs a real temp
// directory. The wasm equivalent is OPFS-backed and not interchangeable.
//
// Gated on the feature rather than the target: under
// `web-integration-tests` the macro emits a *native* wrapper that shells
// out to a wasm subprocess, so a target gate keeps the wrapper while
// removing the test it launches, and the wrapper then fails finding
// nothing to run.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_polls_subscriptions_over_pulled_spilled_facts(s3: S3Address) -> Result<()> {
    use dialog_query::attribute::Relation;
    use dialog_query::{AttributeQuery, Term, the};

    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let body = "b".repeat(inline_n + 1);

    // --- Site A: repo + remote. ---
    let storage_a = test_owned(Storage::temp()).await;
    let profile_a = open_peer(
        storage_a.clone(),
        Location::profile(unique_name("spill-sub-a")),
    )
    .await?;
    let operator_a = profile_a
        .session(b"test")
        .space(profile_a.state())
        .allow(Subject::any())
        .await?;
    let repo_a = profile_a
        .space(unique_name("spill-sub"))
        .create()
        .perform(&operator_a)
        .await?;
    let site_a = s3_site_address(&s3);
    profile_a
        .secrets()
        .site(&site_a)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_a)
        .await?;
    let origin_a = connect("origin", site_a, repo_a.did(), &operator_a).await?;
    let branch_a = repo_a.branch("main").open().perform(&operator_a).await?;
    let remote_branch_a = origin_a.branch("main").open().perform(&operator_a).await?;
    branch_a
        .set_upstream(remote_branch_a)
        .perform(&operator_a)
        .await?;

    // --- Site B: separate store, subscribed to doc bodies. ---
    let storage_b = test_owned(Storage::temp()).await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("spill-sub-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("spill-sub-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    let site_b = s3_site_address(&s3);
    profile_b
        .secrets()
        .site(&site_b)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", site_b, repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    let query = AttributeQuery::from(
        Term::<Relation>::from(the!("doc/body"))
            .of(Term::<dialog_corpus::Entity>::var("e"))
            .is(Term::<String>::var("v")),
    );
    let mut subscription = branch_b.subscribe(query);
    let initial = subscription
        .poll(&operator_b)
        .await?
        .expect("the initial poll evaluates");
    assert!(initial.asserted.is_empty(), "nothing published yet");

    // --- Site A publishes a spilled fact; B pulls and polls. ---
    branch_a
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "doc/body".parse()?,
                of: "doc:1".parse()?,
                is: Value::String(body.clone()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    let delta = subscription
        .poll(&operator_b)
        .await?
        .expect("the pulled spilled fact must surface as a delta");
    assert_eq!(delta.asserted.len(), 1, "one asserted row: {delta:?}");
    assert_eq!(
        delta.asserted[0].is,
        Value::String(body),
        "the spilled value reconstructs through the remote fallback"
    );

    Ok(())
}

#[dialog_common::test]
async fn it_pull_returns_none_when_no_changes(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (_repo, branch) = setup_repo_with_s3_remote(&operator, &profile, &s3, "no-change").await?;

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:1".parse()?,
        is: Value::String("Alice".into()),
    };
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    branch.push().perform(&operator).await?;

    // Pull immediately after push — no new changes
    let pull_result = branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    assert!(
        pull_result.is_none(),
        "pull with no changes should return None"
    );

    Ok(())
}

#[dialog_common::test]
async fn it_pushes_and_pulls_data_between_repos(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Alice creates repo, commits, and pushes
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "alice").await?;

    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:alice".parse()?,
        is: Value::String("Alice".into()),
    };
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    alice_branch.push().perform(&operator).await?;

    // Bob opens a second repo sharing Alice's subject, pulls
    let bob_repo = profile
        .space(unique_name("bob"))
        .open()
        .perform(&operator)
        .await?;

    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;

    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    let pull_result = bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    assert!(pull_result.is_some(), "Bob's pull should find Alice's data");

    // Verify Bob can query Alice's fact
    let results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(results.len(), 1, "Bob should have Alice's fact");
    assert_eq!(
        results[0].is,
        Value::String("Alice".into()),
        "fact value should match"
    );

    Ok(())
}

/// A push onto a remote whose head is at a format level past what this
/// release reads is refused by its level, before anything moves, and
/// the remote keeps that head. The remote's head is planted as a newer
/// release would publish it: Alice's pushed head, made to require a
/// newer format and signed again by its issuer.
#[dialog_common::test]
async fn it_refuses_to_push_onto_a_remote_head_at_a_newer_format(s3: S3Address) -> Result<()> {
    use dialog_capability::identity::{Fields, READS_UP_TO};
    use dialog_corpus::DialogCorpusError;
    use dialog_effects::authority::Attest;

    let (operator, profile) = test_session_with_peer().await;
    let (repo, alice) = setup_repo_with_s3_remote(&operator, &profile, &s3, "requires").await?;
    let fact = |of: &str| {
        Instruction::Assert(
            Fact {
                the: "user/name".parse().expect("an attribute"),
                of: of.parse().expect("an entity"),
                is: Value::String(of.into()),
            },
            dialog_corpus::Cardinality::Many,
        )
    };
    alice
        .commit(stream::iter(vec![fact("user:a")]))
        .perform(&operator)
        .await?;
    alice.push().perform(&operator).await?;

    let origin = connect("origin", s3_site_address(&s3), repo.did(), &operator).await?;
    let remote = origin.branch("main").open().perform(&operator).await?;
    remote.fetch().perform(&operator).await?;
    let mut required = remote.revision().context("the remote has a head")?;
    required.format = Fields::at_level(READS_UP_TO + 1);
    required.signature = Attest::new(required.payload()).perform(&operator).await?;
    remote.publish(required.clone()).perform(&operator).await?;

    alice
        .commit(stream::iter(vec![fact("user:b")]))
        .perform(&operator)
        .await?;
    let pushed = alice.push().perform(&operator).await;
    assert!(
        matches!(
            &pushed,
            Err(crate::PushError::Fact(DialogCorpusError::NewerFormat { level, .. }))
                if *level == READS_UP_TO + 1
        ),
        "the push is refused: {pushed:?}"
    );

    let remote = origin.branch("main").open().perform(&operator).await?;
    remote.fetch().perform(&operator).await?;
    assert_eq!(
        remote.revision(),
        Some(required),
        "the remote keeps its head"
    );
    Ok(())
}

/// A pull of a remote whose head is at a format level past what this
/// release reads is refused by its level when the head is verified, and
/// nothing of it is adopted.
#[dialog_common::test]
async fn it_refuses_to_pull_a_remote_head_at_a_newer_format(s3: S3Address) -> Result<()> {
    use dialog_capability::identity::{Fields, READS_UP_TO};
    use dialog_corpus::DialogCorpusError;
    use dialog_effects::authority::Attest;

    let (operator, profile) = test_session_with_peer().await;
    let (repo, alice) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "requires-pull").await?;
    alice
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:a".parse()?,
                is: Value::String("a".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice.push().perform(&operator).await?;

    let origin = connect("origin", s3_site_address(&s3), repo.did(), &operator).await?;
    let remote = origin.branch("main").open().perform(&operator).await?;
    remote.fetch().perform(&operator).await?;
    let mut required = remote.revision().context("the remote has a head")?;
    required.format = Fields::at_level(READS_UP_TO + 1);
    required.signature = Attest::new(required.payload()).perform(&operator).await?;
    remote.publish(required).perform(&operator).await?;

    let bob = repo.branch("bob").open().perform(&operator).await?;
    let upstream = origin.branch("main").open().perform(&operator).await?;
    bob.set_upstream(upstream).perform(&operator).await?;
    let pulled = bob
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await;
    assert!(
        matches!(
            &pulled,
            Err(crate::PullError::Fact(DialogCorpusError::NewerFormat { level, .. }))
                if *level == READS_UP_TO + 1
        ),
        "the pull is refused: {pulled:?}"
    );
    assert_eq!(bob.revision(), None, "nothing adopted");
    Ok(())
}

/// A push after a reset behind the sync base is refused, not taken for a
/// fast-forward. Bob pushes B and then C; Alice pulls C, resets to B, and
/// pushes. The remote still sits at Alice's sync base, so the tree check
/// alone would publish B over C and drop C's fact. Alice's head does not
/// hold the remote's, so the push is refused and the remote keeps C.
#[dialog_common::test]
async fn it_does_not_rewind_a_remote_with_a_head_a_reset_left_behind(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (alice_repo, alice) = setup_repo_with_s3_remote(&operator, &profile, &s3, "alice").await?;
    let fact = |of: &str| {
        Instruction::Assert(
            Fact {
                the: "user/name".parse().expect("attribute parses"),
                of: of.parse().expect("entity parses"),
                is: Value::String("x".into()),
            },
            dialog_corpus::Cardinality::Many,
        )
    };
    alice
        .commit(stream::iter(vec![fact("user:a")]))
        .perform(&operator)
        .await?;
    alice.push().perform(&operator).await?;

    let bob_repo = profile
        .space(unique_name("bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob.set_upstream(remote_branch).perform(&operator).await?;
    bob.pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    bob.commit(stream::iter(vec![fact("user:b")]))
        .perform(&operator)
        .await?;
    bob.push().perform(&operator).await?;
    let b = bob.revision().context("bob has a head")?;
    bob.commit(stream::iter(vec![fact("user:c")]))
        .perform(&operator)
        .await?;
    bob.push().perform(&operator).await?;
    let c = bob.revision().context("bob has a head")?;

    alice
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    assert_eq!(
        alice.revision().as_ref(),
        Some(&c),
        "alice fast-forwards to C"
    );
    // Back to B, as a release before #682 still can (`perform_unchecked`).
    alice.reset(b).perform_unchecked(&operator).await?;
    let tracked = alice.tracked();
    let pushed = alice.push().perform(&operator).await;
    assert!(
        matches!(pushed, Err(crate::PushError::NonFastForward { .. })),
        "the push is refused: {pushed:?}"
    );
    assert_eq!(alice.tracked(), tracked, "the refusal records no sync");

    let remote = origin.branch("main").open().perform(&operator).await?;
    remote.fetch().perform(&operator).await?;
    assert_eq!(
        remote.revision().map(|head| head.tree),
        Some(c.tree),
        "the remote keeps C"
    );
    Ok(())
}

/// A push that cannot confirm our head holds the upstream's head, because
/// the remote serving our head's blocks cannot be read, is refused with
/// `PushError::Unreachable` and writes nothing; once the remote answers,
/// the same push lands.
///
/// Bob's `main` adopts Alice's `S` by root from his local `staging`, which
/// records `S` as staging's base, then resets forward to Alice's `H`, which
/// holds `S`. Bob's archive holds none of `H`'s blocks, so whether `H`
/// holds `S` is one read of `H`'s region through the remote. The remote is
/// made unreadable by swapping its credential for a wrong one, which it
/// answers with 403, as it would a lost connection, and restored after.
#[dialog_common::test]
async fn it_refuses_a_push_it_cannot_confirm_while_the_remote_is_unreachable(
    s3: S3Address,
) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (alice_repo, alice) = setup_repo_with_s3_remote(&operator, &profile, &s3, "alice").await?;
    let fact = |of: &str| {
        Instruction::Assert(
            Fact {
                the: "user/name".parse().expect("attribute parses"),
                of: of.parse().expect("entity parses"),
                is: Value::String("x".into()),
            },
            dialog_corpus::Cardinality::Many,
        )
    };
    let side = alice_repo.branch("side").open().perform(&operator).await?;
    side.commit(stream::iter(vec![fact("user:s")]))
        .perform(&operator)
        .await?;
    let s = side.revision().context("S")?;
    alice
        .pull(crate::Download::MinimalRanges)
        .from(&side)
        .perform(&operator)
        .await?;
    alice
        .commit(stream::iter(vec![fact("user:h")]))
        .perform(&operator)
        .await?;
    let h = alice.revision().context("H")?;
    alice.push().perform(&operator).await?;

    let bob_repo = profile
        .space(unique_name("bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob.set_upstream(remote_branch).perform(&operator).await?;
    let staging = bob_repo.branch("staging").open().perform(&operator).await?;
    staging.reset(s.clone()).perform(&operator).await?;
    bob.pull(crate::Download::MinimalRanges)
        .from(&staging)
        .perform(&operator)
        .await?;
    assert_eq!(bob.revision().as_ref(), Some(&s), "bob adopts S by root");
    // Forward to H without reading it, as a release before #682 resets
    // (`perform_unchecked`): this release's reset reads H's region to check
    // that H holds S, which would leave nothing for the push to read.
    bob.reset(h.clone()).perform_unchecked(&operator).await?;

    let credential = |secret: String| {
        let (profile, s3) = (&profile, &s3);
        async move {
            profile
                .secrets()
                .site(s3_site_address(s3))
                .save(S3Credential::new(&s3.access_key_id, &secret))
                .perform(profile)
                .await
        }
    };
    credential("not the secret".into()).await?;
    let (tracked, based) = (bob.tracked(), bob.based());
    let pushed = bob.push().to(&staging).perform(&operator).await;
    assert!(
        matches!(pushed, Err(crate::PushError::Unreachable { .. })),
        "a push it cannot confirm is refused as unreachable: {pushed:?}"
    );
    assert_eq!(
        bob.revision().as_ref(),
        Some(&h),
        "the refusal leaves our head"
    );
    assert_eq!(bob.tracked(), tracked, "the refusal records no sync");
    assert_eq!(bob.based(), based, "the refusal records no base");
    let staging = bob_repo.branch("staging").open().perform(&operator).await?;
    assert_eq!(staging.revision().as_ref(), Some(&s), "staging keeps S");

    credential(s3.secret_access_key.clone()).await?;
    bob.push().to(&staging).perform(&operator).await?;
    let staging = bob_repo.branch("staging").open().perform(&operator).await?;
    assert_eq!(
        staging.revision().as_ref(),
        Some(&h),
        "once the remote answers, the push lands"
    );
    Ok(())
}

/// A one-off pull from a remote branch that is not an upstream leaves
/// what it pulled readable: reads cannot fall back to that remote, so
/// the pull brings what it adopts.
#[dialog_common::test]
async fn it_reads_what_a_one_off_pull_brought(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "alice").await?;
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    let bob_repo = profile
        .space(unique_name("bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;

    let pulled = bob_branch
        .pull(crate::Download::MinimalRanges)
        .from(remote_branch)
        .perform(&operator)
        .await?;
    assert!(pulled.is_some(), "the pull found Alice's data");

    let results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(results.len(), 1, "Bob reads Alice's fact");
    Ok(())
}

/// A commit that loses the race on a branch whose tree was adopted from
/// a peer merges by reading what it holds by reference from that
/// peer, as the commit itself did.
#[dialog_common::test]
async fn it_merges_over_a_tree_adopted_from_a_peer(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "alice").await?;
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    let bob_repo = profile
        .space(unique_name("bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let first = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    first.set_upstream(remote_branch).perform(&operator).await?;
    first
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Two writers on the adopted tree: the session and its peer.
    let second = bob_repo.branch("main").open().perform(&profile).await?;
    first
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    second
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:carol".parse()?,
                is: Value::String("Carol".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .merge()
        .perform(&profile)
        .await?;

    let results: Vec<_> = second
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&profile)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(results.len(), 3, "Alice, Bob and Carol all survive");
    Ok(())
}

/// A retraction must survive a concurrent three-way pull.
///
/// The resurrection scenario observed in the wild: Alice and Bob share
/// a branch. Bob has pulled fact F. Alice pushes something unrelated,
/// moving the upstream past Bob's sync base. Bob retracts F and
/// commits. Bob then pulls: the merge is a genuine three-way (base has
/// F, theirs has F plus Alice's novelty, ours has the retraction). If
/// the merge treats theirs' unchanged copy of F as novelty over ours,
/// the retraction silently loses and the deleted fact resurrects on
/// every such merge — user-visible as "I delete a space and it comes
/// right back on refresh".
#[dialog_common::test]
async fn it_keeps_a_retraction_through_a_concurrent_pull(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Alice creates the shared branch with fact F and pushes.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "retract-alice").await?;
    let fact = Fact {
        the: "user/name".parse()?,
        of: "user:alice".parse()?,
        is: Value::String("Alice".into()),
    };
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            fact.clone(),
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    // Bob tracks the same subject and pulls F.
    let bob_repo = profile
        .space(unique_name("retract-bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Alice moves the upstream past Bob's sync base with an unrelated fact.
    let unrelated = Fact {
        the: "user/name".parse()?,
        of: "user:carol".parse()?,
        is: Value::String("Carol".into()),
    };
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            unrelated,
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    // Bob retracts F locally.
    bob_branch
        .commit(stream::iter(vec![Instruction::Retract(fact.clone())]))
        .perform(&operator)
        .await?;
    let after_retract: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().of("user:alice".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        after_retract.is_empty(),
        "the retraction must take locally before the pull"
    );

    // Bob pulls: a real three-way merge (ours moved, theirs moved).
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    let after_pull: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().of("user:alice".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert!(
        after_pull.is_empty(),
        "the retraction must survive the merge; got resurrected: {after_pull:?}"
    );

    // And the unrelated novelty must have arrived.
    let carol: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().of("user:carol".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(carol.len(), 1, "concurrent novelty still merges in");

    Ok(())
}

/// A device that adopted the upstream head by reference must be able to
/// push its own novelty back to the same remote.
///
/// The everyday device cycle: a quiet replica pulls (scenario-3
/// fast-forward adoption — the head lands by root, zero block reads),
/// commits something of its own, and pushes. The push's novelty diff
/// walks base against current through the LOCAL archive only (both sides
/// boundaries, read by `Get`, never hydrating), and where the trees differ it
/// descends into base-side nodes the adoption never fetched — failing
/// `Tree operation failed during push: Problem accessing node: Blob not
/// found` even though the missing nodes live on the very remote being
/// pushed to. The push.rs doc calls this a known limit for a head
/// adopted from a *different* remote; this pins that the same-remote
/// case must work, since it is every device's steady state.
#[dialog_common::test]
async fn it_pushes_novelty_after_adopting_the_upstream_head_by_reference(
    s3: S3Address,
) -> Result<()> {
    use crate::helpers::Counting;

    let (operator, profile) = test_session_with_peer().await;

    // Device A gives the subject enough history that the tree has real
    // depth — the adopted head must hold subtrees B never fetches.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "adopt-push-a").await?;
    for batch in 0..4 {
        let facts: Vec<_> = (0..75)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{batch}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{batch}-{i}")),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        alice_branch
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }
    alice_branch.push().perform(&operator).await?;

    // Device B, same subject, fresh archive: the pull adopts A's head.
    let env = Counting::new(operator.clone());
    let bob_repo = profile
        .space(unique_name("adopt-push-b"))
        .open()
        .perform(&env)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &env).await?;
    let bob_branch = bob_repo.branch("main").open().perform(&env).await?;
    let remote_branch = origin.branch("main").open().perform(&env).await?;
    bob_branch.set_upstream(remote_branch).perform(&env).await?;

    env.reset();
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&env)
        .await?
        .expect("head adopted");
    assert_eq!(
        env.block_reads(),
        0,
        "the fixture must route through scenario-3 adoption (zero-read), \
         or it no longer reproduces the by-reference base: {:?}",
        env.snapshot()
    );

    // B's own novelty, then the push every device's sync drain performs.
    bob_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&env)
        .await?;

    let pushed = bob_branch.push().perform(&env).await?;
    assert!(
        pushed.is_some(),
        "a device that adopted the upstream head by reference pushes its \
         own novelty back to that same upstream"
    );

    Ok(())
}

/// One fact naming `entity`, appended.
fn named(entity: &str, name: &str) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "user/name".parse().expect("valid attribute"),
            of: entity.parse().expect("valid entity"),
            is: Value::String(name.into()),
        },
        dialog_corpus::Cardinality::Many,
    )
}

/// Seventy-five residents of `batch`, enough of them over a few batches
/// that the tree has leaves a replica can hold some of and not others.
fn residents(batch: usize) -> Vec<Instruction> {
    (0..75)
        .map(|i| {
            named(
                &format!("user:{batch}-{i}"),
                &format!("resident-{batch}-{i}"),
            )
        })
        .collect()
}

/// A device that authored a subject and published it, and a second device
/// that adopted its head and holds none of its tree: the two ends of the
/// tests of what a replica holds once it adopts a head another moved.
struct Followed<S: PeerSpace = VolatileSpace> {
    /// The authoring device's branch, and what it performs through.
    alice: Branch,
    operator: Peer<S, dialog_peer::Session>,
    /// The following device's branch, and the counting env it performs
    /// through.
    bob: Branch,
    env: Counting<Peer<S, dialog_peer::Session>>,
}

/// [`Followed`] over `s3`: four batches of residents published, and
/// adopted by a follower that has read none of them.
async fn followed(s3: &S3Address, name: &str) -> Result<Followed> {
    let (operator, profile) = test_session_with_peer().await;
    let repository = profile
        .space(unique_name(&format!("{name}-a")))
        .create()
        .perform(&operator)
        .await?;
    following(
        operator,
        profile,
        repository,
        s3,
        Follower::Opened(&unique_name(&format!("{name}-b"))),
    )
    .await
}

/// [`followed`] with every key and name derived from `seed`, so that the
/// trees the two devices write are the same in every run: where each
/// revision's record falls among the leaves is fixed. A line's identifier
/// is drawn from the seed only while the caller holds
/// [`Seed::entropy`]'s guard.
async fn followed_from(seed: &Seed, s3: &S3Address) -> Result<Followed> {
    let (operator, profile) = seed.session_with_peer().await;
    let repository = profile
        .space(seed.name("follow-a"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    following(
        operator,
        profile,
        repository,
        s3,
        Follower::Opened(&seed.name("follow-b")),
    )
    .await
}

/// The follower's space: opened under a name, with a key of its own
/// that no seed derives, or created with a given key, so that its line,
/// and where its own revisions' records fall, are the same in every run.
enum Follower<'a> {
    Opened(&'a str),
    Created(
        &'a str,
        Box<dialog_credentials::Ed25519Signer<dialog_credentials::Extractable>>,
    ),
}

/// The author's `repository` published over `s3` with four batches of
/// residents, and the `follower`'s replica of it, which adopted that head
/// and read none of it.
async fn following<S: PeerSpace>(
    operator: Peer<S, dialog_peer::Session>,
    profile: Peer<S>,
    alice_repo: Repository<SignerCredential>,
    s3: &S3Address,
    follower: Follower<'_>,
) -> Result<Followed<S>> {
    let site = s3_site_address(s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let upstream = connect("origin", site, alice_repo.did(), &operator).await?;
    let alice = alice_repo.branch("main").open().perform(&operator).await?;
    let published = upstream.branch("main").open().perform(&operator).await?;
    alice.set_upstream(published).perform(&operator).await?;
    for batch in 0..4 {
        alice
            .commit(stream::iter(residents(batch)))
            .perform(&operator)
            .await?;
    }
    alice.push().perform(&operator).await?;

    let env = Counting::new(operator.clone());
    let bob = match follower {
        Follower::Opened(name) => {
            let repository = profile.space(name).open().perform(&env).await?;
            repository.branch("main").open().perform(&env).await?
        }
        Follower::Created(name, key) => {
            let repository = profile
                .space(name)
                .create()
                .with_credential(*key)
                .perform(&env)
                .await?;
            repository.branch("main").open().perform(&env).await?
        }
    };
    let origin = connect("origin", s3_site_address(s3), alice_repo.did(), &env).await?;
    let remote = origin.branch("main").open().perform(&env).await?;
    bob.set_upstream(remote).perform(&env).await?;
    bob.pull(crate::Download::MinimalRanges)
        .perform(&env)
        .await?
        .expect("head adopted");
    Ok(Followed {
        alice,
        operator,
        bob,
        env,
    })
}

impl<S: PeerSpace> Followed<S> {
    /// The names the follower reads of `entity`, and how many blocks it
    /// fetched from the remote to read them.
    async fn names_of(&self, entity: &str) -> Result<(Vec<Value>, u64)> {
        self.env.reset();
        let facts: Vec<_> = self
            .bob
            .claims()
            .select(
                Selector::new()
                    .the("user/name".parse()?)
                    .of(entity.parse()?),
            )
            .to_owned()
            .perform(&self.env)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        Ok((
            facts.into_iter().map(|fact| fact.is).collect(),
            self.env.count("Hydrate"),
        ))
    }

    /// Whether, in the head the author published last, `entity`'s name
    /// and that head's own revision record are kept in one leaf: a fact
    /// of the fixture's layout, read on the author's side, which holds
    /// every block.
    async fn named_beside_the_head_record(&self, entity: &str) -> Result<bool> {
        use dialog_corpus::{
            AttributeKey, AttributeKeyPart, Entity, EntityKey, EntityKeyPart, KeyViewConstruct,
            KeyViewMut as _, Relation, history::REVISION_ATTRIBUTE,
        };
        use dialog_search_tree::{Reading, SearchOptions, TreeWalker};
        use futures_util::StreamExt as _;

        let head = self
            .alice
            .revision()
            .context("the author published a head")?;
        let subject = self.alice.subject();
        let root = NodeHash::from(*head.tree.hash());
        let tree = crate::Index::at(subject.clone(), root.clone());

        let revision: Relation = REVISION_ATTRIBUTE.parse()?;
        let record = head.version().entity();
        let name: Relation = "user/name".parse()?;
        let named: Entity = entity.parse()?;
        let ranges = [
            <AttributeKey<Key> as KeyViewConstruct>::min()
                .set_attribute(AttributeKeyPart::from(&revision))
                .set_entity(EntityKeyPart::from(&record))
                .into_key()
                ..=<AttributeKey<Key> as KeyViewConstruct>::max()
                    .set_attribute(AttributeKeyPart::from(&revision))
                    .set_entity(EntityKeyPart::from(&record))
                    .into_key(),
            <EntityKey<Key> as KeyViewConstruct>::min()
                .set_entity(EntityKeyPart::from(&named))
                .set_attribute(AttributeKeyPart::from(&name))
                .into_key()
                ..=<EntityKey<Key> as KeyViewConstruct>::max()
                    .set_entity(EntityKeyPart::from(&named))
                    .set_attribute(AttributeKeyPart::from(&name))
                    .into_key(),
        ];
        let mut leaves = Vec::new();
        for range in ranges {
            let stream = tree.stream_range(range, &self.operator);
            futures_util::pin_mut!(stream);
            let key = stream
                .next()
                .await
                .context("the head keeps the record and the name")??
                .key;
            let found = TreeWalker::<Key, State<Datum>>::new(Some(root.clone()))
                .search(
                    &key,
                    &self.operator,
                    &Reading::new(subject.clone()),
                    SearchOptions::default(),
                )
                .await?
                .context("the head's tree is not empty")?;
            leaves.push(found.leaf.hash().clone());
        }
        Ok(leaves[0] == leaves[1])
    }

    /// The follower names `entity`, and how many blocks it fetched from
    /// the remote to write that.
    async fn name(&self, entity: &str, name: &str) -> Result<u64> {
        self.env.reset();
        self.bob
            .commit(stream::iter(vec![named(entity, name)]))
            .perform(&self.env)
            .await?;
        Ok(self.env.count("Hydrate"))
    }

    /// The author renames `entity`, settles `batches` more residents where
    /// the follower never read, and publishes.
    async fn move_upstream(&self, entity: &str, name: &str, batches: Range<usize>) -> Result<()> {
        self.alice
            .commit(stream::iter(vec![named(entity, name)]))
            .perform(&self.operator)
            .await?;
        for batch in batches {
            self.alice
                .commit(stream::iter(residents(batch)))
                .perform(&self.operator)
                .await?;
        }
        self.alice.push().perform(&self.operator).await?;
        Ok(())
    }

    /// The follower pulls, bringing along the ranges it holds, and the
    /// head it lands on is the author's by root: the pull that reads none
    /// of the tree it adopts but what its download names.
    async fn adopt(&self) -> Result<()> {
        let adopted = self
            .bob
            .pull(crate::Download::QueriedRanges)
            .perform(&self.env)
            .await?
            .expect("head adopted");
        assert_eq!(
            Some(adopted.tree),
            self.alice.revision().map(|revision| revision.tree),
            "the fixture must adopt the author's head by root, or it no \
             longer covers the head a merge would have read"
        );
        Ok(())
    }
}

/// A replica reads from its own blocks, once it adopted a head another
/// device moved, the fact it read from them before.
///
/// A fast-forward adopts the upstream head by root and reads none of its
/// tree, so everything the other device changed was left on the remote,
/// wherever it was. The next read of a fact this replica had just read
/// then waited on the remote, and failed without one: a page rendered
/// from the device's own store a moment before did not render offline.
/// A pull asked for `Download::QueriedRanges`
/// reads what changed along the paths this replica holds a leaf of before
/// the head moves, and leaves what the replica never read by reference.
///
/// The pull also brings the leaf that keeps the adopted head's revision
/// record, which lands where a hash of the head's version puts it. In a
/// tree this small one leaf runs from the residents into the first
/// records, so under random keys that leaf kept `user:9-9` in about one
/// run in seven and the follower read it without a fetch. The keys here
/// derive from a seed under which it does not, and the test says so
/// before it relies on it;
/// [`it_reads_what_the_head_record_kept_after_adopting_a_head_another_device_moved`]
/// pins the other layout.
#[dialog_common::test]
async fn it_reads_what_it_held_after_adopting_a_head_another_device_moved(
    s3: S3Address,
) -> Result<()> {
    let seed = Seed::new(0);
    let _entropy = seed.entropy();
    let devices = read_and_adopt(&seed, &s3).await?;

    assert!(
        !devices.named_beside_the_head_record("user:9-9").await?,
        "the fixture's layout moved: under seed {} the leaf that keeps the \
         adopted head's record now keeps `user:9-9`, so choose the seed \
         again",
        seed.value()
    );
    let (names, fetched) = devices.names_of("user:9-9").await?;
    assert_eq!(names, vec![Value::String("resident-9-9".into())]);
    assert!(
        fetched > 0,
        "what the follower never read was left by reference, and is \
         fetched on demand"
    );

    Ok(())
}

/// What the leaf that keeps the adopted head's revision record keeps
/// beside it, the replica reads from its own blocks after the pull.
///
/// The counterpart of
/// [`it_reads_what_it_held_after_adopting_a_head_another_device_moved`],
/// under a seed whose layout puts `user:9-9` in that leaf.
#[dialog_common::test]
async fn it_reads_what_the_head_record_kept_after_adopting_a_head_another_device_moved(
    s3: S3Address,
) -> Result<()> {
    let seed = Seed::new(4);
    let _entropy = seed.entropy();
    let devices = read_and_adopt(&seed, &s3).await?;

    assert!(
        devices.named_beside_the_head_record("user:9-9").await?,
        "the fixture's layout moved: under seed {} the leaf that keeps the \
         adopted head's record no longer keeps `user:9-9`, so choose the \
         seed again",
        seed.value()
    );
    let (names, fetched) = devices.names_of("user:9-9").await?;
    assert_eq!(names, vec![Value::String("resident-9-9".into())]);
    assert_eq!(
        fetched, 0,
        "the pull brought the leaf of the head's record, and what it keeps"
    );

    Ok(())
}

/// [`followed_from`] `seed`, with a follower that read `user:0-0`, then
/// adopted the author's next head, and still reads it from its own
/// blocks.
async fn read_and_adopt(seed: &Seed, s3: &S3Address) -> Result<Followed> {
    let devices = followed_from(seed, s3).await?;

    let (names, fetched) = devices.names_of("user:0-0").await?;
    assert_eq!(names, vec![Value::String("resident-0-0".into())]);
    assert!(
        fetched > 0,
        "the follower holds none of the tree until it reads"
    );
    let (_, fetched) = devices.names_of("user:0-0").await?;
    assert_eq!(fetched, 0, "the follower holds what it read");

    devices.move_upstream("user:0-0", "renamed", 4..12).await?;
    devices.adopt().await?;

    let (names, fetched) = devices.names_of("user:0-0").await?;
    assert!(
        names.contains(&Value::String("renamed".into())),
        "the follower reads the adopted head: {names:?}"
    );
    assert_eq!(
        fetched, 0,
        "what the follower read from its own blocks before the pull, it \
         reads from them after"
    );
    Ok(devices)
}

/// A replica writes where it wrote before, once it adopted a head another
/// device moved, without fetching a block.
///
/// A write reads the leaves it writes to: the fact's in each index, and
/// its history's. A replica holds those once it has written there. A head
/// adopted by root left them on the remote wherever the other device had
/// changed them, so every pull made the next write to the same fact wait
/// on the remote again: an editor that had just answered a keystroke at
/// once took a round trip to answer the next. `Download::QueriedRanges`
/// keeps the leaves a replica wrote to as it keeps the ones it read.
///
/// A replica's first write to a fact it only read still fetches the
/// leaves of the indexes it never read that fact through. That is not
/// pinned here: it is a write to a region the replica does not hold.
#[dialog_common::test]
async fn it_writes_where_it_wrote_after_adopting_a_head_another_device_moved(
    s3: S3Address,
) -> Result<()> {
    let devices = followed(&s3, "follow-write").await?;

    // The follower writes, which fetches the leaves it writes to, and
    // publishes. The author builds on that, so its next head is one the
    // follower adopts by root.
    devices.name("user:0-0", "first").await?;
    assert_eq!(
        devices.name("user:0-0", "second").await?,
        0,
        "the follower holds the leaves it wrote to"
    );
    devices.bob.push().perform(&devices.env).await?;
    devices
        .alice
        .pull(crate::Download::MinimalRanges)
        .perform(&devices.operator)
        .await?;
    devices.move_upstream("user:0-0", "renamed", 4..12).await?;
    devices.adopt().await?;

    assert_eq!(
        devices.name("user:0-0", "third").await?,
        0,
        "where the follower wrote from its own blocks before the pull, it \
         writes from them after"
    );
    let (names, _) = devices.names_of("user:0-0").await?;
    for name in ["first", "second", "renamed", "third"] {
        assert!(
            names.contains(&Value::String(name.into())),
            "the follower's writes and the author's are all there: {names:?}"
        );
    }

    Ok(())
}

/// A replica commits after a restart from its own blocks, where it
/// committed before the restart.
///
/// A commit reads its parent's revision record, to carry the skip links
/// along. A branch remembers the record of each revision it mints, so the
/// next commit in the same process reads none. A commit writes its record
/// into a buffer of the tree, not into the leaf the record routes to, so a
/// replica that restarted, with nothing remembered, reads the record of
/// its own last revision through a leaf it may never have held.
///
/// A reproduction: it fails on main. Under random keys the commit after
/// the restart fetched in 2 runs of 400. With every key derived from a
/// seed, the follower's own included, 5 of the first 1000 seeds fetch,
/// exactly the 5 under which the restarted follower does not hold the
/// leaf a lookup of its head's record starts at. The keys here derive
/// from one of them, and the test asserts that layout before relying on
/// it.
#[dialog_common::test]
async fn it_commits_after_a_restart_from_its_own_blocks(s3: S3Address) -> Result<()> {
    let seed = Seed::new(328);
    let _entropy = seed.entropy();
    let storage = test_storage().await;
    let location = Location::profile(seed.name("restart"));
    let credential = seed.credential("profile").await?;
    let session = |peer: Peer<VolatileSpace>| async move {
        let operator = peer
            .session(b"test")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        anyhow::Ok((operator, peer))
    };
    let (operator, profile) =
        session(open_peer_as(storage.clone(), location.clone(), credential.clone()).await?).await?;
    let alice_repo = profile
        .space(seed.name("restart-a"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let follower = seed.name("restart-b");
    let key = seed.signer("follower").await?;
    let devices = following(
        operator,
        profile,
        alice_repo,
        &s3,
        Follower::Created(&follower, Box::new(key)),
    )
    .await?;

    devices.name("user:0-0", "first").await?;
    assert_eq!(
        devices.name("user:0-0", "second").await?,
        0,
        "the follower commits from its own blocks while it runs"
    );

    let (operator, restarted) = session(open_peer_as(storage, location, credential).await?).await?;
    let env = Counting::new(operator);
    let repository = restarted.space(follower).open().perform(&env).await?;
    let bob = repository.branch("main").open().perform(&env).await?;
    let head = bob.revision().context("the head survives the restart")?;
    assert_eq!(Some(&head), devices.bob.revision().as_ref());

    assert!(
        !holds_the_leaf_of_its_record(&bob, &head, &env).await?,
        "the fixture's layout moved: under seed {} the restarted follower \
         holds the leaf a lookup of its head's record starts at, so choose \
         the seed again",
        seed.value()
    );
    env.reset();
    bob.commit(stream::iter(vec![named("user:0-0", "third")]))
        .perform(&env)
        .await?;
    assert_eq!(
        env.count("Hydrate"),
        0,
        "the follower commits after a restart from its own blocks"
    );

    Ok(())
}

/// A durable layer an author wrote many rows into and synced, and a
/// follower that synced it, both on `storage` under keys `seed` derives
/// (the follower's space included), with the follower's stack.
struct Layered<S: PeerSpace = VolatileSpace> {
    notes: Entity,
    /// The name of the follower's space.
    space: String,
    follower: crate::Stack,
    env: Counting<Peer<S, dialog_peer::Session>>,
}

/// The `doc/note` of `doc` as `text`, written into `layer`.
fn noted(doc: &Entity, text: &str, layer: &Entity) -> impl dialog_corpus::Statement {
    use dialog_corpus::Statement as _;
    dialog_query::the!("doc/note")
        .of(doc.clone())
        .is(text.to_string())
        .at(layer.clone())
}

/// The session a test performs through on `peer`.
async fn session_of<S: PeerSpace>(peer: &Peer<S>) -> Result<Peer<S, dialog_peer::Session>> {
    Ok(peer
        .session(b"test")
        .space(peer.state())
        .allow(Subject::any())
        .await?)
}

/// [`Layered`] over `s3`, its profile opened at `location` on `storage`,
/// the author's rows written in four commits.
async fn layered<S: PeerSpace>(
    seed: &Seed,
    s3: &S3Address,
    storage: &Storage<S>,
    location: &Location,
) -> Result<Layered<S>> {
    layered_in(seed, s3, storage, location, 4).await
}

/// How many commits [`layered_spread`] writes the author's rows in.
const SPREAD: usize = 20;

/// [`layered`] with the author's rows written in [`SPREAD`] commits, so
/// the layer's tree holds that many revision records and they span more
/// than one leaf: a replica that opens a stack over the layer reads the
/// leaf where the layer's rule and declaration ranges begin, which in a
/// layer of a few commits also holds every revision record.
async fn layered_spread<S: PeerSpace>(
    seed: &Seed,
    s3: &S3Address,
    storage: &Storage<S>,
    location: &Location,
) -> Result<Layered<S>> {
    layered_in(seed, s3, storage, location, SPREAD).await
}

/// [`Layered`] over `s3`, its profile opened at `location` on `storage`,
/// the author's four hundred rows written in `commits` commits.
async fn layered_in<S: PeerSpace>(
    seed: &Seed,
    s3: &S3Address,
    storage: &Storage<S>,
    location: &Location,
    commits: usize,
) -> Result<Layered<S>> {
    use crate::{LayerDeclaration, LayerType};
    use dialog_corpus::{Changes, Statement as _};

    let credential = seed.credential("profile").await?;
    let profile = open_peer_as(storage.clone(), location.clone(), credential).await?;
    let operator = session_of(&profile).await?;
    let site = s3_site_address(s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;

    let notes: Entity = "memory:notes".parse()?;
    let first = profile
        .space(seed.name("author"))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let main = first.branch("main").open().perform(&operator).await?;
    main.transaction()
        .assert(LayerDeclaration::new(notes.clone(), LayerType::Branch))
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    main.refresh(&operator).await?;
    let origin = connect("origin", site.clone(), first.did(), &operator).await?;
    main.set_upstream(origin.branch("main").open().perform(&operator).await?)
        .perform(&operator)
        .await?;
    let author = main.stack().perform(&operator).await?;
    for round in 0..commits {
        let mut bulk = Changes::new();
        for at in 0..400 / commits {
            noted(
                &format!("doc:bulk-{round}-{at}").parse()?,
                &format!("bulk {round} {at} ").repeat(8),
                &notes,
            )
            .assert(&mut bulk);
        }
        author.assert(bulk).perform(&operator).await?;
    }
    author
        .sync(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    let env = Counting::new(operator.clone());
    let space = seed.name("follower");
    let second = profile
        .space(space.clone())
        .create()
        .with_credential(seed.signer("follower").await?)
        .perform(&env)
        .await?;
    let origin = connect("origin", site, first.did(), &env).await?;
    let replica = second.branch("main").open().perform(&env).await?;
    replica
        .set_upstream(origin.branch("main").open().perform(&env).await?)
        .perform(&env)
        .await?;
    // The schema's declaration has not been pulled yet: the stack opens
    // declaring the layer.
    let follower = replica
        .stack()
        .declare(crate::LayerDeclaration::new(
            notes.clone(),
            crate::LayerType::Branch,
        ))
        .perform(&env)
        .await?;
    follower
        .sync(crate::Download::QueriedRanges)
        .perform(&env)
        .await?;
    Ok(Layered {
        notes,
        space,
        follower,
        env,
    })
}

impl<S: PeerSpace> Layered<S> {
    /// The follower writes its note as `text`, and how many blocks it
    /// fetched from the remote to write it.
    async fn write(&self, text: &str) -> Result<u64> {
        self.env.reset();
        self.follower
            .assert(noted(&"doc:follower".parse()?, text, &self.notes))
            .perform(&self.env)
            .await?;
        Ok(self.env.count("Hydrate"))
    }
}

/// A replica writes into a durable layer again from its own blocks.
///
/// A write into a durable layer builds on the layer's revision, and its
/// commit reads that revision's record to carry the skip links along.
/// After the replica's own write that record is its own, and a commit
/// writes its record into a buffer of the tree, not into the leaf the
/// record routes to. A durable layer's line keeps no memo of the records
/// it minted from one write to the next, so the next write read its own
/// record through that leaf, and fetched it when the replica had never
/// held it.
///
/// A replica holds the leaf where the layer's rule and declaration
/// ranges begin, since a stack reads both: the rules there run, and a
/// declaration there is reported as set aside. In a layer of a few
/// commits that leaf holds every revision record too, so the fixture is
/// [`layered_spread`], whose records span more leaves. The keys here
/// derive from a seed under which the replica does not hold the leaf its
/// record routes to (6 of the first 1000 seeds give that layout over
/// [`layered_spread`], and none over [`layered`]), and the test asserts
/// that layout before relying on it.
#[dialog_common::test]
async fn it_writes_a_durable_layer_again_from_its_own_blocks(s3: S3Address) -> Result<()> {
    let seed = Seed::new(3);
    let _entropy = seed.entropy();
    let storage = test_storage().await;
    let location = Location::profile(seed.name("layered"));
    let layered = layered_spread(&seed, &s3, &storage, &location).await?;

    layered.write("first").await?;
    let layer = layered
        .follower
        .pointed(&layered.notes)
        .context("the follower's write moved the layer")?;
    assert!(
        !holds_the_leaf_of_its_record(layered.follower.primary(), &layer, &layered.env).await?,
        "the fixture's layout moved: under seed {} the follower holds the \
         leaf a lookup of its layer revision's record starts at, so choose \
         the seed again",
        seed.value()
    );
    assert_eq!(
        layered.write("second").await?,
        0,
        "the follower writes into the layer again from its own blocks"
    );
    Ok(())
}

/// A replica writes into a durable layer after a restart from its own
/// blocks: the restart variant of
/// [`it_writes_a_durable_layer_again_from_its_own_blocks`], where no memo
/// of any kind survives to stand in for the leaf.
///
/// The restarted replica opens its stack, which reads where the primary
/// points the layer and the layer revision's record, then writes. Both
/// the open and the write read the record the replica minted before the
/// restart, so the fetches counted are those of the open and the write
/// together: a replica that restarts offline opens its stack and writes.
///
/// The keys here derive from the seed of
/// [`it_writes_a_durable_layer_again_from_its_own_blocks`], over its
/// fixture, under which the replica, after its first write, does not hold
/// the leaf a lookup of its layer revision's record starts at, and the
/// test asserts that layout before relying on it. A restart reads
/// nothing, so it holds no more after it.
#[dialog_common::test]
async fn it_writes_a_durable_layer_after_a_restart_from_its_own_blocks(
    s3: S3Address,
) -> Result<()> {
    let seed = Seed::new(3);
    let _entropy = seed.entropy();
    let storage = test_storage().await;
    let location = Location::profile(seed.name("layered"));
    let before = layered_spread(&seed, &s3, &storage, &location).await?;
    before.write("first").await?;
    let layer = before
        .follower
        .pointed(&before.notes)
        .context("the follower's write moved the layer")?;
    assert!(
        !holds_the_leaf_of_its_record(before.follower.primary(), &layer, &before.env).await?,
        "the fixture's layout moved: under seed {} the follower holds the \
         leaf a lookup of its layer revision's record starts at, so choose \
         the seed again",
        seed.value()
    );
    let notes = before.notes.clone();
    let follower = before.space.clone();
    drop(before);

    let credential = seed.credential("profile").await?;
    let restarted = open_peer_as(storage, location, credential).await?;
    let env = Counting::new(session_of(&restarted).await?);
    env.reset();
    let repository = restarted.space(follower).open().perform(&env).await?;
    let replica = repository.branch("main").open().perform(&env).await?;
    // The schema's declaration has not been pulled yet: the stack opens
    // declaring the layer.
    let stack = replica
        .stack()
        .declare(crate::LayerDeclaration::new(
            notes.clone(),
            crate::LayerType::Branch,
        ))
        .perform(&env)
        .await?;
    assert_eq!(
        named_layer(stack.pointed(&notes)),
        named_layer(Some(layer)),
        "the layer survives the restart"
    );
    stack
        .assert(noted(&"doc:follower".parse()?, "second", &notes))
        .perform(&env)
        .await?;
    assert_eq!(
        env.count("Hydrate"),
        0,
        "the follower opens its stack and writes into the layer after a \
         restart from its own blocks"
    );
    Ok(())
}

/// A revision a durable layer is pointed at, by what names it: its entity
/// and its tree.
fn named_layer(revision: Option<Revision>) -> Option<(Entity, crate::TreeReference)> {
    revision.map(|revision| (revision.entity(), revision.tree))
}

/// Whether `branch`'s replica holds, without asking any remote, the leaf a
/// lookup of `head`'s own revision record starts at: the leaf a commit on
/// `head` reads to carry the skip links along.
async fn holds_the_leaf_of_its_record(
    branch: &Branch,
    head: &Revision,
    env: &Counting<Peer<VolatileSpace, dialog_peer::Session>>,
) -> Result<bool> {
    use dialog_corpus::tree::CorpusNode;
    use dialog_corpus::{
        AttributeKey, AttributeKeyPart, EntityKeyPart, KeyViewConstruct, KeyViewMut as _, Relation,
        history::REVISION_ATTRIBUTE,
    };
    use dialog_search_tree::{NodeBody, Reading};

    let revision: Relation = REVISION_ATTRIBUTE.parse()?;
    let key = <AttributeKey<Key> as KeyViewConstruct>::min()
        .set_attribute(AttributeKeyPart::from(&revision))
        .set_entity(EntityKeyPart::from(&head.version().entity()))
        .into_key();
    let reading = Reading::new(branch.subject()).locally();
    let mut at = dialog_common::Blake3Hash::from(*head.tree.hash());
    loop {
        let Some(node) = reading.read::<CorpusNode>(&at).perform(env).await? else {
            return Ok(false);
        };
        match node.body() {
            NodeBody::Segment(_) => return Ok(true),
            NodeBody::Index(index) if index.is_empty() => return Ok(true),
            NodeBody::Index(index) => at = index.hash_at(index.route(key.as_ref())?)?.clone(),
        }
    }
}

/// A replica's first commit on a head another device moved reads from its
/// own blocks, wherever that head's revision record falls.
///
/// A commit reads its parent's revision record, to carry the skip links
/// along. Before a pull the parent is the replica's own last revision,
/// whose record it wrote. After a pull that adopted another device's head
/// it is that head, whose record the replica never read, and a record is
/// kept at a key hashed from its version: whether it fell in a leaf the
/// replica held was chance. In a short history the records share a leaf
/// or two and it mostly was held; in a long one it mostly was not, and the
/// first keystroke after every pull waited on the remote.
/// `Download::QueriedRanges` brings the record of the head it adopts.
///
/// The keys here derive from a seed under which that record falls in a
/// leaf the follower never held (one of the first five hundred seeds
/// does), so the outcome is the code's, not the run's: [`it_writes_where_it_wrote_after_adopting_a_head_another_device_moved`]
/// met this in about one run in a hundred.
#[dialog_common::test]
async fn it_commits_on_an_adopted_head_from_its_own_blocks(s3: S3Address) -> Result<()> {
    let seed = Seed::new(278);
    let _entropy = seed.entropy();
    let devices = followed_from(&seed, &s3).await?;

    devices.name("user:0-0", "first").await?;
    assert_eq!(
        devices.name("user:0-0", "second").await?,
        0,
        "the follower holds the leaves it wrote to, and the record of its head"
    );
    devices.bob.push().perform(&devices.env).await?;
    devices
        .alice
        .pull(crate::Download::MinimalRanges)
        .perform(&devices.operator)
        .await?;
    devices.move_upstream("user:0-0", "renamed", 4..12).await?;
    devices.adopt().await?;

    assert_eq!(
        devices.name("user:0-0", "third").await?,
        0,
        "the follower commits on the head it adopted from its own blocks"
    );

    Ok(())
}

/// A commit that lands after a pull was prepared is kept: the pull loses
/// its publish and leaves the head where the commit put it, and the pull
/// made again merges the two.
///
/// The network half of a pull runs before any cell is written, so a
/// replica reads and writes on the head it holds for as long as the fetch
/// takes. This pins that a write made in that time is neither lost nor
/// overwritten.
#[dialog_common::test]
async fn it_keeps_a_commit_made_while_a_pull_followed_a_moved_head(s3: S3Address) -> Result<()> {
    let devices = followed(&s3, "follow-commit").await?;
    devices.names_of("user:0-0").await?;
    devices.move_upstream("user:0-0", "renamed", 4..12).await?;

    // The pull fetches and merges, and writes no cell.
    let before = devices.bob.revision();
    let prepared = devices
        .bob
        .pull(crate::Download::MinimalRanges)
        .prepare(&devices.env)
        .await?;
    assert_eq!(
        devices.bob.revision(),
        before,
        "a prepared pull leaves the head where it was"
    );

    // The follower writes meanwhile, on the head it still holds.
    devices.name("user:local", "written meanwhile").await?;
    let written = devices.bob.revision();

    let landed = prepared.commit(&devices.env).await;
    assert!(
        matches!(
            landed,
            Err(crate::PullError::Publish(
                crate::PublishError::VersionMismatch { .. }
            ))
        ),
        "the pull prepared on the head the commit replaced loses its \
         publish: {landed:?}"
    );
    assert_eq!(
        devices.bob.revision(),
        written,
        "the lost publish leaves the head where the commit put it"
    );

    devices
        .bob
        .pull(crate::Download::MinimalRanges)
        .perform(&devices.env)
        .await?;
    let (names, fetched) = devices.names_of("user:0-0").await?;
    assert!(
        names.contains(&Value::String("renamed".into())),
        "the pull made again brings the author's write: {names:?}"
    );
    assert_eq!(
        fetched, 0,
        "what the follower read before, it reads from its own blocks"
    );
    let (names, _) = devices.names_of("user:local").await?;
    assert_eq!(
        names,
        vec![Value::String("written meanwhile".into())],
        "the commit made meanwhile is kept"
    );

    Ok(())
}

/// A pull asked to retry lands although a commit moved the head while it
/// was downloading: it is made again on the head the commit left, and
/// both the commit and the upstream's change are there. Without a retry
/// the same pull fails, the head where the commit put it.
///
/// The commit is made the moment the pull's download first fetches a
/// block, which is after the pull read the head it merges onto and before
/// it publishes.
///
/// Native only: the test drives the pull's future by hand to place the
/// commit, which needs an executor that polls a future that woke itself.
/// The retry is the same code on both targets, and what it is made of, a
/// pull losing its publish to a commit and the next pull merging both, is
/// covered on wasm by
/// `it_keeps_a_commit_made_while_a_pull_followed_a_moved_head`.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_retries_a_pull_that_a_commit_overtook(s3: S3Address) -> Result<()> {
    use std::future::{Future as _, poll_fn};
    use std::task::Poll;

    let devices = followed(&s3, "follow-retry").await?;
    devices.names_of("user:0-0").await?;

    // The follower pulls with `limit`, and commits `entity` once the
    // pull's download has fetched its first block.
    let pull_and_commit = |limit: crate::Limit, entity: &'static str| {
        let devices = &devices;
        async move {
            devices.env.reset();
            let mut pulling = Box::pin(
                devices
                    .bob
                    .pull(crate::Download::QueriedRanges)
                    .retry(limit)
                    .perform(&devices.env),
            );
            let mut committed = false;
            loop {
                if let Poll::Ready(pulled) =
                    poll_fn(|context| Poll::Ready(pulling.as_mut().poll(context))).await
                {
                    assert!(committed, "the commit was made while the pull ran");
                    return anyhow::Ok(pulled);
                }
                if !committed && devices.env.count("Hydrate") > 0 {
                    devices
                        .bob
                        .commit(stream::iter(vec![named(entity, "written meanwhile")]))
                        .perform(&devices.env)
                        .await?;
                    committed = true;
                }
                tokio::task::yield_now().await;
            }
        }
    };

    devices.move_upstream("user:0-0", "renamed", 4..8).await?;
    let pulled = pull_and_commit(crate::Limit::default(), "user:first").await?;
    assert!(
        matches!(
            pulled,
            Err(crate::PullError::Publish(
                crate::PublishError::VersionMismatch { .. }
            ))
        ),
        "a pull that is not retried loses its publish to the commit: {pulled:?}"
    );

    devices
        .move_upstream("user:0-0", "renamed again", 8..12)
        .await?;
    pull_and_commit(crate::Limit::Unlimited, "user:second")
        .await?
        .map_err(|error| anyhow::anyhow!("a retried pull lands: {error}"))?;

    let (names, _) = devices.names_of("user:0-0").await?;
    assert!(
        names.contains(&Value::String("renamed again".into())),
        "the retried pull brought the author's write: {names:?}"
    );
    for entity in ["user:first", "user:second"] {
        let (names, _) = devices.names_of(entity).await?;
        assert_eq!(
            names,
            vec![Value::String("written meanwhile".into())],
            "the commit made meanwhile is kept"
        );
    }

    Ok(())
}

/// A head carrying bulk adopted by reference from one remote pushes to a
/// second remote, with the pusher acting as a bridge: content the target
/// lacks is fetched from the remote that holds it and streamed through,
/// never hydrated into the pusher's own archive.
///
/// The N-remote shape of the by-reference push: device pulls a rich
/// history from remote A (scenario-3 adoption, zero reads), then pushes
/// to a brand-new remote B. Every block B needs — tree nodes and the
/// spilled value block a large fact left — crosses via the forwarder.
/// The proof is a fresh replica that has only ever heard of B reading
/// the complete history, big value included. A second push (one local
/// commit) then rides the ordinary novelty path against the advanced
/// base.
#[dialog_common::test]
async fn it_bridges_foreign_bulk_to_a_second_remote(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Remote A: rich history, including a spilled (larger than inline)
    // value, pushed by the authoring device.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "bridge-a").await?;
    let inline_n = dialog_search_tree::Manifest::default().inline_n as usize;
    let big = "b".repeat(inline_n + 1);
    for batch in 0..4 {
        let mut facts: Vec<_> = (0..75)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{batch}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{batch}-{i}")),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        if batch == 0 {
            facts.push(Instruction::Assert(
                Fact {
                    the: "doc/body".parse()?,
                    of: "doc:big".parse()?,
                    is: Value::String(big.clone()),
                },
                dialog_corpus::Cardinality::Many,
            ));
        }
        alice_branch
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }
    alice_branch.push().perform(&operator).await?;

    // The bridge device: same subject, fresh archive, tracking BOTH
    // remotes. The pull from A adopts the head by root.
    let b_address = S3Address {
        bucket: format!("{}-second", s3.bucket),
        ..s3.clone()
    };
    profile
        .secrets()
        .site(s3_site_address(&b_address))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let bridge_repo = profile
        .space(unique_name("bridge"))
        .open()
        .perform(&operator)
        .await?;
    let origin_a = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let origin_b = connect(
        "mirror",
        s3_site_address(&b_address),
        alice_repo.did(),
        &operator,
    )
    .await?;
    let bridge_branch = bridge_repo.branch("main").open().perform(&operator).await?;
    let remote_a = origin_a.branch("main").open().perform(&operator).await?;
    bridge_branch
        .set_upstream(remote_a)
        .perform(&operator)
        .await?;
    bridge_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .expect("head adopted from A");

    // Push the adopted head to B, which has never seen any of it.
    let remote_b = origin_b.branch("main").open().perform(&operator).await?;
    let pushed = bridge_branch
        .push()
        .to(&remote_b)
        .perform(&operator)
        .await?;
    assert!(
        pushed.is_some(),
        "the bridge push to the second remote lands"
    );

    // A replica that has only ever heard of B reads the full history.
    let reader_repo = profile
        .space(unique_name("reader"))
        .open()
        .perform(&operator)
        .await?;
    let reader_origin = connect(
        "origin",
        s3_site_address(&b_address),
        alice_repo.did(),
        &operator,
    )
    .await?;
    let reader_branch = reader_repo.branch("main").open().perform(&operator).await?;
    let reader_remote = reader_origin
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    reader_branch
        .set_upstream(reader_remote)
        .perform(&operator)
        .await?;
    reader_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .expect("reader adopts from B");
    let names: Vec<_> = reader_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(names.len(), 300, "every bridged fact reads from B");
    let bodies: Vec<_> = reader_branch
        .claims()
        .select(Selector::new().the("doc/body".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        bodies.len(),
        1,
        "the spilled fact bridged with its value block"
    );
    assert_eq!(
        bodies[0].is,
        Value::String(big),
        "the spilled value block reconstructs from B"
    );

    // Steady state: one local commit, pushed against the advanced base —
    // the ordinary novelty path, no bridging left to do.
    bridge_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bridge".parse()?,
                is: Value::String("Bridge".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    let again = bridge_branch
        .push()
        .to(&remote_b)
        .perform(&operator)
        .await?;
    assert!(again.is_some(), "the follow-up push lands its novelty");

    Ok(())
}

/// Delegating [`Provider`] impls for [`AbortOnRemoteBlobImport`]: every
/// effect a push needs passes through untouched except the one the rig
/// fails.
#[cfg(not(feature = "web-integration-tests"))]
macro_rules! delegate_provider {
    ($($command:ty),+ $(,)?) => {
        $(
            impl<P> Provider<$command> for AbortOnRemoteBlobImport<P>
            where
                P: Provider<$command>,
            {
                fn execute(
                    &self,
                    input: <$command as dialog_capability::Command>::Input,
                ) -> dialog_capability::Resume<'_, <$command as dialog_capability::Command>::Output>
                {
                    self.inner.execute(input)
                }
            }
        )+
    };
}

/// A provider that delegates every effect a push needs except remote
/// blob imports, which it rejects — a deterministic stand-in for a push
/// dying mid-transfer (a dropped connection, a killed tab). The push
/// protocol's reference-order invariant says whatever such a push
/// managed to land must be closure-complete; residue that violates it
/// poisons a later pusher's existence probes into publishing a head the
/// store cannot serve.
#[cfg(not(feature = "web-integration-tests"))]
struct AbortOnRemoteBlobImport<P> {
    inner: P,
}

#[cfg(not(feature = "web-integration-tests"))]
impl<P: dialog_common::Holds> dialog_common::Holds for AbortOnRemoteBlobImport<P> {
    fn held(&self, key: &str) -> Option<dialog_common::Held> {
        self.inner.held(key)
    }

    fn hold(&self, key: String, handle: dialog_common::Held) {
        self.inner.hold(key, handle)
    }

    fn held_or(&self, key: &str, make: &dyn Fn() -> dialog_common::Held) -> dialog_common::Held {
        self.inner.held_or(key, make)
    }
}

#[cfg(not(feature = "web-integration-tests"))]
delegate_provider!(
    dialog_effects::archive::Get,
    dialog_effects::archive::Put,
    dialog_effects::archive::Import,
    dialog_effects::authority::Identify,
    dialog_effects::peer::Connect,
    dialog_effects::authority::Attest,
    dialog_corpus::Preload,
    dialog_corpus::Speculation,
    dialog_effects::memory::Resolve,
    dialog_effects::memory::Publish,
    dialog_effects::blob::Read,
    dialog_effects::blob::Import,
    ArchiveLoad,
    BlobLoad,
    nodes::Read<CorpusNode>,
    nodes::Preload<CorpusNode>,
    nodes::Write<CorpusNode>,
    Fork<RemoteSite, dialog_effects::archive::Get>,
    Fork<RemoteSite, dialog_effects::archive::Put>,
    Fork<RemoteSite, dialog_effects::memory::Resolve>,
    Fork<RemoteSite, dialog_effects::memory::Publish>,
    Fork<RemoteSite, dialog_effects::blob::Read>,
);

#[cfg(not(feature = "web-integration-tests"))]
#[dialog_capability::provider]
impl<P> Provider<Fork<RemoteSite, BlobImportEffect>> for AbortOnRemoteBlobImport<P>
where
    P: dialog_common::ConditionalSync,
{
    async fn execute(
        &self,
        _input: Fork<RemoteSite, BlobImportEffect>,
    ) -> Result<BlobWriter, BlobError> {
        Err(BlobError::Rejected(Rejection::Unavailable {
            reason: "rigged abort: this push dies at its first remote blob import".into(),
            retry_after: None,
        }))
    }
}

/// Asserts the push protocol's reference-order invariant on a remote:
/// every head-tree block the remote holds is closure-complete — its
/// children, the blob bytes its entries name, and the spilled value
/// blocks they reference are all present too. This must hold after ANY
/// prefix of a push, aborted pushes included: it is what entitles a
/// later pusher to prune a whole subtree on one positive existence
/// probe. The head is walked as `subject`'s tree (the pusher's archive,
/// optionally hydrating through a source remote), never trusting the
/// remote under test for its own audit.
#[cfg(not(feature = "web-integration-tests"))]
async fn assert_remote_closure_complete(
    operator: &Peer<VolatileSpace, dialog_peer::Session>,
    subject: Subject,
    head: NodeHash,
    remote: &ConnectedReplica,
) -> Result<()> {
    // Walk the head tree, collecting per node: its hash, its children,
    // and the blob/spill references its entries carry (stored entries in
    // a segment, buffered ops in an index node — both are bytes of the
    // node that holds them).
    let storage = operator;
    let tree = Index::at(subject, head);
    let mut nodes: Vec<(NodeHash, Vec<NodeHash>, Vec<ShipmentRef>)> = Vec::new();
    let visits = tree.traverse_available(&storage);
    futures_util::pin_mut!(visits);
    while let Some(visit) = visits.next().await {
        let Visit::Present(node) = visit? else {
            panic!("the audit walk must reach every block of the head");
        };
        let children = match node.body() {
            NodeBody::Index(body) => body.links()?.into_iter().map(|link| link.node).collect(),
            NodeBody::Segment(_) => Vec::new(),
        };
        let mut entries: Vec<(Key, State<Datum>)> = Vec::new();
        match node.body() {
            NodeBody::Segment(segment) => {
                segment.for_each_entry::<Key, _>(|key, value| {
                    entries.push((Key::from(key.to_vec()), into_owned(value)?));
                    Ok(())
                })?;
            }
            NodeBody::Index(body) => {
                for entry in body.all_novelty::<Key>()? {
                    if let NoveltyOp::Assert(value) = entry.op {
                        entries.push((Key::from(entry.key), value));
                    }
                }
            }
        }
        let mut references = Vec::new();
        for (key, value) in entries {
            if let Some(reference) = shipment_ref(&key, &value, false)? {
                references.push(reference);
            }
        }
        nodes.push((node.hash().clone(), children, references));
    }

    // Probe the remote once per block.
    let address = remote.address();
    let mut present: HashSet<NodeHash> = HashSet::new();
    for (hash, _, _) in &nodes {
        let found: Option<Vec<u8>> = address
            .subject
            .clone()
            .reader()
            .archive()
            .catalog("index")
            .get(hash.clone())
            .fork(&address.address)
            .perform(operator)
            .await?;
        if found.is_some() {
            present.insert(hash.clone());
        }
    }

    // The invariant: presence implies the presence of everything
    // referenced.
    for (hash, children, references) in &nodes {
        if !present.contains(hash) {
            continue;
        }
        for child in children {
            assert!(
                present.contains(child),
                "closure violated: node {hash} is on the remote but its \
                 child {child} is not — an aborted push left residue that \
                 poisons existence probes"
            );
        }
        for reference in references {
            match reference {
                ShipmentRef::BlobAdded {
                    hash: blob_hash, ..
                } => {
                    let digest = NodeHash::from(*blob_hash);
                    let probe = address
                        .subject
                        .clone()
                        .reader()
                        .archive()
                        .blob()
                        .read(digest.clone())
                        .fork(address.site())
                        .perform(operator)
                        .await;
                    let on_remote = match probe {
                        Ok(_) => true,
                        Err(BlobError::NotFound(_)) => false,
                        Err(error) => return Err(error.into()),
                    };
                    assert!(
                        on_remote,
                        "closure violated: node {hash} is on the remote but \
                         blob {digest} its entries name is not — an aborted \
                         push left residue that poisons existence probes"
                    );
                }
                ShipmentRef::SpilledValue(reference) => {
                    let reference = NodeHash::from(*reference);
                    let probe = address
                        .subject
                        .clone()
                        .reader()
                        .archive()
                        .blob()
                        .read(reference.clone())
                        .fork(address.site())
                        .perform(operator)
                        .await;
                    let on_remote = match probe {
                        Ok(_) => true,
                        Err(BlobError::NotFound(_)) => false,
                        Err(error) => return Err(error.into()),
                    };
                    assert!(
                        on_remote,
                        "closure violated: node {hash} is on the remote but \
                         spilled value {reference} is not"
                    );
                }
                ShipmentRef::BlobRemoved(_) => {}
            }
        }
    }
    Ok(())
}

/// An aborted push must leave the target closure-complete — the
/// steady-state (sole remote) shape.
///
/// The push protocol writes in reference order: blob bytes and spilled
/// values, then by-reference subtrees, then held novelty children before
/// parents, then the revision. A push that uploaded its tree nodes FIRST
/// and died at the blob transfer would leave the remote holding nodes
/// whose blobs it lacks; that residue is unreachable today (the revision
/// was never published), but the moment another device pushes
/// overlapping content it probes those nodes, prunes on the hit, skips
/// the blobs, and publishes — a head the remote cannot serve. Pinned
/// here at the source: no prefix of a push may leave a present block
/// with an absent referent.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_leaves_an_aborted_push_closure_complete(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (repo, branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "abort-closure").await?;

    let facts: Vec<_> = (0..60)
        .map(|i| {
            Instruction::Assert(
                Fact {
                    the: "user/name".parse().expect("valid attribute"),
                    of: format!("user:{i}").parse().expect("valid entity"),
                    is: Value::String(format!("resident-{i}")),
                },
                dialog_corpus::Cardinality::Many,
            )
        })
        .collect();
    branch
        .commit(stream::iter(facts))
        .perform(&operator)
        .await?;
    let blob_bytes = b"closure-pinned blob".repeat(64).to_vec();
    Blob::import(stream::iter(vec![Ok(blob_bytes)]))
        .write(branch.blobs())
        .perform(&operator)
        .await?;

    let rigged = AbortOnRemoteBlobImport {
        inner: operator.clone(),
    };
    let aborted = branch.push().perform(&rigged).await;
    assert!(
        aborted.is_err(),
        "the rigged push must abort at the blob import"
    );

    let origin = contact("origin")
        .connect()
        .repository(repo.did())
        .open()
        .perform(&operator)
        .await?;
    let head = NodeHash::from(*branch.revision().expect("committed").tree.hash());
    assert_remote_closure_complete(&operator, branch.subject(), head, &origin).await?;

    Ok(())
}

/// An aborted push must leave the target closure-complete — the
/// N-remote bridge shape, which additionally exercises the ordering
/// between held novelty and the by-reference frontier.
///
/// The bridge device holds only what its own commit minted; the adopted
/// bulk (including a blob) is by reference from remote A. Its held
/// nodes reference the adopted subtree roots as children, so uploading
/// held novelty before forwarding the frontier would leave parents on B
/// whose children never arrived when the transfer dies — exactly the
/// probe-poisoning residue. The rig kills the push at the first blob
/// import; whatever landed on B must still be closure-complete.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_leaves_an_aborted_bridge_push_closure_complete(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Remote A: history plus a blob, from the authoring device.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "abort-bridge-a").await?;
    for batch in 0..3 {
        let facts: Vec<_> = (0..60)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{batch}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{batch}-{i}")),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        alice_branch
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }
    let blob_bytes = b"bridge blob".repeat(128).to_vec();
    Blob::import(stream::iter(vec![Ok(blob_bytes)]))
        .write(alice_branch.blobs())
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    // The bridge device: adopts A's head by reference, commits its own
    // fact on top (held novelty whose children are by-reference roots).
    let b_address = S3Address {
        bucket: format!("{}-second", s3.bucket),
        ..s3.clone()
    };
    profile
        .secrets()
        .site(s3_site_address(&b_address))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let bridge_repo = profile
        .space(unique_name("abort-bridge"))
        .open()
        .perform(&operator)
        .await?;
    let origin_a = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let origin_b = connect(
        "mirror",
        s3_site_address(&b_address),
        alice_repo.did(),
        &operator,
    )
    .await?;
    let bridge_branch = bridge_repo.branch("main").open().perform(&operator).await?;
    let remote_a = origin_a.branch("main").open().perform(&operator).await?;
    bridge_branch
        .set_upstream(remote_a)
        .perform(&operator)
        .await?;
    bridge_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .expect("head adopted from A");
    bridge_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bridge".parse()?,
                is: Value::String("Bridge".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    // The rigged push to B dies when the adopted blob would cross.
    let remote_b = origin_b.branch("main").open().perform(&operator).await?;
    let rigged = AbortOnRemoteBlobImport {
        inner: operator.clone(),
    };
    let aborted = bridge_branch.push().to(&remote_b).perform(&rigged).await;
    assert!(
        aborted.is_err(),
        "the rigged bridge push must abort at the blob import"
    );

    // Audit B against the full head, hydrating the walk through A (the
    // bridge holds the adopted region only by reference).
    let head = NodeHash::from(*bridge_branch.revision().expect("committed").tree.hash());
    assert_remote_closure_complete(&operator, bridge_branch.subject(), head, &origin_b).await?;

    Ok(())
}

/// Content adopted through a LOCAL upstream must still be forwarded to
/// a remote that lacks it.
///
/// The laundering shape: branch `backup` tracks remote A and adopts its
/// head by root; branch `main` pulls from local `backup` — same archive,
/// zero reads — so `main`'s head holds content whose provenance no entry
/// of `main`'s own upstream set names. Attribution that stops at the
/// local entry concludes the push target already has everything held by
/// reference, skips forwarding, and publishes a head the target cannot
/// serve. Attribution must resolve local upstreams transitively: the
/// content's remotes are `backup`'s remotes.
#[dialog_common::test]
async fn it_forwards_content_adopted_through_a_local_upstream(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Remote A: history from the authoring device.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "launder-a").await?;
    for batch in 0..3 {
        let facts: Vec<_> = (0..60)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{batch}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{batch}-{i}")),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        alice_branch
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }
    alice_branch.push().perform(&operator).await?;

    // The device: `backup` adopts from A by root; `main` adopts from
    // local `backup`. Neither pull reads a block, so `main`'s archive
    // holds the whole head by reference and `main`'s upstream set names
    // only the local branch.
    let b_address = S3Address {
        bucket: format!("{}-second", s3.bucket),
        ..s3.clone()
    };
    profile
        .secrets()
        .site(s3_site_address(&b_address))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let device_repo = profile
        .space(unique_name("launder-device"))
        .open()
        .perform(&operator)
        .await?;
    let origin_a = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let origin_b = connect(
        "mirror",
        s3_site_address(&b_address),
        alice_repo.did(),
        &operator,
    )
    .await?;
    let backup = device_repo
        .branch("backup")
        .open()
        .perform(&operator)
        .await?;
    let remote_a = origin_a.branch("main").open().perform(&operator).await?;
    backup.set_upstream(remote_a).perform(&operator).await?;
    backup
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .expect("backup adopts from A");
    let main = device_repo.branch("main").open().perform(&operator).await?;
    main.pull(crate::Download::MinimalRanges)
        .from(&backup)
        .perform(&operator)
        .await?
        .expect("main adopts from local backup");

    // Push main to B: everything is by reference and nothing in main's
    // own upstream set names A — the forward must happen anyway.
    let remote_b = origin_b.branch("main").open().perform(&operator).await?;
    let pushed = main.push().to(&remote_b).perform(&operator).await?;
    assert!(
        pushed.is_some(),
        "the push through the local-upstream provenance lands"
    );

    // A replica that has only ever heard of B reads the full history.
    let reader_repo = profile
        .space(unique_name("launder-reader"))
        .open()
        .perform(&operator)
        .await?;
    let reader_origin = connect(
        "origin",
        s3_site_address(&b_address),
        alice_repo.did(),
        &operator,
    )
    .await?;
    let reader_branch = reader_repo.branch("main").open().perform(&operator).await?;
    let reader_remote = reader_origin
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    reader_branch
        .set_upstream(reader_remote)
        .perform(&operator)
        .await?;
    reader_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?
        .expect("reader adopts from B");
    let names: Vec<_> = reader_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        names.len(),
        180,
        "every fact adopted through the local upstream reads from B"
    );

    Ok(())
}

#[dialog_common::test]
async fn it_two_party_convergence(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Alice commits and pushes
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "conv-alice").await?;

    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    alice_branch.push().perform(&operator).await?;

    // Bob sets up repo pointing at same remote subject
    let bob_repo = profile
        .space(unique_name("conv-bob"))
        .open()
        .perform(&operator)
        .await?;

    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;

    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // Bob pulls Alice's changes
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Bob commits his own fact
    bob_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    // Bob pushes
    bob_branch.push().perform(&operator).await?;

    // Alice pulls Bob's changes
    alice_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Both should have both facts
    let alice_results: Vec<_> = alice_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    let bob_results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(
        alice_results.len(),
        2,
        "Alice should have both facts after pull"
    );
    assert_eq!(
        bob_results.len(),
        2,
        "Bob should have both facts after push"
    );

    Ok(())
}

// UCAN integration tests

use dialog_remote_ucan::UcanAddress;
use dialog_remote_ucan_s3::helpers::UcanS3Address;

/// The login flow: the ACCOUNT repository is the durable home of
/// delegations, and a device regains access by pulling it. A space
/// delegates to the account; the account's access branch (holding that
/// grant) is pushed to the access service. A device profile "logs in":
/// it retains the account-to-profile powerline locally, adds the account
/// as the upstream of its own access branch, and pulls. The pull adopts
/// the account's delegation records by reference; the prove then reads
/// them like any other read, replicating record blocks and envelope
/// bytes on demand through the walk's reach (each fetch authorized by
/// the retained powerline plus the in-memory session — proofs that are
/// already local). The chain proved is the three-hop ladder: space to
/// account (pulled), account to profile (retained at login), profile to
/// operator (in-memory session). No explicit download: this test pins
/// that proving works on-demand right after a bare pull.
#[dialog_common::test]
async fn it_regains_access_by_pulling_the_account(ucan: UcanS3Address) -> Result<()> {
    use dialog_capability::access::{
        Access as AccessAttenuation, Proof as _, Prove, Retain, TimeRange,
    };
    use dialog_credentials::{Credential as RawCredential, Ed25519Signer, SignerCredential};
    use dialog_effects::storage::{LocationExt as _, Storage as StorageFx};
    use dialog_ucan::{Parameters, Scope, Ucan, UcanDelegation};
    use dialog_ucan_core::command::Command as UcanCommand;
    use dialog_ucan_core::subject::Subject as UcanSubject;
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal as _;

    let ucan_site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // --- The account: its own identity, its own repository, the durable
    // home of delegations. ---
    let account_storage = test_storage().await;
    let account_signer = Ed25519Signer::generate().await?;
    let account_name = unique_name("account");
    StorageFx::profile(account_name.clone())
        .create(RawCredential::Signer(SignerCredential::from(
            account_signer.clone(),
        )))
        .perform(&account_storage)
        .await?;
    let account_profile = {
        // The storage keeps the account's space as its verifier; the key
        // is the signer the test holds.
        let credential = SignerCredential::from(account_signer.clone());
        Peer::new(credential.clone())
            .with(account_storage.clone())
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .await?
    };
    let account_operator = account_profile
        .session(b"account-device")
        .space(account_profile.state())
        .allow(Subject::any())
        .await?;

    // A space grants the ACCOUNT (not a profile): the durable direction,
    // so a compromised device profile cannot cost the access.
    let space = Ed25519Signer::generate().await?;
    let space_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(space.clone()))
        .audience(&account_signer)
        .subject(UcanSubject::Specific(space.did()))
        .command(vec!["storage".to_string()])
        .try_build()
        .await?;
    Subject::from(account_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(space_grant),
        )))
        .perform(&account_operator)
        .await?;

    // Publish the account's access branch to the access service.
    let account_repo = crate::Repository::from(account_profile.credential().clone());
    let account_origin = connect(
        "origin",
        ucan_site.clone(),
        account_repo.did(),
        &account_operator,
    )
    .await?;
    let account_branch = account_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    let account_remote_branch = account_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    account_branch
        .set_upstream(account_remote_branch)
        .perform(&account_operator)
        .await?;
    assert!(
        account_branch
            .push()
            .perform(&account_operator)
            .await?
            .is_some()
    );

    // --- The device: fresh profile and operator. "Login" retains the
    // account-to-profile powerline locally (handed over out of band) and
    // points the profile's access branch at the account. ---
    let device_storage = test_storage().await;
    let device_profile = open_peer(
        device_storage.clone(),
        Location::profile(unique_name("device")),
    )
    .await?;
    let device_operator = device_profile
        .session(b"device")
        .space(device_profile.state())
        .allow(Subject::any())
        .await?;

    let login_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(account_signer.clone()))
        .audience(&device_profile.did())
        .subject(UcanSubject::Any)
        .command(vec![])
        .try_build()
        .await?;
    Subject::from(device_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(login_grant),
        )))
        .perform(&device_operator)
        .await?;

    let device_repo = crate::Repository::from(device_profile.credential().clone());
    let device_origin = connect(
        "account",
        ucan_site,
        account_profile.did(),
        &device_operator,
    )
    .await?;
    let device_branch = device_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    let device_remote_branch = device_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    device_branch
        .set_upstream(device_remote_branch)
        .perform(&device_operator)
        .await?;

    // The pull IS the login's data path: authorized by the retained
    // powerline plus the in-memory session, it adopts the account's
    // delegation records and hydrates their envelopes.
    assert!(
        device_branch
            .pull(crate::Download::MinimalRanges)
            .perform(&device_operator)
            .await?
            .is_some(),
        "the login pull adopts the account's delegations"
    );

    // The device now proves access to the space through the full ladder:
    // space -> account (pulled), account -> profile (login), profile ->
    // operator (session).
    let mut claim = Prove::<Ucan>::new(
        device_operator.did(),
        Scope {
            subject: UcanSubject::Specific(space.did()),
            command: UcanCommand(vec!["storage".to_string()]),
            parameters: Parameters::default(),
        },
    );
    claim.duration = TimeRange::unbounded();
    let proof = Subject::from(device_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(claim)
        .perform(&device_operator)
        .await?;
    assert_eq!(
        proof.proofs().len(),
        3,
        "space -> account -> profile -> operator"
    );

    Ok(())
}

/// The embedder's eager form of the login pull: `pull(Download::Everything)`
/// materializes the adopted head locally — every delegation record
/// block and envelope blob — before any prove runs. Pinned by reading
/// an envelope's bytes straight from the device's local blob provider,
/// with no remote reach in the environment: only a download could have
/// put them there, since a bare pull adopts by reference and envelope
/// bytes otherwise replicate on first read.
#[dialog_common::test]
async fn it_downloads_the_account_branch_on_login(ucan: UcanS3Address) -> Result<()> {
    use dialog_capability::access::{Access as AccessAttenuation, Retain};
    use dialog_credentials::{Credential as RawCredential, Ed25519Signer, SignerCredential};
    use dialog_effects::archive::prelude::ArchiveExt as _;
    use dialog_effects::storage::{LocationExt as _, Storage as StorageFx};
    use dialog_ucan::{Ucan, UcanDelegation};
    use dialog_ucan_core::subject::Subject as UcanSubject;
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal as _;
    use futures_util::StreamExt as _;

    let ucan_site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // The account, holding a space's grant in its pushed access branch.
    let account_storage = test_storage().await;
    let account_signer = Ed25519Signer::generate().await?;
    let account_name = unique_name("account");
    StorageFx::profile(account_name.clone())
        .create(RawCredential::Signer(SignerCredential::from(
            account_signer.clone(),
        )))
        .perform(&account_storage)
        .await?;
    let account_profile = {
        // The storage keeps the account's space as its verifier; the key
        // is the signer the test holds.
        let credential = SignerCredential::from(account_signer.clone());
        Peer::new(credential.clone())
            .with(account_storage.clone())
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .await?
    };
    let account_operator = account_profile
        .session(b"account-device")
        .space(account_profile.state())
        .allow(Subject::any())
        .await?;
    let space = Ed25519Signer::generate().await?;
    let space_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(space.clone()))
        .audience(&account_signer)
        .subject(UcanSubject::Specific(space.did()))
        .command(vec!["storage".to_string()])
        .try_build()
        .await?;
    Subject::from(account_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(space_grant),
        )))
        .perform(&account_operator)
        .await?;
    let account_repo = crate::Repository::from(account_profile.credential().clone());
    let account_origin = connect(
        "origin",
        ucan_site.clone(),
        account_repo.did(),
        &account_operator,
    )
    .await?;
    let account_branch = account_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    let account_remote_branch = account_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    account_branch
        .set_upstream(account_remote_branch)
        .perform(&account_operator)
        .await?;
    assert!(
        account_branch
            .push()
            .perform(&account_operator)
            .await?
            .is_some()
    );

    // The device logs in: retain the powerline, point at the account,
    // pull WITH download.
    let device_storage = test_storage().await;
    let device_profile = open_peer(
        device_storage.clone(),
        Location::profile(unique_name("device")),
    )
    .await?;
    let device_operator = device_profile
        .session(b"device")
        .space(device_profile.state())
        .allow(Subject::any())
        .await?;
    let login_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(account_signer.clone()))
        .audience(&device_profile.did())
        .subject(UcanSubject::Any)
        .command(vec![])
        .try_build()
        .await?;
    Subject::from(device_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(login_grant),
        )))
        .perform(&device_operator)
        .await?;
    let device_repo = crate::Repository::from(device_profile.credential().clone());
    let device_origin = connect(
        "account",
        ucan_site,
        account_profile.did(),
        &device_operator,
    )
    .await?;
    let device_branch = device_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    let device_remote_branch = device_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    device_branch
        .set_upstream(device_remote_branch)
        .perform(&device_operator)
        .await?;
    assert!(
        device_branch
            .pull(crate::Download::Everything)
            .perform(&device_operator)
            .await?
            .is_some(),
        "the login pull adopts the account's delegations"
    );

    // Every retained delegation's envelope must now be readable from the
    // device's LOCAL blob provider — no remote reach in this env.
    use dialog_corpus::Selector;
    let store = &device_operator;
    let facts: Vec<_> = crate::Select::new(
        &device_branch,
        Selector::new().the(crate::DELEGATION_AUDIENCE.parse().unwrap()),
    )
    .execute(store)
    .await?
    .collect()
    .await;
    assert_eq!(
        facts.len(),
        3,
        "the device's own onboarding delegation, the powerline and the space grant"
    );
    for fact in facts {
        let fact = fact?.to_owned()?;
        let digest = fact
            .of
            .blob_hash()
            .expect("delegation entities are blob entities");
        let mut reader = device_branch
            .subject()
            .reader()
            .archive()
            .blob()
            .read(digest)
            .perform(&device_storage)
            .await?;
        let mut bytes = 0;
        while let Some(chunk) = reader.next().await? {
            bytes += chunk.len();
        }
        assert!(bytes > 0, "the envelope's bytes are local after download");
    }

    Ok(())
}

/// The upgrade path, end to end over the access service and local S3:
/// a delegation sitting in the LEGACY certificate store (as an old
/// install left it) no longer authorizes anything — the operator serves
/// proofs from the access branch only — so resolving the remote branch
/// revision fails. `profile.access().migrate()` moves the delegation
/// into the branch and drains the legacy store; an operator built after
/// the migration (migrate before build: the access branch is opened at
/// build time) resolves the remote branch revision through the migrated
/// credentials.
#[dialog_common::test]
async fn it_authorizes_via_migrated_credentials(ucan: UcanS3Address) -> Result<()> {
    use crate::MigrateAccess as _;
    use dialog_capability::access::{Access as AccessAttenuation, Export, Retain};
    use dialog_ucan::Ucan;

    // --- Alice: repo, ownership, UCAN remote, initial push. ---
    let (alice_operator, alice_profile) = test_session_with_peer().await;
    let alice_repo = alice_profile
        .space(unique_name("migrate-alice"))
        .create()
        .perform(&alice_operator)
        .await?;
    let ownership = alice_repo
        .access()
        .claim(&alice_repo)
        .delegate(alice_profile.did())
        .perform(&alice_operator)
        .await?;
    alice_profile
        .access()
        .save(ownership)
        .perform(&alice_operator)
        .await?;

    let ucan_site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));
    let alice_origin = connect(
        "origin",
        ucan_site.clone(),
        alice_repo.did(),
        &alice_operator,
    )
    .await?;
    let alice_branch = alice_repo
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    let remote_branch = alice_origin
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    alice_branch
        .set_upstream(remote_branch)
        .perform(&alice_operator)
        .await?;
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&alice_operator)
        .await?;
    alice_branch.push().perform(&alice_operator).await?;

    // --- Bob: the delegation lands in his LEGACY certificate store, the
    // way an old install left it (storage-routed, not through the
    // operator). ---
    let bob_storage = test_storage().await;
    let bob_profile = open_peer(
        bob_storage.clone(),
        Location::profile(unique_name("migrate-bob")),
    )
    .await?;
    let delegation_to_bob = alice_profile
        .access()
        .claim(&alice_repo)
        .delegate(bob_profile.did())
        .perform(&alice_operator)
        .await?;
    Subject::from(bob_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(delegation_to_bob))
        .perform(&bob_storage)
        .await?;

    let bob_operator = bob_profile
        .session(b"test")
        .space(bob_profile.state())
        .allow(Subject::any())
        .await?;
    let bob_repo = bob_profile
        .space(unique_name("migrate-bob-repo"))
        .open()
        .perform(&bob_operator)
        .await?;
    let bob_origin = connect("origin", ucan_site, alice_repo.did(), &bob_operator).await?;
    let bob_branch = bob_repo
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    let remote_branch = bob_origin
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&bob_operator)
        .await?;

    // A legacy-store delegation authorizes nothing: resolving the remote
    // branch revision refuses.
    let refused = bob_branch.fetch().perform(&bob_operator).await;
    assert!(
        refused.is_err(),
        "the legacy store must not authorize: {:?}",
        refused.is_ok()
    );

    // Migrate: the delegation moves into Bob's access branch and the
    // legacy store drains.
    let retained = bob_profile.access().migrate().perform(&bob_storage).await?;
    assert!(!retained.is_empty(), "the delegation chain migrated");
    let remaining = Subject::from(bob_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Export::<Ucan>::new())
        .perform(&bob_storage)
        .await?;
    assert!(
        remaining.is_empty(),
        "the legacy store drained: {} left",
        remaining.len()
    );

    // Migrate before build: the operator opens its access branch at
    // build time, so the post-migration operator sees the migrated
    // credentials. Resolving the remote branch revision now succeeds.
    let bob_operator = bob_profile
        .session(b"test")
        .space(bob_profile.state())
        .allow(Subject::any())
        .await?;
    let fetched = bob_branch
        .fetch()
        .perform(&bob_operator)
        .await?
        .into_iter()
        .next()
        .and_then(|fetched| fetched.revision);
    assert!(
        fetched.is_some(),
        "the migrated credentials authorize the resolve"
    );

    // And the full pull works: Bob reads Alice's data.
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&bob_operator)
        .await?;
    let facts: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&bob_operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(facts.len(), 1, "Bob reads Alice's data after migration");

    Ok(())
}

#[dialog_common::test]
async fn it_collaborates_via_ucan_delegation(ucan: UcanS3Address) -> Result<()> {
    // Alice: create profile, operator, repo
    let (alice_operator, alice_profile) = test_session_with_peer().await;
    let alice_repo = alice_profile
        .space(unique_name("collab-alice"))
        .create()
        .perform(&alice_operator)
        .await?;

    // Delegate repo ownership to Alice's profile
    let alice_access = alice_repo.access();
    let ownership_chain = alice_access
        .claim(&alice_repo)
        .delegate(alice_profile.did())
        .perform(&alice_operator)
        .await?;
    alice_profile
        .access()
        .save(ownership_chain)
        .perform(&alice_operator)
        .await?;

    // Set up UCAN remote on Alice's repo
    let ucan_site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));
    let alice_origin = connect(
        "origin",
        ucan_site.clone(),
        alice_repo.did(),
        &alice_operator,
    )
    .await?;

    let alice_branch = alice_repo
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    let remote_branch = alice_origin
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    alice_branch
        .set_upstream(remote_branch)
        .perform(&alice_operator)
        .await?;

    // Alice commits and pushes initial data
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&alice_operator)
        .await?;

    alice_branch.push().perform(&alice_operator).await?;

    // Bob: create profile, operator
    let (bob_operator, bob_profile) = test_session_with_peer().await;

    // Alice delegates repo access to Bob's profile
    let delegation_to_bob = alice_profile
        .access()
        .claim(&alice_repo)
        .delegate(bob_profile.did())
        .perform(&alice_operator)
        .await?;

    // Bob saves the delegation chain under his profile
    bob_profile
        .access()
        .save(delegation_to_bob)
        .perform(&bob_operator)
        .await?;

    // Bob creates his own repo (different DID) and adds Alice's remote
    let bob_repo = bob_profile
        .space(unique_name("collab-bob"))
        .open()
        .perform(&bob_operator)
        .await?;

    let bob_origin = connect("origin", ucan_site, alice_repo.did(), &bob_operator).await?;

    let bob_branch = bob_repo
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    let remote_branch = bob_origin
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&bob_operator)
        .await?;

    // Bob pulls Alice's data
    let pull_result = bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&bob_operator)
        .await?;
    assert!(pull_result.is_some(), "Bob should pull Alice's data");

    // Verify Bob has Alice's fact
    let bob_results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&bob_operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(bob_results.len(), 1, "Bob should have Alice's fact");

    // Bob commits his own change
    bob_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&bob_operator)
        .await?;

    // Bob pushes
    let push_result = bob_branch.push().perform(&bob_operator).await?;
    assert!(push_result.is_some(), "Bob should push successfully");

    // Alice pulls Bob's changes
    let alice_pull = alice_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&alice_operator)
        .await?;
    assert!(alice_pull.is_some(), "Alice should pull Bob's changes");

    // Alice should have both facts
    let alice_results: Vec<_> = alice_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&alice_operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        alice_results.len(),
        2,
        "Alice should have both facts after pulling Bob's changes"
    );

    Ok(())
}

/// Push and pull via UCAN access service.
#[dialog_common::test]
async fn it_pushes_and_pulls_via_ucan(ucan: UcanS3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Create repo and delegate ownership to the profile
    let repo = profile
        .space(unique_name("ucan-repo"))
        .create()
        .perform(&operator)
        .await?;

    let repo_access = repo.access();
    let chain = repo_access
        .claim(&repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;

    // Set up UCAN remote
    let origin = connect(
        "origin",
        SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url)),
        repo.did(),
        &operator,
    )
    .await?;

    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // Commit and push via UCAN
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:ucan-test".parse()?,
                is: Value::String("UCAN User".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    let push_result = branch.push().perform(&operator).await?;
    assert!(push_result.is_some(), "UCAN push should succeed");

    // Pull should find no changes (just pushed)
    let pull_result = branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    assert!(pull_result.is_none(), "pull after push should return None");

    // Verify data survives select
    let results: Vec<_> = branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(results.len(), 1, "should have the pushed fact");
    assert_eq!(results[0].is, Value::String("UCAN User".into()));

    Ok(())
}

/// Query an empty local replica. Data replicates on demand from the
/// remote. After removing the upstream, data is still available locally.
#[dialog_common::test]
async fn it_replicates_on_demand_and_caches_locally(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Alice: create repo, commit data, push to remote
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "replicate-alice").await?;

    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;
    let alice_revision = alice_branch.revision().expect("should have revision");

    // Bob: empty repo pointing at Alice's remote
    let bob_repo = profile
        .space(unique_name("replicate-bob"))
        .open()
        .perform(&operator)
        .await?;

    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;

    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;

    // Set Bob's revision to Alice's without pulling blocks
    bob_branch.reset(alice_revision).perform(&operator).await?;

    // Without any remote upstream tracked there is nothing to fall back
    // to, so reads of the unreplicated tree fail. (Upstreams accumulate —
    // `set_upstream` re-points the default but keeps tracking the rest —
    // so this check must run before the remote is ever tracked.)
    let no_remote_result = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await;
    assert!(
        no_remote_result.is_err(),
        "select should fail without remote when blocks aren't local"
    );

    // Track the remote so fallback can reach it
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // Now query replicates tree blocks on demand from the remote
    let results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(results.len(), 1, "should replicate and find Alice's data");
    assert_eq!(results[0].is, Value::String("Alice".into()));

    // Remove upstream (simulates remote going away) by pointing
    // at a non-existent local branch instead
    let nowhere = bob_repo.branch("nowhere").open().perform(&operator).await?;
    bob_branch.set_upstream(&nowhere).perform(&operator).await?;

    // Query again with no remote. Data should be cached locally.
    let cached_results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(
        cached_results.len(),
        1,
        "data should be available from local cache"
    );
    assert_eq!(cached_results[0].is, Value::String("Alice".into()));

    Ok(())
}

/// Delegate repo to profile, push data to S3, pull from a new operator.
#[dialog_common::test]
async fn it_delegates_and_pushes_to_s3(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = profile
        .space(unique_name("deleg-push"))
        .create()
        .perform(&operator)
        .await?;

    // Delegate repo ownership to the profile
    let chain = repo
        .access()
        .claim(&repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;

    // Save S3 credentials and set up remote
    let site_address = s3_site_address(&s3);
    let authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
    profile
        .secrets()
        .site(&site_address)
        .save(authorization)
        .perform(&profile)
        .await?;

    let origin = connect("origin", site_address, repo.did(), &operator).await?;

    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // Commit and push
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:delegated".parse()?,
                is: Value::String("Delegated Push".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;

    let result = branch.push().perform(&operator).await?;
    assert!(result.is_some(), "push with delegation should succeed");

    Ok(())
}

/// Alice delegates, pushes to S3; Bob pulls and verifies data arrived.
#[dialog_common::test]
async fn it_delegates_pushes_and_pulls_via_s3(s3: S3Address) -> Result<()> {
    let (alice_operator, alice_profile) = test_session_with_peer().await;
    let alice_repo = alice_profile
        .space(unique_name("deleg-pull-a"))
        .create()
        .perform(&alice_operator)
        .await?;

    // Delegate repo to Alice's profile
    let chain = alice_repo
        .access()
        .claim(&alice_repo)
        .delegate(alice_profile.did())
        .perform(&alice_operator)
        .await?;
    alice_profile
        .access()
        .save(chain)
        .perform(&alice_operator)
        .await?;

    // Save S3 credentials for Alice and set up remote
    let site_address = s3_site_address(&s3);
    let authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
    alice_profile
        .secrets()
        .site(&site_address)
        .save(authorization)
        .perform(&alice_profile)
        .await?;

    let alice_origin = connect("origin", site_address, alice_repo.did(), &alice_operator).await?;

    let alice_branch = alice_repo
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    let remote_branch = alice_origin
        .branch("main")
        .open()
        .perform(&alice_operator)
        .await?;
    alice_branch
        .set_upstream(remote_branch)
        .perform(&alice_operator)
        .await?;

    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice Delegated".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&alice_operator)
        .await?;

    let push_result = alice_branch.push().perform(&alice_operator).await?;
    assert!(push_result.is_some(), "push should succeed");

    // Bob: fresh operator pulls from the same S3 remote
    let (bob_operator, bob_profile) = test_session_with_peer().await;
    let bob_repo = bob_profile
        .space(unique_name("deleg-pull-b"))
        .open()
        .perform(&bob_operator)
        .await?;

    // Save S3 credentials for Bob
    let bob_site_address = s3_site_address(&s3);
    let bob_authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
    bob_profile
        .secrets()
        .site(&bob_site_address)
        .save(bob_authorization)
        .perform(&bob_profile)
        .await?;

    let bob_origin = connect("origin", bob_site_address, alice_repo.did(), &bob_operator).await?;

    let bob_branch = bob_repo
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    let remote_branch = bob_origin
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&bob_operator)
        .await?;

    let pull_result = bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&bob_operator)
        .await?;
    assert!(pull_result.is_some(), "pull should find Alice's data");

    let results: Vec<_> = bob_branch
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&bob_operator)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;

    assert_eq!(results.len(), 1, "should have Alice's fact");
    assert_eq!(results[0].is, Value::String("Alice Delegated".into()));

    Ok(())
}

// `Snapshot::export` reads what the local store holds. `download` is the
// difference between "whatever is here" and "all of it": it routes reads
// through the branch's upstream, so a replica that has only ever seen the
// head can still export the revision whole.
//
// Site A commits and pushes; site B learns the revision but never pulls
// its content, so B's store is empty of everything the revision reaches.
// Exporting from B without `download` reaches nothing; with it, the same
// export produces the same content A holds.
/// Drain an export, counting what it produced.
async fn drain(
    items: impl futures_util::Stream<Item = Result<Item, SnapshotError>>,
) -> Result<(usize, usize)> {
    let (mut blocks, mut blobs) = (0usize, 0usize);
    futures_util::pin_mut!(items);
    while let Some(item) = items.next().await {
        match item? {
            Item::Block(_) => blocks += 1,
            Item::Blob { mut chunks, .. } => {
                // Drain the reader so the bytes are really fetched, not
                // merely announced.
                while chunks.next().await?.is_some() {}
                blobs += 1;
            }
        }
    }
    Ok((blocks, blobs))
}

#[dialog_common::test]
async fn it_downloads_missing_content_when_the_reach_asks_for_it(s3: S3Address) -> Result<()> {
    // --- Site A: commit content and push it to the remote. ---
    let (operator_a, profile_a) = test_session_with_peer().await;
    let (repo_a, branch_a) =
        setup_repo_with_s3_remote(&operator_a, &profile_a, &s3, "reach-a").await?;

    let facts = vec![Instruction::Assert(
        Fact {
            the: "document/body".parse()?,
            of: "document:one".parse()?,
            is: Value::String("downloaded on demand".repeat(64)),
        },
        dialog_corpus::Cardinality::Many,
    )];
    branch_a
        .commit(stream::iter(facts))
        .perform(&operator_a)
        .await?;

    // A blob rides along so the reach is exercised on BOTH channels:
    // blocks hydrate through the archive index, blob bytes through the
    // blob store, and each has its own read path to the remote.
    let blob_bytes = b"downloaded on demand".repeat(512);
    Blob::import(stream::iter(vec![Ok(blob_bytes.clone())]))
        .write(branch_a.blobs())
        .perform(&operator_a)
        .await?;

    assert!(branch_a.push().perform(&operator_a).await?.is_some());
    let revision = branch_a.revision().expect("site A has a revision");

    let (expected_blocks, expected_blobs) = drain(
        repo_a
            .snapshot(revision.clone())?
            .export()
            .perform(&operator_a),
    )
    .await
    .context("site A must be able to export everything it committed")?;
    assert!(expected_blocks > 0, "site A holds the content locally");
    assert_eq!(expected_blobs, 1, "site A's export carries the blob");

    // --- Site B: same remote, empty local store, head only. ---
    let storage_b = test_storage().await;
    let profile_b = open_peer(storage_b.clone(), Location::profile(unique_name("reach-b"))).await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("reach-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    profile_b
        .secrets()
        .site(s3_site_address(&s3))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", s3_site_address(&s3), repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;

    // Without reaching for the remote, B has nothing to export: the root
    // itself is absent, and everything under it is unreachable.
    let (local_blocks, local_blobs) = drain(
        repo_b
            .snapshot(revision.clone())?
            .export()
            .sparse()
            .perform(&operator_b),
    )
    .await?;
    assert_eq!(
        (local_blocks, local_blobs),
        (0, 0),
        "a replica that never fetched holds none of the revision"
    );

    // With `download`, the same export walks the whole revision, pulling
    // what is missing through the upstream as it goes -- the blob
    // included, which travels its own channel.
    let upstream = contact("origin")
        .connect()
        .repository(repo_a.did())
        .open()
        .perform(&operator_b)
        .await?;
    let (downloaded_blocks, downloaded_blobs) = drain(
        repo_b
            .snapshot(revision.clone())?
            .export()
            .download(upstream)
            .perform(&operator_b),
    )
    .await
    .context("the download reach must fetch what site B lacks instead of failing")?;
    assert_eq!(
        (downloaded_blocks, downloaded_blobs),
        (expected_blocks, expected_blobs),
        "downloading yields the same content the origin holds, blocks and blob alike"
    );

    // And the fetched content was cached locally on the way through, so a
    // plain export now succeeds where it found nothing before.
    let (cached_blocks, cached_blobs) =
        drain(repo_b.snapshot(revision)?.export().perform(&operator_b)).await?;
    assert_eq!(
        (cached_blocks, cached_blobs),
        (expected_blocks, expected_blobs),
        "a downloaded revision stays available locally, the blob included"
    );
    Ok(())
}

/// Spilled-value references a revision's tree carries, read from raw leaf
/// entries -- deliberately independent of the export's own classification,
/// so a test can state what the tree references without trusting the code
/// under test -- split by the region of the referencing key: current (EAV)
/// versus history.
async fn raw_spill_references<C: dialog_varsig::Principal>(
    env: &Peer<VolatileSpace, impl dialog_peer::Mode>,
    repository: &Repository<C>,
    revision: &Revision,
) -> Result<(HashSet<NodeHash>, HashSet<NodeHash>)> {
    let storage = env;
    let tree = Index::at(repository.subject(), NodeHash::from(*revision.tree.hash()));

    let mut current = HashSet::new();
    let mut history = HashSet::new();
    let visits = tree.traverse_available(&storage);
    futures_util::pin_mut!(visits);
    while let Some(visit) = visits.next().await {
        let Visit::Present(node) = visit? else {
            panic!("a pulled replica holds its whole tree");
        };
        let NodeBody::Segment(segment) = node.body() else {
            continue;
        };
        segment.for_each_entry::<Key, _>(|key, value| {
            let key = Key::from(key.to_vec());
            let value: State<Datum> = into_owned(value)?;
            if !matches!(value, State::Added(_)) {
                return Ok(());
            }
            let region = match key.tag() {
                ENTITY_KEY_TAG => &mut current,
                HISTORY_KEY_TAG => &mut history,
                _ => return Ok(()),
            };
            if let Some(reference) = key.value_spill_hash() {
                let reference: [u8; 32] =
                    reference.try_into().expect("a spill reference is 32 bytes");
                region.insert(NodeHash::from(reference));
            }
            Ok(())
        })?;
    }
    Ok((current, history))
}

// A pulled replica references spilled blocks it was never given: pull
// ships tree nodes, not value blocks. Site B pulls a spilled fact,
// commits novelty of its own, then pulls the fact's retraction through a
// real merge -- the shape `Branch::install`'s history scan existed for.
// Wherever the merged tree keeps its reference to the block (today the
// covered claim is physically retained in the current region and screened
// at read time; the merge retires the covered history record instead), a
// complete export must refuse rather than silently omit the block, and a
// `download` export must fetch it: site A pushed it to the shared remote
// when the fact was live.
#[dialog_common::test]
async fn it_downloads_spilled_values_a_pull_never_shipped(s3: S3Address) -> Result<()> {
    // --- Site A: a fact whose value spills, pushed while live. ---
    let (operator_a, profile_a) = test_session_with_peer().await;
    let (repo_a, branch_a) =
        setup_repo_with_s3_remote(&operator_a, &profile_a, &s3, "retire-a").await?;

    let retracted = Fact {
        the: "document/body".parse()?,
        of: "document:retired".parse()?,
        is: Value::String(
            "retired".repeat(dialog_search_tree::Manifest::default().inline_n as usize + 1),
        ),
    };
    branch_a
        .commit(stream::iter(vec![Instruction::Assert(
            retracted.clone(),
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());

    // --- Site B: pull the fact, then advance on its own so the next pull
    // is a real merge rather than a fast-forward adoption. ---
    let storage_b = test_storage().await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("retire-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("retire-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    profile_b
        .secrets()
        .site(s3_site_address(&s3))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", s3_site_address(&s3), repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;
    branch_b
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "note/text".parse()?,
                of: "note:local".parse()?,
                is: Value::String("site B novelty".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_b)
        .await?;

    // --- Site A retracts; site B pulls the retraction through a merge. ---
    branch_a
        .commit(stream::iter(vec![Instruction::Retract(retracted)]))
        .perform(&operator_a)
        .await?;
    assert!(branch_a.push().perform(&operator_a).await?.is_some());
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;
    let revision = branch_b.revision().expect("site B has a merged revision");

    // The fixture holds: the merged tree still references the spilled
    // block from some region -- history reads depend on that -- while
    // B's store does not hold the block itself. The union keeps the
    // assertion true whichever region the merge leaves the reference in.
    let (current, history) = raw_spill_references(&operator_b, &repo_b, &revision).await?;
    let referenced: HashSet<&NodeHash> = current.union(&history).collect();
    assert!(
        !referenced.is_empty(),
        "the merged tree must still reference the spilled value"
    );

    // Without reaching for the remote, a complete export must refuse: it
    // cannot read a spilled value it does not hold, and silently omitting it would
    // only surface at the destination, at read time.
    let refused = drain(
        repo_b
            .snapshot(revision.clone())?
            .export()
            .perform(&operator_b),
    )
    .await;
    assert!(
        refused.is_err(),
        "a complete export must not omit the spilled value it cannot read"
    );

    // With `download`, the export must carry every referenced spilled value
    // as a blob, fetching it through the upstream.
    let upstream = contact("origin")
        .connect()
        .repository(repo_a.did())
        .open()
        .perform(&operator_b)
        .await?;
    let items = repo_b
        .snapshot(revision)?
        .export()
        .download(upstream)
        .perform(&operator_b);
    let mut exported = HashSet::new();
    futures_util::pin_mut!(items);
    while let Some(item) = items.next().await {
        if let Item::Blob { digest, .. } = item? {
            exported.insert(digest);
        }
    }
    for reference in referenced {
        assert!(
            exported.contains(reference),
            "the export must carry the spilled value the tree references: {reference}"
        );
    }
    Ok(())
}

/// A proof walk that has to fetch a node of the access branch must never
/// wait on that fetch's own proof.
///
/// The access branch is what authorization walks, and it is also a
/// synced branch: a head adopted by root can reference nodes the local
/// archive does not hold. The next proof then fetches such a node
/// through the walk's reach, and that fetch is itself proven by a walk
/// over the same branch that needs the same node. Read through one
/// shared node cache, the inner walk joined the outer fetch's
/// single-flight claim and waited on the proof it was itself producing:
/// no I/O, nothing dropped, forever.
///
/// Bounded completion is the property; the outcome is not. An inner
/// proof that resolves from what is local lets the fetch proceed, and
/// one that cannot fails the operation it was proving.
// Native only: the bound is tokio's timer, which has no wasm runtime. Kept
// out of the wasm integration run too, or its native half would provision
// for a wasm half that was never compiled.
#[cfg(all(not(target_arch = "wasm32"), not(feature = "web-integration-tests")))]
#[dialog_common::test]
async fn it_never_waits_on_its_own_fetch_when_the_access_head_ran_ahead_of_the_archive(
    ucan: UcanS3Address,
) -> Result<()> {
    use dialog_capability::access::{Access as AccessAttenuation, Retain};
    use dialog_credentials::{Credential as RawCredential, Ed25519Signer, SignerCredential};
    use dialog_effects::storage::{LocationExt as _, Storage as StorageFx};
    use dialog_ucan::{Ucan, UcanDelegation};
    use dialog_ucan_core::subject::Subject as UcanSubject;
    use dialog_ucan_core::{DelegationBuilder, DelegationChain};
    use dialog_varsig::Principal as _;
    use std::time::Duration;
    use tokio::time::timeout;

    let ucan_site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // The account publishes its access branch, holding one grant, to the
    // access service.
    let account_storage = test_storage().await;
    let account_signer = Ed25519Signer::generate().await?;
    let account_name = unique_name("account");
    StorageFx::profile(account_name.clone())
        .create(RawCredential::Signer(SignerCredential::from(
            account_signer.clone(),
        )))
        .perform(&account_storage)
        .await?;
    let account_profile = {
        // The storage keeps the account's space as its verifier; the key
        // is the signer the test holds.
        let credential = SignerCredential::from(account_signer.clone());
        Peer::new(credential.clone())
            .with(account_storage.clone())
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .await?
    };
    let account_operator = account_profile
        .session(b"account-device")
        .space(account_profile.state())
        .allow(Subject::any())
        .await?;
    let space = Ed25519Signer::generate().await?;
    let space_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(space.clone()))
        .audience(&account_signer)
        .subject(UcanSubject::Specific(space.did()))
        .command(vec!["storage".to_string()])
        .try_build()
        .await?;
    Subject::from(account_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(space_grant),
        )))
        .perform(&account_operator)
        .await?;
    let account_repo = crate::Repository::from(account_profile.credential().clone());
    let account_origin = connect(
        "origin",
        ucan_site.clone(),
        account_repo.did(),
        &account_operator,
    )
    .await?;
    let account_branch = account_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    let account_remote_branch = account_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&account_operator)
        .await?;
    account_branch
        .set_upstream(account_remote_branch)
        .perform(&account_operator)
        .await?;
    account_branch.push().perform(&account_operator).await?;
    let head = account_branch
        .revision()
        .context("the push established a head")?;

    // A device of the account: its login grant retained locally, the
    // account tracked as its access upstream.
    let device_storage = test_storage().await;
    let device_profile = open_peer(
        device_storage.clone(),
        Location::profile(unique_name("device")),
    )
    .await?;
    let device_operator = device_profile
        .session(b"device")
        .space(device_profile.state())
        .allow(Subject::any())
        .await?;
    let login_grant = DelegationBuilder::new()
        .issuer(dialog_credentials::Signer::from(account_signer.clone()))
        .audience(&device_profile.did())
        .subject(UcanSubject::Any)
        .command(vec![])
        .try_build()
        .await?;
    Subject::from(device_profile.did())
        .attenuate(AccessAttenuation)
        .invoke(Retain::<Ucan>::new(UcanDelegation::new(
            DelegationChain::new(login_grant),
        )))
        .perform(&device_operator)
        .await?;
    let device_repo = crate::Repository::from(device_profile.credential().clone());
    let device_origin = connect(
        "account",
        ucan_site,
        account_profile.did(),
        &device_operator,
    )
    .await?;
    let device_branch = device_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    let device_remote_branch = device_origin
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    device_branch
        .set_upstream(device_remote_branch)
        .perform(&device_operator)
        .await?;

    // The head runs ahead of the archive: the account's revision, none
    // of its nodes. Every proof from here has to fetch to read.
    // Planted with `perform_unchecked`: the device's own access head is
    // not in the account's, and the point here is a head whose nodes the
    // archive lacks, not how it got there.
    device_branch
        .reset(head)
        .perform_unchecked(&device_operator)
        .await?;

    let outcome = timeout(
        Duration::from_secs(30),
        device_branch
            .pull(crate::Download::MinimalRanges)
            .perform(&device_operator),
    )
    .await;
    assert!(
        outcome.is_ok(),
        "the proof over an access head that ran ahead of the archive waited on its own fetch"
    );
    Ok(())
}

/// `download(Download::Operational)` materializes what reads need and skips the
/// history region.
///
/// Device A commits enough revisions that history is a real share of the
/// tree, then pushes. A second device pulls by reference and downloads
/// only the operational regions. Three things must hold afterwards, and
/// they are what the whole feature rests on:
///
/// 1. Facts read from the local store — the download genuinely put the
///    data regions on disk, rather than leaving reads to hydrate lazily.
/// 2. The scoped download reads strictly fewer blocks than a full one of
///    the same revision.
/// 3. The revision DAG survives: `log` walks ancestry, because revision
///    records are ordinary facts in the data indexes rather than
///    history-region entries.
#[dialog_common::test]
async fn it_downloads_only_the_operational_regions(s3: S3Address) -> Result<()> {
    use crate::helpers::Counting;

    let (operator, profile) = test_session_with_peer().await;
    let (alice_repo, alice) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "operational-a").await?;

    // Several commits, so the history region holds many records rather
    // than one: history grows per edit, the data regions per live fact.
    let resident = |round: usize, i: usize, edit: usize| Fact {
        the: "user/name".parse().expect("valid attribute"),
        of: format!("user:{round}-{i}").parse().expect("valid entity"),
        // Wide enough that the fixture fills real leaves: a tree of a few
        // 64KiB segments has no structure to prune, and the whole point is
        // the pruning.
        is: Value::String(format!("resident-{round}-{i}-{edit}").repeat(24)),
    };
    for round in 0..6 {
        let facts: Vec<_> = (0..120)
            .map(|i| Instruction::Assert(resident(round, i, 0), dialog_corpus::Cardinality::Many))
            .collect();
        alice.commit(stream::iter(facts)).perform(&operator).await?;
    }
    // Then edits that replace every value, which grow the history region
    // and leave the data regions their size. Without them the history
    // region is a few leaves, and where the search tree's boundaries fall
    // (they move with the random revision and issuer facts) it can lie
    // wholly in the leaves the scoped download reads anyway at the edges
    // of its ranges, so the two downloads read the same blocks.
    for edit in 1..=3 {
        for round in 0..6 {
            let facts: Vec<_> = (0..120)
                .map(|i| {
                    Instruction::Assert(resident(round, i, edit), dialog_corpus::Cardinality::One)
                })
                .collect();
            alice.commit(stream::iter(facts)).perform(&operator).await?;
        }
    }
    assert!(alice.push().perform(&operator).await?.is_some());

    // A device that adopts Alice's head by reference, then materializes
    // only the operational regions.
    let open_replica = async |name: &str| -> Result<Branch> {
        let repo = profile
            .space(unique_name(name))
            .open()
            .perform(&operator)
            .await?;
        let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let remote_branch = origin.branch("main").open().perform(&operator).await?;
        branch
            .set_upstream(remote_branch)
            .perform(&operator)
            .await?;
        Ok(branch)
    };

    let scoped = open_replica("operational-b").await?;
    let scoped_env = Counting::new(operator.clone());
    assert!(
        scoped
            .pull(crate::Download::MinimalRanges)
            .perform(&scoped_env)
            .await?
            .is_some()
    );
    scoped_env.reset();
    scoped
        .download(crate::Download::Operational)
        .perform(&scoped_env)
        .await?;
    let scoped_reads = scoped_env.block_reads();

    // The same revision, materialized in full, for the comparison.
    let full = open_replica("operational-c").await?;
    let full_env = Counting::new(operator.clone());
    assert!(
        full.pull(crate::Download::MinimalRanges)
            .perform(&full_env)
            .await?
            .is_some()
    );
    full_env.reset();
    full.download(crate::Download::Everything)
        .perform(&full_env)
        .await?;
    let full_reads = full_env.block_reads();

    assert!(
        scoped_reads < full_reads,
        "an operational download must read fewer blocks than a full one \
         (scoped {scoped_reads}, full {full_reads})"
    );

    // Every live fact is readable, and the revision DAG walks: revision
    // records are data-region facts, so a scoped download keeps them.
    // Read through the counting env with the tally cleared: the download
    // must have put these blocks on disk, so the reads may not reach the
    // remote. Without this the assertion would pass on lazy hydration
    // alone, which is exactly what the download is supposed to make
    // unnecessary.
    scoped_env.reset();
    let facts: Vec<_> = scoped
        .claims()
        .select(Selector::new().the("user/name".parse()?))
        .to_owned()
        .perform(&scoped_env)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        facts.len(),
        720,
        "every live fact survives an operational download"
    );
    assert_eq!(
        scoped_env.count("fork::Fork"),
        0,
        "the facts must read from the local store, not hydrate from the remote"
    );

    let log = scoped.log(&scoped_env, 100).await?;
    assert!(
        log.len() >= 6,
        "the revision DAG survives an operational download (got {} entries)",
        log.len()
    );

    Ok(())
}

/// #492: a download's block reads must overlap.
///
/// The scenario is a space join: create a database, put facts in it, add
/// a remote upstream, and materialize it with
/// `pull(Download::Operational)`. Over a remote archive every block
/// that misses locally is a network round trip, so the number that
/// decides whether this takes a second or a minute is how many of those
/// round trips are in flight AT ONCE, not how many there are.
///
/// A read tally cannot see this: n serial reads and n overlapped reads
/// count identically, which is why the neighbouring download tests bound
/// the count and would pass while the app crawled. This measures the
/// overlap, over bare S3: the download's level-order walk
/// (`traverse`, `buffer_unordered(FETCH_CONCURRENCY)`) drained one item
/// per poll by `DownloadBranch::perform`, which is the shape the app runs.
#[dialog_common::test]
async fn it_downloads_one_block_at_a_time(s3: S3Address) -> Result<()> {
    use crate::helpers::Counting;

    let (operator, profile) = test_session_with_peer().await;

    // A database with facts in it, published to the remote. Wide values
    // over several commits so the tree has interior structure: a couple
    // of blocks could be fetched serially without anyone noticing.
    let (source_repo, source) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "serial-download-a").await?;
    for round in 0..6 {
        let facts: Vec<_> = (0..120)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{round}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{round}-{i}").repeat(24)),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        source
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }

    // Blobs too: the account database stores delegation envelopes as
    // blobs, and those travel their own channel rather than the archive
    // index, so a download that parallelizes blocks may still serialize
    // these.
    for i in 0..24 {
        let bytes = format!("delegation envelope {i} ").repeat(64).into_bytes();
        Blob::import(stream::iter(vec![Ok(bytes)]))
            .write(source.blobs())
            .perform(&operator)
            .await?;
    }
    assert!(source.push().perform(&operator).await?.is_some());

    // A second database that adds the first as its upstream.
    let replica_repo = profile
        .space(unique_name("serial-download-b"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), source_repo.did(), &operator).await?;
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&operator)
        .await?;

    // The replica has facts OF ITS OWN before it ever syncs, so the pull
    // is a real merge rather than a bare adoption: this is the app's
    // shape, where a profile has local state before joining a space.
    let local: Vec<_> = (0..80)
        .map(|i| {
            Instruction::Assert(
                Fact {
                    the: "post/title".parse().expect("valid attribute"),
                    of: format!("post:{i}").parse().expect("valid entity"),
                    is: Value::String(format!("ours-{i}").repeat(24)),
                },
                dialog_corpus::Cardinality::Many,
            )
        })
        .collect();
    replica
        .commit(stream::iter(local))
        .perform(&operator)
        .await?;

    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    replica
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    // The call under test, measured from cold.
    let env = Counting::new(operator.clone());
    replica
        .pull(crate::Download::Operational)
        .perform(&env)
        .await?
        .expect("the replica adopts the upstream head");

    let reads = env.block_reads();
    let peak = env.peak_block_reads_in_flight();
    println!("MEASURED reads={reads} peak_in_flight={peak}");

    assert!(
        reads > 8,
        "the download must fetch a real tree for this to measure anything \
         (got {reads} reads): {:?}",
        env.snapshot()
    );
    assert!(
        peak > 1,
        "pull(Download::Operational) fetched {reads} blocks but never \
         had more than {peak} in flight at once, so each cost its own \
         round trip.",
    );

    Ok(())
}

/// The same download, over a UCAN remote instead of bare S3.
///
/// Every block read over a UCAN remote first redeems a permit at the
/// access service. Permits are keyed `(site, method, path)` and the path
/// is the block digest, so per-block redemption is correct by design; 16
/// concurrent GETs simply need 16 concurrent redeems, and this pins that
/// redemption does not serialize them.
#[dialog_common::test]
async fn it_downloads_one_block_at_a_time_over_ucan(ucan: UcanS3Address) -> Result<()> {
    use crate::helpers::Counting;

    let (operator, profile) = test_session_with_peer().await;
    let site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // A database with facts in it, published to the UCAN remote.
    let source_repo = profile
        .space(unique_name("ucan-serial-a"))
        .create()
        .perform(&operator)
        .await?;
    let chain = source_repo
        .access()
        .claim(&source_repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;
    let source_origin = connect("origin", site.clone(), source_repo.did(), &operator).await?;
    let source = source_repo.branch("main").open().perform(&operator).await?;
    let source_remote = source_origin
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    source
        .set_upstream(source_remote)
        .perform(&operator)
        .await?;
    for round in 0..6 {
        let facts: Vec<_> = (0..120)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{round}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{round}-{i}").repeat(24)),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        source
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }
    assert!(source.push().perform(&operator).await?.is_some());

    // A replica that adds it as upstream and materializes it.
    let replica_repo = profile
        .space(unique_name("ucan-serial-b"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", site, source_repo.did(), &operator).await?;
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    replica
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;

    let env = Counting::new(operator.clone());
    replica
        .pull(crate::Download::Operational)
        .perform(&env)
        .await?
        .expect("the replica adopts the upstream head");

    let reads = env.block_reads();
    let peak = env.peak_block_reads_in_flight();
    println!("UCAN MEASURED reads={reads} peak_in_flight={peak}");

    assert!(
        reads > 8,
        "the download must fetch a real tree (got {reads}): {:?}",
        env.snapshot()
    );
    assert!(
        peak > 1,
        "over a UCAN remote the download fetched {reads} blocks but never \
         had more than {peak} in flight at once, so each cost its own \
         round trip.",
    );

    Ok(())
}

/// #492: the login path's remote fetches must overlap the way a push's
/// uploads do.
///
/// A throttled HAR of a real space join measured, in one run, over one
/// link, against one UCAN remote: PUT (push) 29 requests at peak 15 in
/// flight; GET (pull) 20 requests at peak 1, in exact lockstep with their
/// `/ucan` redeems. Both directions share the app, the browser, the link,
/// the remote, the block `Flight` and the worker, so the push is the
/// control: whatever serialized the pull was in the pull's own read shape.
/// (It was the merge's integrate, resolving one change at a time; see
/// `it_joins_an_account_from_a_seeded_device`.)
///
/// This asserts the contrast directly, in one test: push the tree
/// (measuring PUT overlap), then pull it into a cold replica that holds
/// state of its own (measuring the overlap of the remote fetches). It
/// runs on wasm as well as native, the browser being where the symptom
/// was observed.
#[dialog_common::test]
async fn it_downloads_serially_while_pushing_concurrently(ucan: UcanS3Address) -> Result<()> {
    use crate::helpers::Counting;

    let (operator, profile) = test_session_with_peer().await;
    let site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // A database with enough facts that its tree has interior structure:
    // a handful of blocks could be fetched serially unnoticed.
    let source_repo = profile
        .space(unique_name("serial-get-a"))
        .create()
        .perform(&operator)
        .await?;
    let chain = source_repo
        .access()
        .claim(&source_repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;
    let source_origin = connect("origin", site.clone(), source_repo.did(), &operator).await?;
    let source = source_repo.branch("main").open().perform(&operator).await?;
    let source_remote = source_origin
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    source
        .set_upstream(source_remote)
        .perform(&operator)
        .await?;
    for round in 0..4 {
        let facts: Vec<_> = (0..120)
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{round}-{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{round}-{i}").repeat(24)),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        source
            .commit(stream::iter(facts))
            .perform(&operator)
            .await?;
    }

    // The push, measured. This is the control: the same tree, the same
    // remote, the same authorization, going the other way.
    let push_env = Counting::new(operator.clone());
    assert!(source.push().perform(&push_env).await?.is_some());
    let writes = push_env.count("fork::Fork");
    let push_peak = push_env.peak_forks_in_flight();

    // A cold replica on a SECOND operator, hence a second local archive.
    //
    // This is load-bearing and easy to get wrong: two repositories opened
    // on one operator share its storage, so a "replica" built that way
    // already holds every block the push just wrote. Its download then
    // reads locally, issues no remote hydration at all, and reports a
    // healthy peak while measuring nothing. The `fork::Fork` assertion
    // below is what keeps that mistake from passing silently.
    let (replica_operator, replica_profile) = test_session_with_peer().await;
    replica_profile
        .access()
        .save(
            source_repo
                .access()
                .claim(&source_repo)
                .delegate(replica_profile.did())
                .perform(&operator)
                .await?,
        )
        .perform(&replica_operator)
        .await?;
    let replica_repo = replica_profile
        .space(unique_name("serial-get-b"))
        .open()
        .perform(&replica_operator)
        .await?;
    let origin = connect("origin", site, source_repo.did(), &replica_operator).await?;
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;
    // Facts of its own BEFORE it ever syncs, so the pull is a real merge
    // rather than a bare adoption -- the app's shape, where a profile has
    // local state before joining a space.
    let local: Vec<_> = (0..80)
        .map(|i| {
            Instruction::Assert(
                Fact {
                    the: "post/title".parse().expect("valid attribute"),
                    of: format!("post:{i}").parse().expect("valid entity"),
                    is: Value::String(format!("ours-{i}").repeat(24)),
                },
                dialog_corpus::Cardinality::Many,
            )
        })
        .collect();
    replica
        .commit(stream::iter(local))
        .perform(&replica_operator)
        .await?;

    let remote_branch = origin
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;
    replica
        .set_upstream(remote_branch)
        .perform(&replica_operator)
        .await?;

    // The download, measured as the app performs it: chained onto the
    // pull, which is what `hydrate_untrusted` calls at login.
    //
    // Splitting the two and measuring only the download was tried and is
    // wrong: the merge hydrates the blocks it walks, so by the time a
    // separate download ran, the replica was warm and the measurement
    // covered local reads. The merge's own differential does fan out, so
    // a healthy peak here is not by itself proof the download's walk
    // parallelized -- what this pins is that the whole login path does
    // not collapse to one request at a time, which is the symptom.
    let pull_env = Counting::new(replica_operator.clone());
    replica
        .pull(crate::Download::Operational)
        .perform(&pull_env)
        .await?
        .expect("the replica adopts the upstream head");
    let reads = pull_env.block_reads();
    let pull_peak = pull_env.peak_block_reads_in_flight();
    // The number that corresponds to the HAR: concurrent ROUND TRIPS.
    // Block reads that hit the local store overlap for free and tell us
    // nothing about wall time.
    let remote_peak = pull_env.peak_forks_in_flight();

    let hydrations = pull_env.count("hydrate::Hydrate");

    // The tree's depth, read back from the replica: the descent is
    // root-to-leaf and each level's read names the next, so depth bounds
    // how many fetches CANNOT overlap however wide the fan-out is.
    let head = NodeHash::from(*replica.revision().expect("pulled").tree.hash());
    use dialog_effects::archive::Load;
    let depth_storage = &replica_operator;
    let depth_catalog = replica.archive().index();
    let mut depth = 0usize;
    let mut at = Some(head);
    while let Some(hash) = at.take() {
        let Some(bytes) = Load::new(depth_catalog.clone(), hash)
            .perform(depth_storage)
            .await?
        else {
            break;
        };
        depth += 1;
        let node = dialog_search_tree::PersistentNode::<Key, State<Datum>>::try_from(bytes)?;
        if let NodeBody::Index(index) = node.body() {
            at = index.links()?.first().map(|link| link.node.clone());
        }
    }

    let serial_run = pull_env.longest_serial_fetch_run();
    println!(
        "PUSH writes={writes} peak={push_peak} | \
         PULL reads={reads} peak={pull_peak} hydrations={hydrations} \
         remote_peak={remote_peak} depth={depth} serial_run={serial_run} \
         serial_effects={:?}",
        pull_env.longest_serial_fetch_run_effects()
    );

    assert!(
        hydrations > 0,
        "the replica read {reads} blocks without one remote fetch, so it was \
         not cold and this measured local reads. The download must hydrate \
         through the remote for its overlap to mean anything. Effects seen: \
         {:?}",
        pull_env.snapshot()
    );
    assert!(
        writes > 8 && reads > 8,
        "both directions must move a real tree to compare them \
         (writes={writes}, reads={reads})"
    );
    assert!(
        push_peak > 1,
        "the push is the control and must fan out: {writes} uploads reached \
         peak {push_peak}. If this fails the comparison proves nothing and \
         the harness is at fault, not the download."
    );
    assert!(
        hydrations > 8,
        "the download made only {hydrations} remote fetches, too few for its \
         overlap to mean anything: the replica must actually pull the tree \
         across the wire. Effects seen: {:?}",
        pull_env.snapshot()
    );
    assert!(
        remote_peak > 1,
        "the push fanned out to peak {push_peak} over {writes} uploads, but \
         the login path's remote fetches reached only peak {remote_peak} \
         over {hydrations} of them -- one round trip at a time, which is \
         the HAR's shape exactly. Local block overlap ({pull_peak}) does \
         not pay for wall time; concurrent round trips do."
    );
    assert!(
        pull_peak > 1,
        "the push fanned out to peak {push_peak} over {writes} uploads, but \
         the download of the SAME tree over the SAME remote reached only \
         peak {pull_peak} over {reads} reads."
    );
    // And no stretch of the pull went one fetch at a time: the floor is
    // the head chain (the resolve and the dependent reads it names),
    // measured at 3. The same 12 as the account join, for the same
    // load-sensitivity reason recorded there.
    assert!(
        serial_run < 12,
        "the pull made {serial_run} remote fetches in a row with nothing \
         else in flight: some reader went back to one round trip at a \
         time ({:?})",
        pull_env.longest_serial_fetch_run_effects()
    );

    Ok(())
}

/// #492, the login path: a profile branch carrying what tonk's does.
///
/// Modelled on `hydrate_untrusted` in tonk's
/// `router/account_state.rs`, which is what runs when a device signs in:
/// point the profile's main branch at the account remote, then
/// `pull(Download::Operational)` so the authorization walk afterwards
/// reads entirely locally.
///
/// The content matters as much as the call. A tonk profile branch is not
/// uniform facts -- it accumulates, on one branch:
///
/// - retained delegations, each decomposing into facts PLUS a signed
///   envelope blob (`branch/delegation.rs`),
/// - device-link rows and space/replica index rows, ordinary facts.
///
/// Blobs are the part the fact-only sibling cannot reach: they travel
/// their own channel in the snapshot export, a second `buffer_unordered`
/// loop downstream of the block walk, and each consults the tree's blob
/// index before its bytes can be fetched. A fan-out restored in the
/// traversal alone does not cover them.
///
/// The call is chained exactly as the app chains it, rather than split
/// into a pull and a separate download: the ordering is part of what is
/// under test. A pull's download runs BEFORE the head advances, so
/// the measurement covers the download the login actually performs.
///
/// Peak overlap is the assertion for the usual reason: it is
/// latency-independent, so a memory-backed local server cannot hide a
/// serial download behind fast responses.
#[dialog_common::test]
async fn it_downloads_delegation_blobs_concurrently(ucan: UcanS3Address) -> Result<()> {
    use crate::helpers::Counting;
    use dialog_credentials::Ed25519Signer;
    use dialog_ucan_core::subject::Subject;

    let (operator, profile) = test_session_with_peer().await;
    let site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    let source_repo = profile
        .space(unique_name("blob-sync-a"))
        .create()
        .perform(&operator)
        .await?;
    let chain = source_repo
        .access()
        .claim(&source_repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;
    let source_origin = connect("origin", site.clone(), source_repo.did(), &operator).await?;
    let source = source_repo.branch("main").open().perform(&operator).await?;
    let source_remote = source_origin
        .branch("main")
        .open()
        .perform(&operator)
        .await?;
    source
        .set_upstream(source_remote)
        .perform(&operator)
        .await?;

    // Many retained delegations: each contributes facts AND one envelope
    // blob, which is what makes this the profile's shape rather than a
    // generic fact sync.
    let space = Ed25519Signer::generate().await?;
    for _ in 0..24 {
        let holder = Ed25519Signer::generate().await?;
        let delegation = dialog_ucan_core::DelegationBuilder::new()
            .issuer(dialog_credentials::Signer::from(space.clone()))
            .audience(&dialog_varsig::Principal::did(&holder))
            .subject(Subject::Specific(dialog_varsig::Principal::did(&space)))
            .command(vec!["storage".to_string()])
            .try_build()
            .await?;
        source
            .delegations()
            .retain(dialog_ucan::UcanDelegation::new(
                dialog_ucan_core::DelegationChain::new(delegation),
            ))
            .perform(&operator)
            .await?;
    }
    // Device links and space index rows: the ordinary facts that sit
    // beside the delegations on a real profile branch, so the download
    // walks a tree of mixed content rather than one uniform region, and
    // enough of them that the tree is many blocks, not a handful: the
    // guard below on the blocks the download moves must not sit one
    // block above what a small tree would give.
    let rows: Vec<_> = (0..480)
        .map(|i| {
            Instruction::Assert(
                Fact {
                    the: "device/link".parse().expect("valid attribute"),
                    of: format!("device:{i}").parse().expect("valid entity"),
                    is: Value::String(format!("device-{i}").repeat(24)),
                },
                dialog_corpus::Cardinality::Many,
            )
        })
        .collect();
    source.commit(stream::iter(rows)).perform(&operator).await?;
    assert!(source.push().perform(&operator).await?.is_some());

    // A cold replica on its own profile, operator and space: two repos on
    // one operator would share an archive and make every read local. The
    // `fork::Fork` assertion below is what keeps that from passing quietly.
    let (replica_operator, replica_profile) = test_session_with_peer().await;
    replica_profile
        .access()
        .save(
            source_repo
                .access()
                .claim(&source_repo)
                .delegate(replica_profile.did())
                .perform(&operator)
                .await?,
        )
        .perform(&replica_operator)
        .await?;
    let replica_repo = replica_profile
        .space(unique_name("blob-sync-b"))
        .open()
        .perform(&replica_operator)
        .await?;
    let origin = connect("origin", site, source_repo.did(), &replica_operator).await?;
    let replica = replica_repo
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;
    let remote_branch = origin
        .branch("main")
        .open()
        .perform(&replica_operator)
        .await?;
    replica
        .set_upstream(remote_branch)
        .perform(&replica_operator)
        .await?;

    // The login call itself, chained as `hydrate_untrusted` chains it.
    //
    // This measures the merge's reads as well as the download's, and the
    // merge's differential has a fan-out of its own -- so unlike the
    // fact-only sibling (which splits the two to keep the download
    // isolated) a healthy peak here does not prove the download
    // parallelized. That is deliberate: this test's job is to reproduce
    // what the app does, and `blob::Read` below is what pins the blob
    // channel specifically, whose reads no differential issues.
    let env = Counting::new(replica_operator.clone());
    replica
        .pull(crate::Download::Operational)
        .perform(&env)
        .await?
        .expect("the replica adopts the upstream head");

    let reads = env.block_reads();
    let peak = env.peak_block_reads_in_flight();
    let hydrations = env.count("hydrate::Hydrate");
    let blob_reads = env.count("blob::Read");
    let remote_peak = env.peak_forks_in_flight();
    let serial_run = env.longest_serial_fetch_run();
    println!(
        "PROFILE reads={reads} peak={peak} forks={hydrations} \
         blob_reads={blob_reads} remote_peak={remote_peak} \
         serial_run={serial_run} serial_effects={:?}",
        env.longest_serial_fetch_run_effects()
    );

    assert!(
        hydrations > 0,
        "the replica materialized without one remote fetch, so it was not \
         cold and this measured local reads"
    );
    // What the download moved: the blocks it fetched from the remote.
    // Local reads are not that measure any more. A block is read from
    // the local store once, before it hydrates, and never again for the
    // merge or the walk, so `reads` counts the tree's blocks and nothing
    // else; on a tree of nine blocks it sat one above a floor of eight
    // and wasm's scheduling put it on the other side.
    assert!(
        hydrations > 8,
        "the download must move a real tree to measure anything (fetched \
         {hydrations} blocks from the remote, read {reads} locally)"
    );
    assert!(
        blob_reads > 0,
        "the 24 retained delegations must have shipped envelope blobs for \
         this to exercise the blob channel at all (blob::Read={blob_reads}). \
         Without them this is just another fact sync and the sibling test \
         already covers it."
    );
    assert!(
        remote_peak > 1,
        "a profile carrying 24 delegation envelope blobs made {hydrations} \
         remote fetches but never had more than {remote_peak} open at once \
         -- one round trip at a time, the HAR's shape. Blobs travel their \
         own channel downstream of the block walk, so a fan-out restored in \
         the traversal alone does not cover them."
    );
    assert!(
        peak > 1,
        "a profile carrying 24 delegation envelope blobs materialized \
         {reads} reads but never had more than {peak} in flight at once, so \
         each cost its own round trip. Blobs travel their own channel in \
         the snapshot export, downstream of the block walk, so a fan-out \
         restored in the traversal alone does not cover them."
    );
    // The guard a peak cannot give: no phase of the login path is allowed
    // to fall back to one fetch at a time. The floor is the head chain
    // (the resolve and the dependent reads it names), measured at 3. The
    // bound is loose because the gauge is load-sensitive, and is the
    // account join's 12 -- see its note there, and bead dialog-db-88.
    assert!(
        serial_run < 12,
        "the login path made {serial_run} remote fetches in a row with \
         nothing else in flight: some reader went back to one round trip \
         at a time ({:?})",
        env.longest_serial_fetch_run_effects()
    );

    Ok(())
}

/// Replicas that have never observed one another (no origin in common)
/// integrate each other's changes unscreened on first contact: nothing
/// either side minted can have been covered or superseded by the other,
/// so every screen is a no-op, and the history screen in particular
/// would otherwise scan the upstream tree once per covering record the
/// small side carries, the first scan a root-to-leaf descent, before
/// the integrate begins.
///
/// Two independently seeded replicas contact the same churning upstream,
/// one carrying only assertions and one carrying the same assertions plus
/// their retractions (covering records). Screened, the retractions cost
/// upstream-tree scans on top of their own integrate; unscreened, the
/// covering replica reads what its own paths cost and nothing more.
// Native only: built on `Storage::temp()` so the real filesystem backend
// is exercised, not the in-memory one. See the note on
// `it_ships_blobs_on_push_and_hydrates_on_read` for why the gate is on
// the feature rather than the target.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn it_integrates_a_first_contact_unscreened(s3: S3Address) -> Result<()> {
    use crate::helpers::Counting;

    async fn site(
        s3: &S3Address,
        name: &str,
    ) -> Result<(
        Peer<NativeTempSpace, dialog_peer::Session>,
        Peer<NativeTempSpace>,
        crate::Repository<SignerCredential>,
    )> {
        let storage = test_owned(Storage::temp()).await;
        let profile = open_peer(storage.clone(), Location::profile(unique_name(name))).await?;
        let operator = profile
            .session(b"test")
            .space(profile.state())
            .allow(Subject::any())
            .await?;
        let repo = profile
            .space(unique_name(name))
            .create()
            .perform(&operator)
            .await?;
        let site = s3_site_address(s3);
        profile
            .secrets()
            .site(&site)
            .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
            .perform(&profile)
            .await?;
        Ok((operator, profile, repo))
    }

    // The churning upstream, published under its own subject.
    let (operator_a, _profile_a, repo_a) = site(&s3, "first-contact-upstream").await?;
    let origin_a = connect("origin", s3_site_address(&s3), repo_a.did(), &operator_a).await?;
    let main_a = repo_a.branch("main").open().perform(&operator_a).await?;
    main_a
        .set_upstream(origin_a.branch("main").open().perform(&operator_a).await?)
        .perform(&operator_a)
        .await?;
    // Wide enough for a root over many leaves, so a screening scan of
    // this tree is a root-to-leaf descent, not one read; and in more
    // commits than either replica below has, so the pull replays the
    // replica's few revisions onto the adopted upstream tree (the small
    // side) rather than screening the upstream's delta onto the replica,
    // which would read the whole upstream regardless of screening.
    const UPSTREAM_FACTS: usize = 4000;
    for chunk in (0..UPSTREAM_FACTS).collect::<Vec<_>>().chunks(100) {
        let facts: Vec<_> = chunk
            .iter()
            .map(|i| {
                Instruction::Assert(
                    Fact {
                        the: "user/name".parse().expect("valid attribute"),
                        of: format!("user:{i}").parse().expect("valid entity"),
                        is: Value::String(format!("resident-{i:04}").repeat(16)),
                    },
                    dialog_corpus::Cardinality::Many,
                )
            })
            .collect();
        main_a
            .commit(stream::iter(facts))
            .perform(&operator_a)
            .await?;
    }
    assert!(main_a.push().perform(&operator_a).await?.is_some());

    // A small replica seeded apart from the upstream: `covering` retracts
    // what it asserted, so its history carries covering records.
    async fn contact(
        s3: &S3Address,
        name: &str,
        upstream: &crate::Repository<SignerCredential>,
        covering: bool,
    ) -> Result<(u64, Vec<&'static str>)> {
        let (operator, _profile, repo) = site(s3, name).await?;
        let branch = repo.branch("main").open().perform(&operator).await?;
        let facts = |i: usize| Fact {
            the: "post/title".parse().expect("valid attribute"),
            of: format!("post:{i}").parse().expect("valid entity"),
            is: Value::String("ours".into()),
        };
        const OWN_FACTS: usize = 16;
        branch
            .commit(stream::iter((0..OWN_FACTS).map(|i| {
                Instruction::Assert(facts(i), dialog_corpus::Cardinality::Many)
            })))
            .perform(&operator)
            .await?;
        if covering {
            // One covering record per retraction: screened, each scans
            // the upstream tree at the slot it covers.
            for i in 0..OWN_FACTS {
                branch
                    .commit(stream::iter(vec![Instruction::Retract(facts(i))]))
                    .perform(&operator)
                    .await?;
            }
        }
        let remote = connect("upstream", s3_site_address(s3), upstream.did(), &operator).await?;
        branch
            .set_upstream(remote.branch("main").open().perform(&operator).await?)
            .perform(&operator)
            .await?;

        let env = Counting::new(operator.clone());
        branch
            .pull(crate::Download::MinimalRanges)
            .perform(&env)
            .await?
            .expect("merged");
        let reads = env.block_reads();
        let run = env.longest_serial_fetch_run_effects();

        let adopted: Vec<_> = branch
            .claims()
            .select(Selector::new().the("user/name".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(adopted.len(), 4000, "the upstream's facts are all adopted");
        let ours: Vec<_> = branch
            .claims()
            .select(Selector::new().the("post/title".parse()?))
            .to_owned()
            .perform(&operator)
            .await?
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(
            ours.len(),
            if covering { 0 } else { 16 },
            "our own facts keep their local state through the merge"
        );
        Ok((reads, run))
    }

    let (plain_reads, plain_run) = contact(&s3, "first-contact-plain", &repo_a, false).await?;
    let (covering_reads, covering_run) =
        contact(&s3, "first-contact-covering", &repo_a, true).await?;
    println!(
        "FIRST CONTACT plain reads={plain_reads} run={} | covering reads={covering_reads} run={}",
        plain_run.len(),
        covering_run.len()
    );
    // The sixteen retractions route their tombstones into the same few
    // leaves as the assertions they retract, so unscreened they add a
    // handful of reads. Screened, each of the sixteen covering records
    // also scans the upstream tree at the slot it covers, root to leaf,
    // through the raw store: two reads per record on top.
    assert!(
        covering_reads <= plain_reads + 12,
        "a first-contact pull carrying covering records must not scan the upstream \
         tree per record: {covering_reads} reads against {plain_reads} without them \
         (serial effects: {covering_run:?})"
    );
    Ok(())
}

/// #492, the scenario the HAR traces: a SECOND DEVICE joining an account.
///
/// Both sides are seeded, and that is the whole point. A device's first
/// load creates its own profile with the shipped defaults -- concept
/// definitions, rules, views, a starter space -- before it has ever seen
/// an account. Signing in then points that already-populated branch at
/// the account's remote and pulls, so the pull is a MERGE of two
/// independently seeded trees, not the adoption of an empty one.
///
/// Every earlier version of this test got that wrong in one of two ways:
/// a replica with nothing local (the merge has no base, so its
/// differential fetches nothing and a download finds the tree already
/// there), or a replica sharing the source's storage (every read local,
/// nothing measured). Both passed while the app crawled.
///
/// The measurement is concurrent ROUND TRIPS (`Hydrate` for a download's
/// block fetches, forked effects for a push's uploads) -- never block
/// reads, which hit the local store and overlap for free.
///
/// What it caught, once it reproduced: the serial run belonged to the
/// MERGE, not the download. Read-site labels attributed all ~30 serial
/// fetches to `TransientTree::integrate`, which awaited one change's
/// resolving lookup before pulling the next, so every change cost its own
/// round trip while the download's traversal overlapped 6-16 at a time in
/// the same run. It reproduces identically on native, which is what ruled
/// out the single-threaded-wasm theory the earlier passes chased.
#[dialog_common::test]
async fn it_joins_an_account_from_a_seeded_device(ucan: UcanS3Address) -> Result<()> {
    use crate::helpers::{Counting, fill_account_branch};
    use crate::repository::snapshot::codec;
    use ruzstd::decoding::StreamingDecoder;
    use std::io;

    // The fixture is a real CAR captured from a running tonk profile,
    // stored zstd-compressed: 820 KiB of tree becomes 54. `ruzstd` is
    // pure Rust, so it decompresses in the browser as well as natively.
    let compressed = include_bytes!("../../../tests/fixtures/profile.car.zst");
    let mut snapshot = Vec::new();
    io::copy(&mut StreamingDecoder::new(&compressed[..])?, &mut snapshot)?;
    let (items, roots) = codec::decode_with_roots(&snapshot)?;
    let blobs = items
        .iter()
        .filter(|item| matches!(item, Ok(crate::Item::Blob { .. })))
        .count();

    // The joining device's OWN content, captured from a real first load
    // before it had ever seen an account: definitions, rules, views, a
    // starter space. This is what makes the pull a merge -- a device with
    // nothing local gives the differential no base to diff, so it fetches
    // nothing and the download that follows finds the tree already there.
    let device_compressed = include_bytes!("../../../tests/fixtures/device.car.zst");
    let mut device_snapshot = Vec::new();
    io::copy(
        &mut StreamingDecoder::new(&device_compressed[..])?,
        &mut device_snapshot,
    )?;
    let device_items = codec::decode(&device_snapshot)?;
    println!(
        "FIXTURE account: blocks={} blobs={blobs} roots={roots:?} | device: {} items",
        items.len() - blobs,
        device_items.len()
    );
    assert!(
        !roots.is_empty(),
        "the CAR must name its tree root, or the imported blocks are \
         reachable from nothing"
    );

    let (operator, profile) = test_session_with_peer().await;
    let site = SiteAddress::Ucan(UcanAddress::new(&ucan.access_service_url));

    // Device 1: the account. Seed it the way a first load seeds a profile,
    // then publish it.
    let account_repo = profile
        .space(unique_name("join-account"))
        .create()
        .perform(&operator)
        .await?;
    let chain = account_repo
        .access()
        .claim(&account_repo)
        .delegate(profile.did())
        .perform(&operator)
        .await?;
    profile.access().save(chain).perform(&operator).await?;
    let account_origin = connect("origin", site.clone(), account_repo.did(), &operator).await?;
    let account = account_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&operator)
        .await?;
    account
        .set_upstream(
            account_origin
                .branch(crate::ACCESS_BRANCH)
                .open()
                .perform(&operator)
                .await?,
        )
        .perform(&operator)
        .await?;
    // The account's content is the REAL captured tree, imported blocks and
    // blobs alike -- not a synthetic stand-in. Importing puts the content
    // in the archive; committing the facts is what gives the branch a head
    // that references it, which is what a push has to ship and a join has
    // to pull.
    let imported = account_repo
        .import(stream::iter(items))
        .perform(&operator)
        .await?;
    println!("IMPORTED {imported:?}");
    let delegations = fill_account_branch(&account, 2, &operator).await?;

    // The push is the control: same tree, same remote, other direction.
    let push_env = Counting::new(operator.clone());
    let pushed = account.push().perform(&push_env).await?;
    let uploads = push_env.count("fork::Fork");
    let push_peak = push_env.peak_forks_in_flight();
    println!(
        "PUSH pushed={} uploads={uploads} peak={push_peak}",
        pushed.is_some()
    );

    // Device 2: its own profile, its own storage, SEEDED with defaults of
    // its own before it ever sees the account -- the state a first load
    // leaves behind.
    let (device_operator, device_profile) = test_session_with_peer().await;
    device_profile
        .access()
        .save(
            account_repo
                .access()
                .claim(&account_repo)
                .delegate(device_profile.did())
                .perform(&operator)
                .await?,
        )
        .perform(&device_operator)
        .await?;
    let device_repo = device_profile
        .space(unique_name("join-device"))
        .open()
        .perform(&device_operator)
        .await?;
    let device = device_repo
        .branch(crate::ACCESS_BRANCH)
        .open()
        .perform(&device_operator)
        .await?;
    let device_imported = device_repo
        .import(stream::iter(device_items))
        .perform(&device_operator)
        .await?;
    println!("DEVICE IMPORTED {device_imported:?}");
    fill_account_branch(&device, 1, &device_operator).await?;

    // Sign in: point the seeded branch at the account and pull.
    let device_remote =
        connect("account-access", site, account_repo.did(), &device_operator).await?;
    device
        .set_upstream(
            device_remote
                .branch(crate::ACCESS_BRANCH)
                .open()
                .perform(&device_operator)
                .await?,
        )
        .perform(&device_operator)
        .await?;

    let env = Counting::new(device_operator.clone());
    device
        .pull(crate::Download::Everything)
        .perform(&env)
        .await?;

    let hydrations = env.count("hydrate::Hydrate");
    let remote_peak = env.peak_forks_in_flight();
    let reads = env.block_reads();
    let local_peak = env.peak_block_reads_in_flight();
    let serial_run = env.longest_serial_fetch_run();
    println!(
        "JOIN delegations={delegations} hydrations={hydrations} \
         remote_peak={remote_peak} serial_run={serial_run} \
         reads={reads} local_peak={local_peak} \
         serial_effects={:?}",
        env.longest_serial_fetch_run_effects()
    );

    assert!(
        hydrations > 8,
        "the joining device must pull the account across the wire for its \
         overlap to mean anything (hydrations={hydrations}). Effects: {:?}",
        env.snapshot()
    );
    // The serial RUN, not the peak. A peak over the whole pull can read
    // healthy while a long prefix of it is strictly one-at-a-time, which
    // is what let this bug hide: the download's traversal overlapped 6-16
    // at a time and pulled the peak up, while the merge ahead of it fetched
    // ~30 blocks strictly one after another.
    //
    // The floor is the head chain, and it is inherently serial: the
    // upstream head resolve, then the revision, root and first frontier
    // reads it names, each dependent on the one before (the run's effects,
    // printed above, are always one Resolve followed by Hydrates).
    //
    // The bound is loose because the gauge is load-sensitive. "Alone in
    // flight" is decided by whether two fetches overlap in wall time, so
    // on a saturated machine sibling fetches drift apart and a run that
    // measures 4 in isolation measures more -- the same chain, spread
    // thinner. Measured: 4 on eight consecutive solo runs, 4/5/4 under a
    // parallel package run, 8 once during a full suite.
    //
    // So 12: three times the chain, half again the worst reading seen,
    // and under half the 29-to-32 this pins. It is derived from those
    // three numbers and nothing else -- in particular it is NOT the
    // fetch-concurrency 16 the read paths use, which is a width of
    // parallel fetches and says nothing about how many may run in a row.
    // Making the gauge load-independent is bead dialog-db-88.
    assert!(
        serial_run < 12,
        "a device joining the account made {hydrations} remote fetches, and \
         {serial_run} of them ran back-to-back with nothing else in flight \
         (peak {remote_peak} over the whole pull). One round trip at a time \
         is the HAR's shape exactly. This reproduces on BOTH native and \
         wasm, so a failure here is the merge's read shape, not the runtime."
    );

    Ok(())
}

/// What a push does when its cached view of upstream has gone stale:
/// another writer advanced the remote after our last fetch.
///
/// Pinned because push's own refresh is what keeps this case from
/// reaching the upload. The refresh costs a round trip on every push,
/// so it is a candidate for skipping when the observation is recent;
/// this test says what must remain true if it ever is skipped. The
/// contract is not "push succeeds" — it is that a stale base is
/// *caught*, upstream keeps the revision the other writer published,
/// and the failure is the typed one callers already recognize.
#[dialog_common::test]
async fn it_refuses_a_push_whose_cached_upstream_went_stale(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    // Alice publishes the branch both writers track.
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "stale-alice").await?;
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    // Bob tracks the same branch and pulls, so his cache holds the
    // upstream edition Alice just published.
    let bob_repo = profile
        .space(unique_name("stale-bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    // Alice advances upstream behind Bob's back. Bob's cache now names
    // a revision that is no longer the remote's head.
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice-again".parse()?,
                is: Value::String("Alice again".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;
    let ahead = alice_branch
        .pushes()
        .iter()
        .next()
        .and_then(|upstream| upstream.tree().cloned())
        .expect("alice's upstream records what she published");

    // Bob commits on his stale base and pushes.
    bob_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    let refused = bob_branch.push().perform(&operator).await;

    // The push is refused, not silently accepted.
    assert!(
        matches!(refused, Err(crate::PushError::NonFastForward { .. })),
        "a push from a stale base must be refused, got: {refused:?}"
    );

    // And upstream still carries Alice's second revision: a refused
    // push leaves the head exactly where the other writer put it.
    let observer = contact("origin")
        .connect()
        .repository(alice_repo.did())
        .open()
        .perform(&operator)
        .await?;
    let observed = observer.branch("main").open().perform(&operator).await?;
    observed.fetch().perform(&operator).await?;
    assert_eq!(
        observed.revision().map(|revision| revision.tree),
        Some(ahead),
        "upstream keeps the revision the other writer published"
    );

    // Bob converges the ordinary way: pull, then push.
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    bob_branch.push().perform(&operator).await?;

    Ok(())
}

/// A publish the remote took, whose local record another handle of the
/// branch wrote first, does not say the remote holds that record.
///
/// The record is the edition the cache cell holds, not the remote's head:
/// a push that took it for what the remote holds would decode the record
/// as a revision and rebase onto it. So the refusal says nothing of what
/// the cell holds, as before a store said, and the remote keeps what was
/// published.
#[dialog_common::test]
async fn it_does_not_take_a_refused_record_for_the_remote_head(s3: S3Address) -> Result<()> {
    use dialog_common::Blake3Hash;
    use dialog_effects::memory::{Current, Version};

    let (operator, profile) = test_session_with_peer().await;
    let (repo, branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "record-conflict").await?;
    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    branch.push().perform(&operator).await?;

    let origin = connect("origin", s3_site_address(&s3), repo.did(), &operator).await?;
    let publishing = origin.branch("main").open().perform(&operator).await?;
    publishing.fetch().perform(&operator).await?;
    let other = origin.branch("main").open().perform(&operator).await?;
    other.fetch().perform(&operator).await?;
    let recorded = other
        .cache()
        .content()
        .context("the push recorded where the remote stands")?;
    other
        .cache()
        .publish(crate::RemoteEdition {
            content: recorded.content,
            version: Version::from(Blake3Hash::hash(b"recorded through another handle")),
        })
        .perform(&operator)
        .await?;

    branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice-again".parse()?,
                is: Value::String("Alice again".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    let next = branch.revision().context("the branch has a revision")?;
    let refused = publishing.publish(next.clone()).perform(&operator).await;

    assert!(
        matches!(
            refused,
            Err(crate::PublishRemoteBranchError::Publish(
                crate::PublishError::VersionMismatch {
                    current: Current::Unknown,
                    ..
                }
            ))
        ),
        "the refused record is not reported as the remote's head, got: {refused:?}"
    );

    let observed = origin.branch("main").open().perform(&operator).await?;
    observed.fetch().perform(&operator).await?;
    assert_eq!(
        observed.revision().map(|revision| revision.tree),
        Some(next.tree),
        "the remote keeps what was published"
    );

    Ok(())
}

/// The same stale-base race, but with the caller declaring it already
/// knows where upstream stands.
///
/// The push is still refused and upstream still keeps the other
/// writer's revision — the head write is conditional, so safety does
/// not rest on the check that was skipped. What changes is when the
/// refusal arrives: after the upload rather than before it, which is the
/// trade [`Push::assuming_upstream`] documents. It is still a
/// non-fast-forward naming the head that won: S3 says only that the
/// condition failed, so the push reads the remote's head once to learn
/// it, rather than answering with the bare version mismatch it did
/// before.
#[dialog_common::test]
async fn it_refuses_an_assumed_push_whose_upstream_moved(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;

    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "assumed-alice").await?;
    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice".parse()?,
                is: Value::String("Alice".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;

    let bob_repo = profile
        .space(unique_name("assumed-bob"))
        .open()
        .perform(&operator)
        .await?;
    let origin = connect("origin", s3_site_address(&s3), alice_repo.did(), &operator).await?;
    let bob_branch = bob_repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    bob_branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;

    alice_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:alice-again".parse()?,
                is: Value::String("Alice again".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    alice_branch.push().perform(&operator).await?;
    let ahead = alice_branch
        .pushes()
        .iter()
        .next()
        .and_then(|upstream| upstream.tree().cloned())
        .expect("alice's upstream records what she published");

    bob_branch
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "user/name".parse()?,
                of: "user:bob".parse()?,
                is: Value::String("Bob".into()),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator)
        .await?;
    let refused = bob_branch
        .push()
        .assuming_upstream()
        .perform(&operator)
        .await;

    assert!(
        matches!(
            &refused,
            Err(crate::PushError::NonFastForward { actual: Some(tree), .. }) if *tree == ahead
        ),
        "an assumed push whose upstream moved is refused by the conditional write, naming \
         the head that won, got: {refused:?}"
    );

    let observer = contact("origin")
        .connect()
        .repository(alice_repo.did())
        .open()
        .perform(&operator)
        .await?;
    let observed = observer.branch("main").open().perform(&operator).await?;
    observed.fetch().perform(&operator).await?;
    assert_eq!(
        observed.revision().map(|revision| revision.tree),
        Some(ahead),
        "upstream keeps the revision the other writer published"
    );

    // And the ordinary route still converges.
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    bob_branch.push().perform(&operator).await?;

    Ok(())
}

/// A remote written before spilled values moved to the blob store holds
/// them as blocks beside the tree's nodes. A replica pulling from it still
/// reads the value: hydration misses the remote blob store, falls back to
/// its block catalog, and lands the bytes in the local blob store.
#[dialog_common::test]
async fn it_hydrates_a_spill_a_legacy_remote_holds_as_a_block(s3: S3Address) -> Result<()> {
    // --- Site A: commit a spilling fact, then write the remote the way a
    // replica did before spills moved to blobs. ---
    let (operator_a, profile_a) = test_session_with_peer().await;
    let (repo_a, branch_a) =
        setup_repo_with_s3_remote(&operator_a, &profile_a, &s3, "legacy-a").await?;
    let value = Value::String("legacy".repeat(1024));
    let spilled = NodeHash::from(value.to_reference());
    branch_a
        .commit(stream::iter(vec![Instruction::Assert(
            Fact {
                the: "doc/body".parse()?,
                of: "doc:1".parse()?,
                is: value.clone(),
            },
            dialog_corpus::Cardinality::Many,
        )]))
        .perform(&operator_a)
        .await?;
    let revision = branch_a.revision().expect("site A has a revision");

    let origin_a = contact("origin")
        .connect()
        .repository(repo_a.did())
        .open()
        .perform(&operator_a)
        .await?;
    let items = repo_a
        .snapshot(revision.clone())?
        .export()
        .perform(&operator_a);
    futures_util::pin_mut!(items);
    while let Some(item) = items.next().await {
        // Every node and every spilled value as a block in the catalog.
        let content = match item? {
            Item::Block(block) => block.content,
            Item::Blob { mut chunks, .. } => {
                let mut bytes = Vec::new();
                while let Some(chunk) = chunks.next().await? {
                    bytes.extend(chunk);
                }
                Buffer::from(bytes)
            }
        };
        origin_a
            .archive()
            .index()
            .put(content)
            .perform(&operator_a)
            .await?;
    }
    origin_a
        .branch("main")
        .open()
        .perform(&operator_a)
        .await?
        .publish(revision)
        .perform(&operator_a)
        .await?;

    let probe = Subject::from(origin_a.did())
        .reader()
        .archive()
        .blob()
        .read(spilled.clone())
        .perform(&origin_a.connection(&operator_a))
        .await;
    assert!(
        matches!(probe, Err(BlobError::NotFound(_))),
        "the legacy remote holds the spill only as a block"
    );

    // --- Site B: same remote, empty local store; pull then select. ---
    let storage_b = test_storage().await;
    let profile_b = open_peer(
        storage_b.clone(),
        Location::profile(unique_name("legacy-b")),
    )
    .await?;
    let operator_b = profile_b
        .session(b"test")
        .space(profile_b.state())
        .allow(Subject::any())
        .await?;
    let repo_b = profile_b
        .space(unique_name("legacy-b-repo"))
        .open()
        .perform(&operator_b)
        .await?;
    profile_b
        .secrets()
        .site(s3_site_address(&s3))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile_b)
        .await?;
    let origin_b = connect("origin", s3_site_address(&s3), repo_a.did(), &operator_b).await?;
    let branch_b = repo_b.branch("main").open().perform(&operator_b).await?;
    let remote_branch_b = origin_b.branch("main").open().perform(&operator_b).await?;
    branch_b
        .set_upstream(remote_branch_b)
        .perform(&operator_b)
        .await?;
    branch_b
        .pull(crate::Download::MinimalRanges)
        .perform(&operator_b)
        .await?;

    let rows: Vec<_> = branch_b
        .claims()
        .select(Selector::new().the("doc/body".parse()?))
        .to_owned()
        .perform(&operator_b)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(rows.len(), 1, "site B reads the pulled fact");
    assert_eq!(
        rows[0].is, value,
        "site B reconstructs the spilled value from the legacy block"
    );

    let mut reader = branch_b
        .archive()
        .index()
        .archive()
        .blob()
        .read(spilled)
        .perform(&operator_b)
        .await?;
    let mut local = Vec::new();
    while let Some(chunk) = reader.next().await? {
        local.extend(chunk);
    }
    assert_eq!(
        local,
        value.to_bytes(),
        "the hydrated spill lands in the local blob store"
    );
    Ok(())
}

/// `Blob::retract` on an asset's entity drops the asset's fact, so a push
/// made after it does not ship the asset's bytes.
#[dialog_common::test]
async fn it_does_not_ship_an_asset_retracted_through_blob_retract(s3: S3Address) -> Result<()> {
    let (operator, profile) = test_session_with_peer().await;
    let (repo, branch) =
        setup_repo_with_s3_remote(&operator, &profile, &s3, "blob-retract-asset").await?;

    let asset = Asset::from(b"retracted before it ever ships".to_vec());
    branch
        .transaction()
        .assert(asset.clone())
        .commit()
        .publish()
        .perform(&operator)
        .await?;
    Blob::from(asset.entity()?)
        .retract((&branch).into())
        .perform(&operator)
        .await?;
    assert!(branch.push().perform(&operator).await?.is_some());

    let origin = contact("origin")
        .connect()
        .repository(repo.did())
        .open()
        .perform(&operator)
        .await?;
    let probe = Subject::from(origin.did())
        .reader()
        .archive()
        .blob()
        .read(NodeHash::from(*asset.hash()))
        .perform(&origin.connection(&operator))
        .await;
    assert!(
        matches!(probe, Err(BlobError::NotFound(_))),
        "the retracted asset's bytes were not shipped"
    );
    Ok(())
}

/// One replica of a repository that acts as a principal another replica
/// acts as too: the profile key `seed` derives, the session key derived
/// from it, and the repository key `seed` derives, opened on storage of
/// its own and tracking `main` at the S3 remote. Two of these share
/// nothing local, as two stateless workers holding one key do, yet mint
/// under one origin: the origin derives from the branch entity (subject,
/// profile, branch name) and the issuer, and all four are the same.
struct SameKeyReplica {
    operator: Peer<VolatileSpace, dialog_peer::Session>,
    repo: Repository<SignerCredential>,
    branch: Branch,
}

impl SameKeyReplica {
    /// `main` as this replica's storage holds it, through a fresh handle.
    async fn stored(&self) -> Result<Branch> {
        Ok(self
            .repo
            .branch("main")
            .open()
            .perform(&self.operator)
            .await?)
    }

    async fn write(&self, of: &str, body: &str) -> Result<Revision> {
        self.branch
            .commit(stream::iter(vec![note(of, body)]))
            .perform(&self.operator)
            .await?;
        self.branch.revision().context("the commit set a head")
    }
}

async fn same_key_replica(seed: &Seed, s3: &S3Address) -> Result<SameKeyReplica> {
    let credential = seed.credential("profile").await?;
    let profile = open_peer_as(
        test_storage().await,
        Location::profile(format!("same-key-{:016x}", seed.value())),
        credential,
    )
    .await?;
    let operator = profile
        .session(b"worker")
        .space(profile.state())
        .allow(Subject::any())
        .await?;
    let repo = profile
        .space(format!("same-key-repo-{:016x}", seed.value()))
        .create()
        .with_credential(seed.signer("repository").await?)
        .perform(&operator)
        .await?;
    let site = s3_site_address(s3);
    profile
        .secrets()
        .site(&site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let origin = connect("origin", site, repo.did(), &operator).await?;
    let branch = repo.branch("main").open().perform(&operator).await?;
    let remote_branch = origin.branch("main").open().perform(&operator).await?;
    branch
        .set_upstream(remote_branch)
        .perform(&operator)
        .await?;
    Ok(SameKeyReplica {
        operator,
        repo,
        branch,
    })
}

/// A replica acting as another principal, with no head of its own, that
/// has pulled `main` of `subject` from the S3 remote: it adopts the
/// remote's head as it is.
async fn remote_reader(
    s3: &S3Address,
    subject: &dialog_capability::Did,
) -> Result<(Peer<VolatileSpace, dialog_peer::Session>, Branch)> {
    let (operator, profile) = test_session_with_peer().await;
    let repo = profile
        .space(unique_name("same-key-reader"))
        .open()
        .perform(&operator)
        .await?;
    profile
        .secrets()
        .site(s3_site_address(s3))
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&profile)
        .await?;
    let origin = connect("origin", s3_site_address(s3), subject.clone(), &operator).await?;
    let reader = repo.branch("main").open().perform(&operator).await?;
    reader
        .set_upstream(origin.branch("main").open().perform(&operator).await?)
        .perform(&operator)
        .await?;
    reader
        .pull(crate::Download::MinimalRanges)
        .perform(&operator)
        .await?;
    Ok((operator, reader))
}

fn note(of: &str, body: &str) -> Instruction {
    Instruction::Assert(
        Fact {
            the: "note/body".parse().expect("attribute parses"),
            of: of.parse().expect("entity parses"),
            is: Value::String(body.into()),
        },
        dialog_corpus::Cardinality::Many,
    )
}

/// The notes `branch` holds, by entity.
async fn notes(
    branch: &Branch,
    env: &Peer<VolatileSpace, dialog_peer::Session>,
) -> Result<Vec<String>> {
    let mut notes = branch
        .claims()
        .select(Selector::new().the("note/body".parse()?))
        .to_owned()
        .perform(env)
        .await?
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(|fact| fact.map(|fact| fact.of.to_string()))
        .collect::<Result<Vec<_>, _>>()?;
    notes.sort();
    Ok(notes)
}

/// Push `branch`, and when the remote moved under it, pull and push
/// again, as a sync loop does: the loop a writer runs before it reports
/// its write synced. Yields how many pushes the remote refused.
async fn sync(
    branch: &Branch,
    operator: &Peer<VolatileSpace, dialog_peer::Session>,
) -> Result<usize> {
    for refused in 0..3 {
        match branch.push().perform(operator).await {
            Ok(_) => return Ok(refused),
            Err(crate::PushError::NonFastForward { .. }) => {
                branch
                    .pull(crate::Download::MinimalRanges)
                    .perform(operator)
                    .await?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::bail!("the push kept losing to the remote")
}

/// Two replicas writing with one key on one repository, with no local
/// state in common (two stateless workers holding the same signing key),
/// both build on the remote's head at edition N and each commits a
/// different fact. Each commit mints version `(O, N+1)`: the origin `O`
/// derives from the branch entity and the issuer, which the two share,
/// and the edition from the base, which they share too. The tree is not
/// part of the version (#705).
///
/// A's sync lands. Before #705, B's push was refused as not a
/// fast-forward, B's pull took A's head as seen (the "nothing new" gate
/// answers a same-origin question from editions alone), kept B's head and
/// moved the sync base to A's tree, and B's next push replaced A's head:
/// both writers were told their write synced and the remote held only
/// B's. Now B's push is refused as a writer racing itself, and so is the
/// pull a sync loop would run next, and neither writes anything: B's head
/// and sync base stay as they were, in memory and in storage, and the
/// remote keeps A's head. B's write is not lost silently: written again
/// on a replica that has not written, it lands on top of A's, and the
/// remote holds both.
#[dialog_common::test]
async fn it_refuses_a_write_racing_a_replica_sharing_its_key(s3: S3Address) -> Result<()> {
    let seed = Seed::new(0x5a3e_155e);
    let a = same_key_replica(&seed, &s3).await?;
    let b = same_key_replica(&seed, &s3).await?;

    // The remote's head at edition N, which both replicas build on.
    a.write("note:base", "base").await?;
    a.branch.push().perform(&a.operator).await?;
    b.branch
        .pull(crate::Download::MinimalRanges)
        .perform(&b.operator)
        .await?;
    assert_eq!(
        a.branch.revision(),
        b.branch.revision(),
        "both replicas start from the remote's head"
    );

    // Each writes a fact of its own on that head.
    let a_head = a.write("note:a", "from A").await?;
    let b_head = b.write("note:b", "from B").await?;
    assert_eq!(
        a_head.version(),
        b_head.version(),
        "the two commits mint one version"
    );
    assert_ne!(a_head.tree, b_head.tree, "over two different trees");

    assert_eq!(sync(&a.branch, &a.operator).await?, 0, "A's push lands");

    let tracked = b.branch.tracked();
    let pushed = b.branch.push().perform(&b.operator).await;
    assert!(
        matches!(
            &pushed,
            Err(crate::PushError::WriterRacedItself { ours, theirs, .. })
                if **ours == b_head && **theirs == a_head
        ),
        "B's push over A's head of its own version is refused: {pushed:?}"
    );
    let pulled = b
        .branch
        .pull(crate::Download::MinimalRanges)
        .perform(&b.operator)
        .await;
    assert!(
        matches!(
            &pulled,
            Err(crate::PullError::WriterRacedItself { ours, theirs, .. })
                if **ours == b_head && **theirs == a_head
        ),
        "B's pull of A's head of its own version is refused: {pulled:?}"
    );

    // Neither refusal wrote anything: not B's head, not its sync base,
    // not the remote.
    assert_eq!(
        b.branch.revision().as_ref(),
        Some(&b_head),
        "B's head stays"
    );
    assert_eq!(b.branch.tracked(), tracked, "B's sync base stays");
    let stored = b.stored().await?;
    assert_eq!(
        stored.revision().as_ref(),
        Some(&b_head),
        "B's stored head stays"
    );
    assert_eq!(stored.tracked(), tracked, "B's stored sync base stays");
    let (operator_c, c) = remote_reader(&s3, b.branch.of()).await?;
    assert_eq!(
        c.revision().as_ref(),
        Some(&a_head),
        "the remote keeps A's head"
    );
    assert_eq!(
        notes(&c, &operator_c).await?,
        vec!["note:a".to_string(), "note:base".to_string()],
        "the remote holds A's write and nothing of B's"
    );

    // B's write, made again on a replica of the same key that has not
    // written, builds on A's head and lands.
    let retry = same_key_replica(&seed, &s3).await?;
    retry
        .branch
        .pull(crate::Download::MinimalRanges)
        .perform(&retry.operator)
        .await?;
    assert_eq!(retry.branch.revision().as_ref(), Some(&a_head));
    retry.write("note:b", "from B").await?;
    assert_eq!(
        sync(&retry.branch, &retry.operator).await?,
        0,
        "the write made again lands"
    );
    c.pull(crate::Download::MinimalRanges)
        .perform(&operator_c)
        .await?;
    assert_eq!(
        notes(&c, &operator_c).await?,
        vec![
            "note:a".to_string(),
            "note:b".to_string(),
            "note:base".to_string()
        ],
        "the remote holds both writes"
    );
    Ok(())
}

/// The pull side of `it_refuses_a_write_racing_a_replica_sharing_its_key`,
/// asked first: B pulls before it pushes, and the remote's head is A's,
/// of B's own head's version over another tree.
///
/// Every context that holds one of the two heads claims the other, and
/// the "nothing new" gate answers a same-origin question from editions
/// alone (`head_observes`), so before #705 the pull kept B's head,
/// merged nothing, and moved the sync base to A's tree. Now the two heads
/// are compared first (`rival`), and the pull is refused before it
/// writes anything.
#[dialog_common::test]
async fn it_does_not_take_a_rival_head_of_one_version_as_seen(s3: S3Address) -> Result<()> {
    use super::context::rival;

    let seed = Seed::new(0x5a3e_155f);
    let a = same_key_replica(&seed, &s3).await?;
    let b = same_key_replica(&seed, &s3).await?;

    a.write("note:base", "base").await?;
    a.branch.push().perform(&a.operator).await?;
    b.branch
        .pull(crate::Download::MinimalRanges)
        .perform(&b.operator)
        .await?;
    let a_head = a.write("note:a", "from A").await?;
    let b_head = b.write("note:b", "from B").await?;
    assert_eq!(a_head.version(), b_head.version());
    assert_ne!(a_head.tree, b_head.tree);
    assert!(rival(&b_head, &a_head) && rival(&a_head, &b_head));
    assert!(!rival(&b_head, &b_head), "a head is not its own rival");
    a.branch.push().perform(&a.operator).await?;

    let tracked = b.branch.tracked();
    let pulled = b
        .branch
        .pull(crate::Download::MinimalRanges)
        .perform(&b.operator)
        .await;
    assert!(
        matches!(
            &pulled,
            Err(crate::PullError::WriterRacedItself { ours, theirs, .. })
                if **ours == b_head && **theirs == a_head
        ),
        "B's pull of A's head of its own version is refused: {pulled:?}"
    );
    assert_eq!(
        b.branch.revision().as_ref(),
        Some(&b_head),
        "B's head stays"
    );
    assert_eq!(b.branch.tracked(), tracked, "B's sync base stays");
    let stored = b.stored().await?;
    assert_eq!(stored.revision().as_ref(), Some(&b_head));
    assert_eq!(stored.tracked(), tracked);
    assert_eq!(
        notes(&b.branch, &b.operator).await?,
        vec!["note:b".to_string(), "note:base".to_string()],
        "nothing of A's head was merged into B's"
    );
    Ok(())
}

/// A rule that holds a pattern replicates as its facts: its body is in
/// format 6, so a peer that pulls the branch gets the rule and it fires
/// there, over what was pulled and over what is pulled after, and a
/// subscription there through the rule stays current. Cross-target: the
/// client runs on native and in the browser against the provisioned S3.
#[dialog_common::test]
async fn it_replicates_a_rule_that_holds_a_pattern(s3: S3Address) -> Result<()> {
    use dialog_query::concept::query::ConceptQuery;
    use dialog_query::query::Output as _;
    use dialog_query::rule::body::format_of;
    use dialog_query::types::Any;
    use dialog_query::{
        ConceptConclusion, ConceptDescriptor, DeductiveRule, MapPattern, Parameters, Pattern,
        Premise, Proposition, Term, the,
    };
    use futures_util::TryStreamExt as _;

    let text = |value: &str| Value::String(value.into());
    let concept = |field: &str, relation: &str, value_type: &str| -> Result<ConceptDescriptor> {
        Ok(serde_json::from_value(serde_json::json!({
            "with": { field: { "the": relation, "as": value_type, "cardinality": "many" } }
        }))?)
    };
    // heading(this, heading) :- payload(this, {"title": heading, ...}).
    let mut terms = Parameters::new();
    terms.insert("this".into(), Term::var("this"));
    terms.set(
        "payload".into(),
        Pattern::Map(
            MapPattern::new([(text("title"), Pattern::Term(Term::var("heading")))])?
                .with_rest(Term::<Any>::blank()),
        ),
    );
    let rule = DeductiveRule::new(
        concept("heading", "note/heading", "text:")?,
        vec![Premise::Assert(Proposition::Concept(ConceptQuery {
            predicate: concept("payload", "note/payload", "composite:map")?,
            terms,
        }))],
    )?;
    let headings = || -> Result<ConceptQuery> {
        let mut terms = Parameters::new();
        terms.insert("this".into(), Term::var("this"));
        terms.insert("heading".into(), Term::var("heading"));
        Ok(ConceptQuery {
            predicate: concept("heading", "note/heading", "text:")?,
            terms,
        })
    };
    let titles = |rows: &[ConceptConclusion]| -> Vec<(dialog_corpus::Entity, Value)> {
        let mut titles: Vec<_> = rows
            .iter()
            .filter_map(|row| {
                Some((
                    row.entity().clone(),
                    row.source().value_of("heading")?.clone(),
                ))
            })
            .collect();
        titles.sort_by(|a, b| a.0.cmp(&b.0));
        titles
    };
    let payload = |title: &str| -> Result<dialog_corpus::Composite> {
        Ok(dialog_corpus::Composite::map([(
            text("title"),
            text(title),
        )])?)
    };
    let milk: dialog_corpus::Entity = "id:milk".parse()?;
    let call: dialog_corpus::Entity = "id:call".parse()?;

    // Alice installs the rule beside a payload and pushes.
    let (alice_operator, alice_profile) = test_session_with_peer().await;
    let (alice_repo, alice_branch) =
        setup_repo_with_s3_remote(&alice_operator, &alice_profile, &s3, "pattern-rule-a").await?;
    #[allow(deprecated)]
    alice_branch
        .transaction()
        .assert(&rule)
        .assert(
            the!("note/payload")
                .of(milk.clone())
                .is(payload("Buy milk")?),
        )
        .commit()
        .publish()
        .perform(&alice_operator)
        .await?;
    assert!(
        alice_branch
            .push()
            .perform(&alice_operator)
            .await?
            .is_some()
    );

    // Bob pulls from the same remote.
    let (bob_operator, bob_profile) = test_session_with_peer().await;
    let bob_repo = bob_profile
        .space(unique_name("pattern-rule-b"))
        .open()
        .perform(&bob_operator)
        .await?;
    let bob_site = s3_site_address(&s3);
    bob_profile
        .secrets()
        .site(&bob_site)
        .save(S3Credential::new(&s3.access_key_id, &s3.secret_access_key))
        .perform(&bob_profile)
        .await?;
    let bob_origin = connect("origin", bob_site, alice_repo.did(), &bob_operator).await?;
    let bob_branch = bob_repo
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    let bob_remote = bob_origin
        .branch("main")
        .open()
        .perform(&bob_operator)
        .await?;
    bob_branch
        .set_upstream(bob_remote)
        .perform(&bob_operator)
        .await?;
    assert!(
        bob_branch
            .pull(crate::Download::MinimalRanges)
            .perform(&bob_operator)
            .await?
            .is_some()
    );

    // The rule arrived, as format 5, and fires on Bob's side.
    let sources: Vec<Fact> = bob_branch
        .claims()
        .select(
            Selector::new()
                .of(rule.this())
                .the("dialog.rule/source".parse()?),
        )
        .to_owned()
        .perform(&bob_operator)
        .await?
        .try_collect()
        .await?;
    let [source] = sources.as_slice() else {
        anyhow::bail!("one body pulled, found {}", sources.len());
    };
    assert!(
        matches!(&source.is, Value::Bytes(bytes)
            if format_of(bytes) == Some(6)),
        "the pulled body is in format 6"
    );
    let mut subscription = bob_branch.subscribe(headings()?);
    let first = subscription
        .poll(&bob_operator)
        .await?
        .expect("the initial poll evaluates");
    assert_eq!(
        titles(&first.asserted),
        vec![(milk.clone(), text("Buy milk"))]
    );

    // Alice writes another payload; once Bob pulls it the rule derives
    // its heading there and the subscription reports it.
    #[allow(deprecated)]
    alice_branch
        .transaction()
        .assert(
            the!("note/payload")
                .of(call.clone())
                .is(payload("Call mum")?),
        )
        .commit()
        .publish()
        .perform(&alice_operator)
        .await?;
    assert!(
        alice_branch
            .push()
            .perform(&alice_operator)
            .await?
            .is_some()
    );
    bob_branch
        .pull(crate::Download::MinimalRanges)
        .perform(&bob_operator)
        .await?;
    let delta = subscription
        .poll(&bob_operator)
        .await?
        .expect("the pulled payload is a delta");
    assert_eq!(titles(&delta.asserted), vec![(call, text("Call mum"))]);
    assert!(delta.retracted.is_empty());
    let rows = bob_branch
        .query()
        .select(headings()?)
        .perform(&bob_operator)
        .try_vec()
        .await?;
    assert_eq!(rows.len(), 2);
    Ok(())
}

/// A head a refused push recorded reads as stale when the watch delivers
/// it, while the branch does not hold it, and a sync on that stale head
/// takes it.
///
/// A push to a remote that moved records where the remote stands, then
/// fails with `PushError::NonFastForward`, and merges nothing. When the
/// watch then delivers that same head, it is the head recorded, so the
/// observation is `Observation::Stale`: recorded, not taken. An embedder
/// that reads a watch must sync its branch on `Stale` as on `Advanced`,
/// as `Replicate` does (`replicate.rs`), or the branch stays behind a
/// head nothing pulls.
///
/// The local S3 server refuses to watch a cell, so the test delivers the
/// head as the watch does for each head the remote answers
/// (`WatchRemoteBranch`): it observes the edition the remote holds.
#[dialog_common::test]
async fn it_observes_a_head_a_refused_push_recorded_as_stale_until_a_sync_takes_it(
    s3: S3Address,
) -> Result<()> {
    let devices = followed(&s3, "stale-after-refusal").await?;
    devices.name("user:0-0", "mine").await?;
    devices
        .alice
        .commit(stream::iter(vec![named("user:0-1", "theirs")]))
        .perform(&devices.operator)
        .await?;
    devices.alice.push().perform(&devices.operator).await?;
    let theirs = devices
        .alice
        .revision()
        .context("the author published a head")?;

    let refused = devices.bob.push().perform(&devices.env).await;
    assert!(
        matches!(refused, Err(crate::PushError::NonFastForward { .. })),
        "the remote moved, so the follower's push is refused: {refused:?}"
    );
    let Some(crate::Upstream::Remote { remote, branch, .. }) =
        devices.bob.pulls().iter().next().cloned()
    else {
        anyhow::bail!("the follower pulls from no remote");
    };
    let upstream = remote.branch(branch).open().perform(&devices.env).await?;
    assert_eq!(
        upstream.revision(),
        Some(theirs.clone()),
        "the refused push recorded the head the remote holds"
    );
    let (names, _) = devices.names_of("user:0-1").await?;
    assert!(
        !names.contains(&Value::String("theirs".into())),
        "the follower's branch does not hold the author's head: {names:?}"
    );

    let delivered = upstream
        .cache()
        .content()
        .context("the remote head is recorded")?;
    let observed = upstream.observe(delivered).perform(&devices.env).await?;
    assert_eq!(
        observed,
        crate::Observation::Stale,
        "the watch's delivery of a head already recorded is stale"
    );
    let (names, _) = devices.names_of("user:0-1").await?;
    assert!(
        !names.contains(&Value::String("theirs".into())),
        "a stale observation takes nothing into the branch: {names:?}"
    );

    devices
        .bob
        .pull(crate::Download::QueriedRanges)
        .assuming_upstream()
        .perform(&devices.env)
        .await?
        .context("the sync on the stale head takes it")?;
    for (entity, name) in [("user:0-0", "mine"), ("user:0-1", "theirs")] {
        let (names, _) = devices.names_of(entity).await?;
        assert!(
            names.contains(&Value::String(name.into())),
            "after the sync the follower holds {entity} {name:?}: {names:?}"
        );
    }
    devices.bob.push().perform(&devices.env).await?;
    Ok(())
}

/// `$race(&layered, $args...)` over a [`Layered`] keyed by `$seed`, on
/// the platform's durable storage: the filesystem natively, in a
/// directory of its own, and IndexedDB in the browser.
macro_rules! on_durable_storage {
    ($seed:expr, $s3:expr, $race:ident $(, $arg:expr)*) => {{
        use dialog_effects::storage::Directory;
        use dialog_peer::helpers::test_owned;
        #[cfg(not(target_arch = "wasm32"))]
        let (_root, storage, directory) = {
            use dialog_storage::provider::storage::NativeSpace;
            let root = tempfile::tempdir()?;
            let directory = Directory::At(root.path().to_string_lossy().into_owned());
            (
                root,
                test_owned(Storage::<NativeSpace>::default()).await,
                directory,
            )
        };
        #[cfg(target_arch = "wasm32")]
        let (storage, directory) = {
            use dialog_storage::provider::storage::WebSpace;
            (
                test_owned(Storage::<WebSpace>::default()).await,
                Directory::Temp,
            )
        };
        let location = Location::new(directory, unique_name("layered"));
        $race(&layered($seed, $s3, &storage, &location).await? $(, $arg)*).await
    }};
}

/// A [`Layered`] keyed by `seed`, in memory.
async fn layered_in_memory(seed: &Seed, s3: &S3Address) -> Result<Layered> {
    let storage = test_storage().await;
    let location = Location::profile(seed.name("layered"));
    layered(seed, s3, &storage, &location).await
}

/// Two writes into a durable layer through one replica, racing on one
/// thread, both land, on the platform's durable storage: the filesystem
/// natively, and IndexedDB in the browser.
///
/// A write through the stack commits a transaction on the primary and
/// publishes its head with a compare-and-swap. The loser of a race
/// between two of them loses that compare-and-swap with
/// `VersionMismatch`, and the stack runs it again on the new head. Every
/// note written is then in the layer.
///
/// On the filesystem the second write used to fail with "Concurrent
/// write in progress": the head's cell is written under a lock file, and
/// a second writer of the same process was refused it instead of waiting
/// its turn, so it never reached the compare-and-swap and nothing ran it
/// again. The volatile run is
/// [`it_lands_durable_writes_racing_on_one_replica_in_memory`].
#[dialog_common::test]
async fn it_lands_durable_writes_racing_on_one_replica(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    on_durable_storage!(&seed, &s3, race_durable_writes, 2)
}

/// [`it_lands_durable_writes_racing_on_one_replica`] in memory.
///
/// In memory the writes do not overlap: a write to a volatile store
/// never waits, so each runs to its end before the next begins, and none
/// loses a compare-and-swap. This checks only that they all land; the
/// race itself is the durable-storage run.
#[dialog_common::test]
async fn it_lands_durable_writes_racing_on_one_replica_in_memory(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    race_durable_writes(&layered_in_memory(&seed, &s3).await?, 2).await
}

/// Eight writes into a durable layer through one replica, racing, all
/// land, on the platform's durable storage. Each round one of the eight
/// wins the head and the others run again on it, so a write loses at
/// most seven times, inside the stack's `MAX_RERUNS` of eight.
#[dialog_common::test]
async fn it_lands_eight_durable_writes_racing_on_one_replica(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    on_durable_storage!(&seed, &s3, race_durable_writes, 8)
}

/// [`it_lands_eight_durable_writes_racing_on_one_replica`] in memory.
///
/// In memory the writes do not overlap: a write to a volatile store
/// never waits, so each runs to its end before the next begins, and none
/// loses a compare-and-swap. This checks only that they all land; the
/// race itself is the durable-storage run.
#[dialog_common::test]
async fn it_lands_eight_durable_writes_racing_on_one_replica_in_memory(
    s3: S3Address,
) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    race_durable_writes(&layered_in_memory(&seed, &s3).await?, 8).await
}

/// A write into a durable layer racing a sync of the stack, on one
/// replica, lands, and the sync returns, on the platform's durable
/// storage.
#[dialog_common::test]
async fn it_lands_a_durable_write_racing_a_sync(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    on_durable_storage!(&seed, &s3, race_a_write_and_a_sync)
}

/// [`it_lands_a_durable_write_racing_a_sync`] in memory.
///
/// In memory the writes do not overlap: a write to a volatile store
/// never waits, so each runs to its end before the next begins, and none
/// loses a compare-and-swap. This checks only that they all land; the
/// race itself is the durable-storage run.
#[dialog_common::test]
async fn it_lands_a_durable_write_racing_a_sync_in_memory(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    race_a_write_and_a_sync(&layered_in_memory(&seed, &s3).await?).await
}

/// Five rounds of `writers` writes into `layered`'s durable layer, racing,
/// each to a note of its own; then every note written is in the layer.
async fn race_durable_writes<S: PeerSpace>(layered: &Layered<S>, writers: usize) -> Result<()> {
    use futures_util::future::join_all;

    let mut notes: Vec<(String, String)> = Vec::new();
    for round in 0..5 {
        let docs = (0..writers)
            .map(|writer| format!("doc:w{writer}-{round}"))
            .collect::<Vec<_>>();
        let entities = docs
            .iter()
            .map(|doc| doc.parse::<Entity>())
            .collect::<Result<Vec<_>, _>>()?;
        let written = join_all(entities.iter().map(|doc| {
            layered
                .follower
                .assert(noted(doc, "w", &layered.notes))
                .perform(&layered.env)
        }))
        .await;
        for (writer, result) in written.into_iter().enumerate() {
            result.with_context(|| format!("round {round}: writer {writer} lands"))?;
        }
        notes.extend(docs.into_iter().map(|doc| (doc, "w".to_string())));
    }
    notes.sort();
    assert_eq!(
        notes_in(layered).await?,
        notes,
        "the layer holds every note the writers wrote"
    );
    Ok(())
}

/// Five rounds of a write into `layered`'s durable layer racing a sync of
/// the stack; then every note written is in the layer.
async fn race_a_write_and_a_sync<S: PeerSpace>(layered: &Layered<S>) -> Result<()> {
    let mut notes: Vec<(String, String)> = Vec::new();
    for round in 0..5 {
        let doc = format!("doc:s-{round}");
        let (written, synced) = futures_util::join!(
            layered
                .follower
                .assert(noted(&doc.parse()?, "s", &layered.notes))
                .perform(&layered.env),
            layered
                .follower
                .sync(crate::Download::QueriedRanges)
                .perform(&layered.env),
        );
        written.with_context(|| format!("round {round}: the write lands"))?;
        synced.with_context(|| format!("round {round}: the sync returns"))?;
        notes.push((doc, "s".into()));
    }
    notes.sort();
    assert_eq!(
        notes_in(layered).await?,
        notes,
        "the layer holds every note written beside the syncs"
    );
    Ok(())
}

/// The notes in `layered`'s durable layer but the fixture's bulk, as
/// `(doc, note)`, sorted.
async fn notes_in<S: PeerSpace>(layered: &Layered<S>) -> Result<Vec<(String, String)>> {
    use dialog_corpus::Relation;
    use dialog_query::attribute::Relation as QueryRelation;
    use dialog_query::query::Output as _;
    use dialog_query::{AttributeQuery, Term};

    let query = AttributeQuery::from(
        Term::<QueryRelation>::from(QueryRelation::from("doc/note".parse::<Relation>()?))
            .of(Term::<Entity>::var("e"))
            .is(Term::<String>::var("v")),
    )
    .with_layer(Term::Constant(Value::Entity(layered.notes.clone())));
    let claims = layered
        .follower
        .query()
        .select(query)
        .perform(&layered.env)
        .try_vec()
        .await?;
    let mut read = claims
        .into_iter()
        .filter(|claim| !claim.of.to_string().starts_with("doc:bulk-"))
        .map(|claim| match claim.is {
            Value::String(text) => Ok((claim.of.to_string(), text)),
            other => Err(anyhow::anyhow!("a note that is no text: {other:?}")),
        })
        .collect::<Result<Vec<_>>>()?;
    read.sort();
    Ok(read)
}

/// Two syncs of a stack racing on one replica both return, on the
/// platform's durable storage, and the replica's write reaches the
/// remote.
///
/// Each sync pushes the replica's head. Both push the same head from the
/// same base, so the second's publish to the remote loses the
/// compare-and-swap the first won, to the very head it meant to publish.
///
/// The remote says only that the condition failed, not what it holds,
/// so the second push reads the remote's head once, finds it is the head
/// it meant to publish, and has landed. Before, it failed on every
/// provider with "Failed to publish revision to upstream: Version
/// mismatch: expected …, found an unknown state", taking the lost
/// compare-and-swap it could not see past for its answer.
#[dialog_common::test]
async fn it_lands_two_syncs_racing_on_one_replica(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    on_durable_storage!(&seed, &s3, race_two_syncs)
}

/// [`it_lands_two_syncs_racing_on_one_replica`] in memory, where it fails
/// the same way: the race is at the remote, not in the replica's store.
#[dialog_common::test]
async fn it_lands_two_syncs_racing_on_one_replica_in_memory(s3: S3Address) -> Result<()> {
    let seed = Seed::new(415);
    let _entropy = seed.entropy();
    race_two_syncs(&layered_in_memory(&seed, &s3).await?).await
}

/// Five rounds of a write into `layered`'s durable layer, then two syncs
/// of the stack racing; then every note written is in the layer, and the
/// remote's head, as the replica recorded it, is the replica's own.
async fn race_two_syncs<S: PeerSpace>(layered: &Layered<S>) -> Result<()> {
    let mut notes: Vec<(String, String)> = Vec::new();
    for round in 0..5 {
        let doc = format!("doc:t-{round}");
        layered
            .follower
            .assert(noted(&doc.parse()?, "t", &layered.notes))
            .perform(&layered.env)
            .await?;
        notes.push((doc, "t".into()));
        let (first, second) = futures_util::join!(
            layered
                .follower
                .sync(crate::Download::QueriedRanges)
                .perform(&layered.env),
            layered
                .follower
                .sync(crate::Download::QueriedRanges)
                .perform(&layered.env),
        );
        first.with_context(|| format!("round {round}: the first sync returns"))?;
        second.with_context(|| format!("round {round}: the second sync returns"))?;
    }
    notes.sort();
    assert_eq!(
        notes_in(layered).await?,
        notes,
        "the layer holds every note written between the syncs"
    );
    let primary = layered.follower.primary();
    let Some(crate::Upstream::Remote { remote, branch, .. }) =
        primary.pulls().iter().next().cloned()
    else {
        anyhow::bail!("the primary pulls from no remote");
    };
    let upstream = remote.branch(branch).open().perform(&layered.env).await?;
    assert_eq!(
        upstream.revision().map(|head| head.tree),
        primary.revision().map(|head| head.tree),
        "the syncs published the replica's head, and recorded it"
    );
    let target = primary
        .pulls()
        .iter()
        .next()
        .map(|upstream| upstream.target())
        .context("the primary pulls from a remote")?;
    let tracked = primary.tracked();
    assert_eq!(
        tracked
            .synced
            .iter()
            .filter(|synced| synced.target == target)
            .count(),
        1,
        "one sync point is recorded for the remote"
    );
    assert_eq!(
        tracked.tree(&target),
        primary.revision().map(|head| head.tree),
        "the sync point is the head the syncs published"
    );
    Ok(())
}

/// A push that loses the remote's compare-and-swap to a head another
/// device published, on a remote that does not say what it holds, is
/// refused as `PushError::NonFastForward` naming that head, and its sync
/// point does not move.
///
/// Pushed assuming the upstream, the push writes its head without
/// reading the remote first, conditioned on the head it last recorded.
/// The author's push moved the remote since, so the write fails, and S3
/// answers that with 412 and nothing else. The push reads the remote's
/// head once to learn what it holds. Only a remote that does not say
/// what it holds takes this path: one reached on S3, as here, or an
/// access service of a release that answers a conflict with no body.
#[dialog_common::test]
async fn it_refuses_a_push_that_lost_to_another_head_at_a_remote_that_does_not_say_which(
    s3: S3Address,
) -> Result<()> {
    let devices = followed(&s3, "lost-unknown").await?;
    devices.name("user:0-0", "mine").await?;
    devices
        .alice
        .commit(stream::iter(vec![named("user:0-1", "theirs")]))
        .perform(&devices.operator)
        .await?;
    devices.alice.push().perform(&devices.operator).await?;
    let theirs = devices
        .alice
        .revision()
        .context("the author published a head")?;

    let target = devices
        .bob
        .pulls()
        .iter()
        .next()
        .map(|upstream| upstream.target())
        .context("the follower pulls from a remote")?;
    let before = devices.bob.tracked().tree(&target);
    let refused = devices
        .bob
        .push()
        .assuming_upstream()
        .perform(&devices.env)
        .await;
    assert!(
        matches!(
            &refused,
            Err(crate::PushError::NonFastForward { actual: Some(tree), .. }) if *tree == theirs.tree
        ),
        "the push is refused, naming the head the author published: {refused:?}"
    );
    assert_eq!(
        devices.bob.tracked().tree(&target),
        before,
        "a refused push does not move the sync point"
    );
    Ok(())
}

/// A push that loses the remote's compare-and-swap at a remote that does
/// not say what it holds, and then cannot read what it holds, fails with
/// that read's error: it is not taken for landed, and its sync point does
/// not move.
///
/// The remote's head cell is made to hold bytes that are no revision,
/// written there as any writer of the cell could, so the push's one read
/// of it fails to decode.
#[dialog_common::test]
async fn it_reports_a_failed_read_after_losing_at_a_remote_that_does_not_say_what_it_holds(
    s3: S3Address,
) -> Result<()> {
    use dialog_effects::memory::prelude::{
        CellExt as _, MemoryExt as _, PublishCellExt as _, SpaceExt as _,
    };

    let devices = followed(&s3, "lost-unreadable").await?;
    devices.name("user:0-0", "mine").await?;

    let Some(crate::Upstream::Remote { remote, branch, .. }) =
        devices.alice.pulls().iter().next().cloned()
    else {
        anyhow::bail!("the author pulls from no remote");
    };
    let recorded = remote
        .branch(branch.clone())
        .open()
        .perform(&devices.operator)
        .await?
        .cache()
        .content()
        .context("the author recorded the remote's head")?;
    remote
        .did()
        .writer()
        .memory()
        .space(format!("branch/{branch}"))
        .cell("revision")
        .publish(b"not a revision".to_vec(), Some(recorded.version))
        .perform(&remote.connection(&devices.operator))
        .await?;

    let target = devices
        .bob
        .pulls()
        .iter()
        .next()
        .map(|upstream| upstream.target())
        .context("the follower pulls from a remote")?;
    let before = devices.bob.tracked().tree(&target);
    let failed = devices
        .bob
        .push()
        .assuming_upstream()
        .perform(&devices.env)
        .await;
    assert!(
        matches!(&failed, Err(crate::PushError::FetchRemoteBranch(_))),
        "the push fails with the read's error, not as landed: {failed:?}"
    );
    assert_eq!(
        devices.bob.tracked().tree(&target),
        before,
        "a failed push does not move the sync point"
    );
    Ok(())
}

#[cfg(not(feature = "web-integration-tests"))]
mod endless_rules;
mod lost_blocks;
mod push_costs;
mod races;
// Native only: the cross-target job would look for its half in the browser.
#[cfg(not(feature = "web-integration-tests"))]
mod spawned;
mod undecodable;

/// A way to the remote that can be cut: a proxy before `endpoint`, and the
/// address it answers at.
#[cfg(not(feature = "web-integration-tests"))]
struct Cable {
    address: String,
    cut: std::sync::Arc<std::sync::atomic::AtomicBool>,
    open: std::sync::Arc<std::sync::Mutex<Vec<std::net::TcpStream>>>,
}

#[cfg(not(feature = "web-integration-tests"))]
impl Cable {
    fn to(endpoint: &str) -> Result<Self> {
        use std::net::{Shutdown, TcpListener, TcpStream};
        use std::sync::atomic::Ordering::SeqCst;
        let target = endpoint
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string();
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = format!("http://{}", listener.local_addr()?);
        let cut = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let open = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (cutting, opened) = (cut.clone(), open.clone());
        std::thread::spawn(move || {
            for from in listener.incoming().flatten() {
                if cutting.load(SeqCst) {
                    let _ = from.shutdown(Shutdown::Both);
                    continue;
                }
                let Ok(to) = TcpStream::connect(&target) else {
                    continue;
                };
                let mut held = opened.lock().unwrap();
                for (a, b) in [(&from, &to), (&to, &from)] {
                    let (mut a, mut b) = (a.try_clone().unwrap(), b.try_clone().unwrap());
                    held.push(a.try_clone().unwrap());
                    std::thread::spawn(move || {
                        let _ = std::io::copy(&mut a, &mut b);
                        let _ = b.shutdown(Shutdown::Both);
                    });
                }
            }
        });
        Ok(Self { address, cut, open })
    }

    fn cut(&self, cut: bool) {
        self.cut.store(cut, std::sync::atomic::Ordering::SeqCst);
        if cut {
            for stream in self.open.lock().unwrap().drain(..) {
                let _ = stream.shutdown(std::net::Shutdown::Both);
            }
        }
    }
}

#[cfg(not(feature = "web-integration-tests"))]
fn zz_effect(reads: &str) -> dialog_query::InductiveRule {
    let concept = |the: &str| serde_json::json!({ "with": { "v": { "the": the, "as": "text:" } } });
    let var = |name: &str| serde_json::json!({ "?": { "name": name } });
    serde_json::from_value(serde_json::json!({
        "assert!": concept("doc/seen"),
        "when": [{ "assert": concept(reads), "where": { "this": var("this"), "v": var("v") } }]
    }))
    .expect("the effect compiles")
}

/// Where a plain write lands with the remote away, by what it writes: no rule
/// runs, so nothing but the write itself can ask the remote.
#[dialog_common::test]
async fn zz_where_a_write_lands(s3: S3Address) -> Result<()> {
    use crate::Download;
    let mut at = 0;
    for run in 0..3 {
        for pulls in ["none", "minimal", "queried", "operational"] {
            for kind in [
                "the same entity, a text among the others",
                "the same entity, a text beside its last",
                "a new entity, a text beside its last",
                "a new entity, a text among the others",
                "an entity never read, a text beside its last",
            ] {
                at += 1;
                let download = || match pulls {
                    "queried" => Download::QueriedRanges,
                    "operational" => Download::Operational,
                    _ => Download::MinimalRanges,
                };
                let (operator, profile) = test_session_with_peer().await;
                let (alice_repo, alice) =
                    setup_repo_with_s3_remote(&operator, &profile, &s3, &format!("where-a{at}"))
                        .await?;
                for batch in 0..40 {
                    alice
                        .commit(stream::iter(residents(batch)))
                        .perform(&operator)
                        .await?;
                }
                alice.push().perform(&operator).await?;
                let cable = Cable::to(&s3.endpoint)?;
                let site = S3SiteAddress::builder(&cable.address)
                    .region("us-east-1")
                    .bucket(&s3.bucket)
                    .build()
                    .unwrap();
                let authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
                profile
                    .secrets()
                    .site(&site)
                    .save(authorization)
                    .perform(&profile)
                    .await?;
                let env = Counting::new(operator.clone());
                let bob_repo = profile
                    .space(unique_name(&format!("where-b{at}")))
                    .open()
                    .perform(&env)
                    .await?;
                let origin = connect("cable", site, alice_repo.did(), &env).await?;
                let bob = bob_repo.branch("main").open().perform(&env).await?;
                let remote = origin.branch("main").open().perform(&env).await?;
                bob.set_upstream(remote).perform(&env).await?;
                bob.pull(download()).perform(&env).await?;
                for text in ["resident-20-7 a", "resident-20-7 b"] {
                    bob.commit(stream::iter(vec![named("user:20-7", text)]))
                        .perform(&env)
                        .await?;
                }
                bob.push().perform(&env).await?;
                if pulls != "none" {
                    alice
                        .pull(Download::MinimalRanges)
                        .perform(&operator)
                        .await?;
                    for batch in 40..48 {
                        alice
                            .commit(stream::iter(residents(batch)))
                            .perform(&operator)
                            .await?;
                    }
                    alice.push().perform(&operator).await?;
                    bob.pull(download()).perform(&env).await?;
                }
                cable.cut(true);
                crate::HeldCaches::of(&env).clear();
                let (mut lands, mut tried) = (0, 0);
                for (n, batch) in [3usize, 9, 14, 27, 33, 38].into_iter().enumerate() {
                    let spot = (batch * 11 + run * 17) % 75;
                    let among = format!("resident-{batch}-{spot} edited");
                    let beside = format!("resident-20-7 c{n}");
                    let fresh = format!("user:{batch}-{spot}-new{at}");
                    let far = format!("user:{batch}-{spot}");
                    let (of, is) = match kind {
                        "the same entity, a text among the others" => {
                            ("user:20-7".to_string(), among)
                        }
                        "the same entity, a text beside its last" => {
                            ("user:20-7".to_string(), beside)
                        }
                        "a new entity, a text beside its last" => (fresh, beside),
                        "a new entity, a text among the others" => (fresh, among),
                        _ => (far, beside),
                    };
                    tried += 1;
                    match bob
                        .commit(stream::iter(vec![named(&of, &is)]))
                        .perform(&env)
                        .await
                    {
                        Ok(_) => lands += 1,
                        Err(error) => println!(
                            "ZW error {}",
                            format!("{error}").chars().take(110).collect::<String>()
                        ),
                    }
                }
                println!("ZW run={run} pull={pulls} | {kind} | lands {lands} of {tried}");
                cable.cut(false);
            }
        }
    }
    Ok(())
}

/// What a save does with the remote away, after a pull with each `Download`.
#[cfg(not(feature = "web-integration-tests"))]
#[dialog_common::test]
async fn zz_saves_with_the_remote_away(s3: S3Address) -> Result<()> {
    use crate::Download;
    macro_rules! save {
        ($branch:expr, $env:expr, $the:expr, $of:expr, $is:expr) => {{
            let the: dialog_corpus::Relation = $the.parse()?;
            let _ = &the;
            let mut changes = Changes::new();
            changes.associate(
                $the.parse()?,
                $of.parse()?,
                Value::String($is.to_string()),
                dialog_corpus::Cardinality::Many,
            );
            $branch
                .transaction()
                .assert(changes)
                .commit()
                .publish()
                .perform($env)
                .await
        }};
    }
    let mut at = 0;
    for (size, run) in [(4, 0), (40, 0), (40, 1), (40, 2), (40, 100), (40, 101)] {
        for pulls in ["none", "minimal", "queried", "operational", "everything"] {
            if size > 4 && !["minimal", "queried"].contains(&pulls) {
                continue;
            }
            for reads in [None, Some("user/name"), Some("other/name")] {
                for (same, ahead) in [(false, false), (true, false), (false, true)] {
                    at += 1;
                    let download = || match pulls {
                        "queried" => Download::QueriedRanges,
                        "operational" => Download::Operational,
                        "everything" => Download::Everything,
                        _ => Download::MinimalRanges,
                    };
                    let (operator, profile) = test_session_with_peer().await;
                    let (alice_repo, alice) =
                        setup_repo_with_s3_remote(&operator, &profile, &s3, &format!("cut-a{at}"))
                            .await?;
                    if let Some(reads) = reads {
                        alice
                            .transaction()
                            .assert(zz_effect(reads))
                            .commit()
                            .publish()
                            .perform(&operator)
                            .await?;
                    }
                    for batch in 0..size {
                        alice
                            .commit(stream::iter(residents(batch)))
                            .perform(&operator)
                            .await?;
                    }
                    save!(alice, &operator, "user/name", "user:0-0", "alice")?;
                    alice.push().perform(&operator).await?;

                    let cable = Cable::to(&s3.endpoint)?;
                    let site = S3SiteAddress::builder(&cable.address)
                        .region("us-east-1")
                        .bucket(&s3.bucket)
                        .build()
                        .unwrap();
                    let authorization = S3Credential::new(&s3.access_key_id, &s3.secret_access_key);
                    profile
                        .secrets()
                        .site(&site)
                        .save(authorization)
                        .perform(&profile)
                        .await?;
                    let env = Counting::new(operator.clone());
                    let bob_repo = profile
                        .space(unique_name(&format!("cut-b{at}")))
                        .open()
                        .perform(&env)
                        .await?;
                    let origin = connect("cable", site, alice_repo.did(), &env).await?;
                    let bob = bob_repo.branch("main").open().perform(&env).await?;
                    let remote = origin.branch("main").open().perform(&env).await?;
                    bob.set_upstream(remote).perform(&env).await?;
                    bob.pull(download()).perform(&env).await?;
                    // Bob works where it will work later.
                    save!(bob, &env, "user/name", "user:0-0", "first")?;
                    save!(bob, &env, "user/name", "user:0-0", "second")?;
                    bob.push().perform(&env).await?;

                    if pulls != "none" {
                        alice
                            .pull(Download::MinimalRanges)
                            .perform(&operator)
                            .await?;
                        if same {
                            save!(alice, &operator, "user/name", "user:0-0", "renamed")?;
                        }
                        for batch in size..size + 8 {
                            alice
                                .commit(stream::iter(residents(batch)))
                                .perform(&operator)
                                .await?;
                        }
                        // Facts that change where Bob never was.
                        save!(alice, &operator, "user/name", "user:2-40", "far")?;
                        alice.push().perform(&operator).await?;
                        if ahead {
                            save!(bob, &env, "user/name", "user:0-0", "ahead")?;
                        }
                        bob.pull(download()).perform(&env).await?;
                    }
                    let line = run >= 100;
                    cable.cut(!line);
                    crate::HeldCaches::of(&env).clear();
                    env.reset();
                    let waited;
                    let saved = if line {
                        let (saved, rounds) = env
                            .rounds(crate::helpers::Order::Together, async {
                                save!(bob, &env, "user/name", "user:0-0", "offline")
                            })
                            .await;
                        waited = rounds.len();
                        saved
                    } else {
                        waited = 0;
                        save!(bob, &env, "user/name", "user:0-0", "offline")
                    };
                    let asked = env.count("Hydrate");
                    let raw = match &saved {
                        Ok(_) => "-".to_string(),
                        Err(_) => {
                            let raw = bob
                                .commit(stream::iter(vec![named("user:0-0", "raw")]))
                                .perform(&env)
                                .await;
                            match raw {
                                Ok(_) => "lands".into(),
                                Err(error) => format!("refused: {error}"),
                            }
                        }
                    };
                    let told = |error: &CommitError| {
                        format!("{error:?}").chars().take(150).collect::<String>()
                    };
                    cable.cut(false);
                    let back = save!(bob, &env, "user/name", "user:0-0", "back");
                    println!(
                        "ZZ size={size} run={run} pull={pulls} line={line} waited={waited} effect={} same={same} ahead={ahead}: {} asked={asked} without-rules={} back={}",
                        reads.unwrap_or("none"),
                        match &saved {
                            Ok(_) => "LANDS".to_string(),
                            Err(error) => format!("REFUSED {}", told(error)),
                        },
                        raw.chars().take(120).collect::<String>(),
                        back.is_ok(),
                    );
                }
            }
        }
    }
    Ok(())
}
