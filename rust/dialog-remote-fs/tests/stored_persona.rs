//! A peer's space that v0.5.1 wrote is opened as the same persona (#2035).
//!
//! What a person is across their devices was called an account until 0.6, and
//! the vault of it is stored by that name still: a commit that gave it another
//! would take the space from every device on 0.5, which reads no head this
//! release writes. No test here can run v0.5.1, so `fixtures` holds the files
//! it left: a peer with a persona, guarded by one custodian, and one space.
//! The program that made them is `zz_persona.rs` on `wip/tools-2035`.
#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::io;
use std::path::Path;

use anyhow::{Context as _, Result};
use dialog_capability::Subject;
use dialog_credentials::{Ed25519Signer, SignerCredential};
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_grant, test_owned, test_state};
use dialog_peer::{Peer, SpaceVaultExt as _};
use dialog_repository::RepositoryExt as _;
use dialog_repository::secrets::{self, PERSONA};
use dialog_storage::provider::storage::{NativeSpace, Storage};
use dialog_varsig::Principal as _;
use ruzstd::decoding::StreamingDecoder;

/// The persona v0.5.1 made, and the space it opened.
const MADE: &str = "did:key:z6MkgSb9yLXA7LKLf7A6RQ8gUBZNQSXmWhiEJo99ydBSERV5";
const SPACE: &str = "did:key:z6MkuVwMvsHUMUMj1wB3ZuCY1MntdmDvqLH7wS9KzKjMSQ31";

async fn key(seed: u8) -> Result<SignerCredential> {
    let signer = Ed25519Signer::import(&[seed; 32]).await?;
    Ok(SignerCredential::from(signer))
}

/// Put the files v0.5.1 left under `root`.
fn unpack(root: &Path) -> Result<()> {
    let packed = include_bytes!("fixtures/persona-0.5.1.json.zst");
    let mut unpacked = Vec::new();
    io::copy(&mut StreamingDecoder::new(&packed[..])?, &mut unpacked)?;
    let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
    for (path, held) in files {
        let bytes = (0..held.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
            .collect::<Result<Vec<u8>, _>>()?;
        let path = root.join(path);
        std::fs::create_dir_all(path.parent().context("a file is in a directory")?)?;
        std::fs::write(path, bytes)?;
    }
    Ok(())
}

/// The peer that wrote them, opened anew and not onboarded.
async fn open(root: &Path) -> Result<Peer<NativeSpace>> {
    let me = key(7).await?;
    let base = Directory::At(root.to_string_lossy().into_owned());
    let peer = Peer::new(me.clone())
        .at(Location::new(base, "home"))
        .space(test_state(&me.did()))
        .with(test_owned(Storage::<NativeSpace>::new()).await)
        .grant(test_grant().await)
        .build()
        .await?;
    Ok(peer)
}

/// The persona is found, its custodian opens it, and the space under it opens,
/// all with nothing written, so v0.5.1 goes on reading what it wrote. A space
/// this release adds is the same persona's.
#[dialog_common::test]
async fn it_acts_for_the_persona_an_earlier_release_stored() -> Result<()> {
    let root = tempfile::tempdir()?;
    unpack(root.path())?;
    let custodian = key(8).await?;

    let peer = open(root.path()).await?;
    let head = peer.state().revision().context("v0.5.1 left a head")?;
    let persona = peer.authority().await?;
    assert_eq!(persona.to_string(), MADE);
    let vault = peer.state().vault(PERSONA).load().via(&custodian);
    assert_eq!(*vault.perform(&peer).await?.did(), persona);
    assert_eq!(
        secrets::members(peer.state(), &persona, &peer).await?,
        [custodian.did()]
    );
    let session = peer.session(b"persona").space(peer.state());
    let session = session.allow(Subject::any()).await?;
    let space = peer.space("space").open().perform(&session).await?;
    assert_eq!(space.did().to_string(), SPACE);
    assert_eq!(
        peer.state().revision(),
        Some(head.clone()),
        "nothing written"
    );

    peer.space("another").open().perform(&session).await?;
    let peer = open(root.path()).await?;
    assert_ne!(peer.state().revision(), Some(head), "a space is recorded");
    assert_eq!(peer.authority().await?, persona);
    Ok(())
}

/// After the migration of the branch that keeps its state, the peer acts for the
/// same persona, by the name v0.5.1 stored, and what is under it opens and is
/// written to, also after the peer is opened anew. So it is where this release
/// had written to that branch before.
#[dialog_common::test]
async fn it_acts_for_the_same_persona_once_its_state_is_migrated() -> Result<()> {
    for before in [false, true] {
        let root = tempfile::tempdir()?;
        unpack(root.path())?;
        let custodian = key(8).await?;
        let mut peer = open(root.path()).await?;
        if before {
            let session = peer.session(b"persona").space(peer.state());
            let session = session.allow(Subject::any()).await?;
            peer.space("another").open().perform(&session).await?;
            peer = open(root.path()).await?;
        }
        peer.state().migrate().perform(&peer).await?;
        for turn in ["moved", "opened anew"] {
            if turn == "opened anew" {
                peer = open(root.path()).await?;
            }
            let state = peer.state();
            let persona = peer.authority().await?;
            assert_eq!(persona.to_string(), MADE, "{turn}");
            // The word itself, so that another value of `PERSONA` fails here.
            let vault = state.vault("account").load().via(&custodian);
            assert_eq!(*vault.perform(&peer).await?.did(), persona, "{turn}");
            let root = secrets::root(state, PERSONA, &peer).await?;
            assert_eq!(root.as_ref(), Some(&persona), "{turn}");
            let other = secrets::root(state, "persona", &peer).await?;
            assert_eq!(other, None, "{turn}");
            let members = secrets::members(state, &persona, &peer).await?;
            assert_eq!(members, [custodian.did()], "{turn}");
            let session = peer.session(b"persona").space(state);
            let session = session.allow(Subject::any()).await?;
            let space = peer.space("space").open().perform(&session).await?;
            assert_eq!(space.did().to_string(), SPACE, "{turn}");
            let again = state.migrate().perform(&peer).await?;
            assert!(again.revision.is_none(), "{turn}: it moves once");
            let new = peer.space(format!("new-{}", turn.len()));
            new.open().perform(&session).await?;
            assert_eq!(peer.authority().await?, persona, "{turn}: after a write");
        }
    }
    Ok(())
}
