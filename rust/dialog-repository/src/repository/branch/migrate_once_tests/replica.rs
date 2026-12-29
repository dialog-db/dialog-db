//! Opens a replica an earlier release wrote, one of the `.json.zst` files
//! beside this one (see `README.md`), for the tests of the crates that read
//! one. Each names this file as a module of its own.

use anyhow::Result;
use dialog_capability::Subject;
use dialog_effects::storage::{Directory, Location};
use dialog_peer::helpers::{test_grant, test_state, test_system};
use dialog_peer::{OpenCredential, Peer, Session};
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::Principal as _;
use ruzstd::decoding::StreamingDecoder;
use std::collections::BTreeMap;
use std::path::Path;
use std::{fs, io};
use tempfile::TempDir;

/// The space of the peer a replica is unpacked as.
pub const SPACE: &str = "moved";

/// A replica an earlier release wrote, open on this one.
pub struct Replica {
    pub peer: Peer<NativeSpace>,
    pub session: Peer<NativeSpace, Session>,
    /// Its directory, gone with it.
    pub _root: TempDir,
}

impl Replica {
    pub async fn open(packed: &[u8]) -> Result<Self> {
        let root = tempfile::tempdir()?;
        unpack(packed, root.path())?;
        Self::over(root).await
    }

    /// Another process over the same directory.
    #[allow(dead_code)]
    pub async fn again(self) -> Result<Self> {
        let Self {
            peer,
            session,
            _root,
        } = self;
        drop((peer, session));
        Self::over(_root).await
    }

    /// The replica a directory holds.
    pub async fn over(root: TempDir) -> Result<Self> {
        let base = Directory::At(root.path().to_string_lossy().into_owned());
        let credential = OpenCredential::open("peer")
            .at(base.clone())
            .perform(&CredentialStore::<NativeSpace>::default())
            .await?;
        let peer = Peer::new(credential.clone())
            .at(Location::new(base.clone(), "peer"))
            .with(Storage::<NativeSpace>::default().owned_by(test_system().await.did()))
            .space(test_state(&credential.did()))
            .grant(test_grant().await)
            .base(base)
            .await?;
        let session = peer
            .session(b"test")
            .space(peer.state())
            .allow(Subject::any())
            .await?;
        Ok(Self {
            peer,
            session,
            _root: root,
        })
    }
}

pub fn unpack(packed: &[u8], root: &Path) -> Result<()> {
    let mut unpacked = Vec::new();
    io::copy(&mut StreamingDecoder::new(packed)?, &mut unpacked)?;
    let files: BTreeMap<String, String> = serde_json::from_slice(&unpacked)?;
    for (path, held) in files {
        let bytes: Vec<u8> = (0..held.len())
            .step_by(2)
            .map(|at| u8::from_str_radix(&held[at..at + 2], 16))
            .collect::<Result<_, _>>()?;
        // Its peer recorded the replica in the directory it was written in. By
        // a name it has no record of, it is looked for here.
        let path = match path.strip_prefix("replica/") {
            Some(path) => root.join(SPACE).join(path),
            None => root.join(path),
        };
        fs::create_dir_all(path.parent().expect("a file is in a directory"))?;
        fs::write(path, bytes)?;
    }
    Ok(())
}
