//! Two processes that start an app for the first time at once go on as one
//! peer, and the app opens again afterwards.
//!
//! Native only, as a test cannot start a browser's tabs. There
//! `first_create_tests` in `dialog-storage` has several stores create one key,
//! and one space, over IndexedDB at once, and
//! `it_adds_a_store_beside_those_another_context_adds` covers what differs
//! between tabs: each has a connection of its own to the database.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::yield_now;
use std::time::{Duration, Instant};

use dialog_effects::storage::{Directory, Location};
use dialog_identity::OpenCredential;
use dialog_storage::provider::storage::{CredentialStore, NativeSpace, Storage};
use dialog_varsig::{Did, Principal as _};

use super::Peer;
use crate::helpers::{test_grant, test_owned, test_state};

const ROUNDS: usize = 40;

/// Set in a child run of this test: which of the two processes it is.
const PROCESS: &str = "DIALOG_FIRST_START_PROCESS";

/// Set in a child run of this test: the directory of all rounds.
const ROOT: &str = "DIALOG_FIRST_START_ROOT";

/// One start of the app in `directory`: open its key, then a peer whose home
/// is there too. Yields who the peer is.
async fn start(directory: &Path) -> anyhow::Result<Did> {
    let base = Directory::At(directory.to_string_lossy().into_owned());
    let key = OpenCredential::open("app")
        .at(base.clone())
        .perform(&CredentialStore::<NativeSpace>::new())
        .await?;
    let peer = Peer::new(key.clone())
        .at(Location::new(base.clone(), "home"))
        .with(test_owned(Storage::<NativeSpace>::new()).await)
        .space(test_state(&key.did()))
        .grant(test_grant().await)
        .base(base)
        .await?;
    Ok(peer.did())
}

fn round_of(root: &Path, round: usize) -> PathBuf {
    root.join(format!("round-{round}"))
}

/// The child: start in each round's directory at the moment the other child
/// does, and leave who it was, or why it failed, beside it.
async fn child(process: &str, root: &Path) -> anyhow::Result<()> {
    let other = if process == "a" { "b" } else { "a" };
    for round in 0..ROUNDS {
        fs::write(root.join(format!("{process}-{round}.ready")), b"")?;
        let waiting = Instant::now();
        while !root.join(format!("{other}-{round}.ready")).exists() {
            anyhow::ensure!(
                waiting.elapsed() < Duration::from_secs(60),
                "the other process is gone"
            );
            yield_now();
        }
        let said = match start(&round_of(root, round)).await {
            Ok(peer) => peer.to_string(),
            Err(error) => format!("failed: {error}"),
        };
        fs::write(root.join(format!("{process}-{round}.said")), said)?;
    }
    Ok(())
}

#[dialog_common::test]
async fn it_is_one_peer_when_two_processes_start_first_at_once() -> anyhow::Result<()> {
    if let (Ok(process), Some(root)) = (env::var(PROCESS), env::var_os(ROOT)) {
        return child(&process, Path::new(&root)).await;
    }

    let root = tempfile::tempdir()?;
    let mut children = Vec::new();
    for process in ["a", "b"] {
        children.push(
            Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "peer::first_start_tests::it_is_one_peer_when_two_processes_start_first_at_once",
                    "--nocapture",
                ])
                .env(PROCESS, process)
                .env(ROOT, root.path())
                .stdout(Stdio::null())
                .spawn()?,
        );
    }
    for mut child in children {
        assert!(child.wait()?.success(), "a process failed");
    }

    let mut apart = Vec::new();
    for round in 0..ROUNDS {
        let said =
            |process| fs::read_to_string(root.path().join(format!("{process}-{round}.said")));
        let again = match start(&round_of(root.path(), round)).await {
            Ok(peer) => peer.to_string(),
            Err(error) => format!("failed: {error}"),
        };
        let (a, b) = (said("a")?, said("b")?);
        if a != b || a != again || a.starts_with("failed") {
            apart.push(format!("round {round}: {a} and {b}, then {again}"));
        }
    }
    assert!(
        apart.is_empty(),
        "{} of {ROUNDS} rounds: {apart:#?}",
        apart.len()
    );
    Ok(())
}
