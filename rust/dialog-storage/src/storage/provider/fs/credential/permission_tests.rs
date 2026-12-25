//! Who may read a signing key or a site secret on disk.
//!
//! Unix only. On Windows a file takes the permissions of its directory, and
//! on the web nothing outside the origin reads its storage.
//!
//! The process's umask may take the group's rights away from any new file, so
//! what a group is left is compared with what a plain file of the same
//! directory leaves it.

use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use dialog_credentials::Credential;
use dialog_effects::credential::{CredentialError, Secret};
use dialog_effects::prelude::*;
use dialog_effects::storage::{Directory, Location};
use dialog_varsig::Principal as _;

use super::super::FileSystem;
use crate::helpers::{test_credential, unique_did};
use crate::resource::Resource as _;

fn mode(path: &Path) -> u32 {
    let held = fs::metadata(path).expect("a file");
    held.permissions().mode() & 0o777
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("its owner sets it");
}

/// A provider over a directory of its own. The directories of its keys and
/// its site secrets are made as dialog makes them, under the umask.
struct Kept {
    root: tempfile::TempDir,
    provider: FileSystem,
}

impl Kept {
    /// The directory the app was given, of `mode`.
    async fn within(mode: u32) -> anyhow::Result<Self> {
        let root = tempfile::tempdir()?;
        set_mode(root.path(), mode);
        let directory = Directory::At(root.path().to_string_lossy().into_owned());
        let provider = FileSystem::open(&Location::new(directory, "space")).await?;
        Ok(Self { root, provider })
    }

    fn keys(&self) -> PathBuf {
        self.root.path().join("space/credential/key")
    }

    fn sites(&self) -> PathBuf {
        self.root.path().join("space/credential/site")
    }

    /// The one file in the directory of site secrets.
    fn site(&self) -> PathBuf {
        let mut files = fs::read_dir(self.sites()).expect("a directory");
        files.next().expect("a file").expect("an entry").path()
    }
}

#[dialog_common::test]
async fn it_keeps_a_secret_to_its_owner() -> anyhow::Result<()> {
    let kept = Kept::within(0o755).await?;
    let did = unique_did().await;
    let created = did.clone().credential().key("created");
    created
        .create(test_credential().await)
        .perform(&kept.provider)
        .await?;
    let saved = did.clone().credential().key("saved");
    saved
        .save(test_credential().await)
        .perform(&kept.provider)
        .await?;
    let site = did.credential().site("example.com");
    site.save(Secret::from(vec![1u8, 2, 3]))
        .perform(&kept.provider)
        .await?;

    assert_eq!(mode(&kept.keys().join("created")), 0o600);
    assert_eq!(mode(&kept.keys().join("saved")), 0o600);
    assert_eq!(mode(&kept.site()), 0o600);
    Ok(())
}

#[dialog_common::test]
async fn it_shares_a_secret_with_the_group_that_shares_its_directory() -> anyhow::Result<()> {
    let kept = Kept::within(0o2775).await?;
    let plain = kept.root.path().join("plain");
    fs::write(&plain, b"")?;
    let shared = 0o600 | (mode(&plain) & 0o040);
    let key = unique_did().await.credential().key("app");
    key.clone()
        .create(test_credential().await)
        .perform(&kept.provider)
        .await?;
    assert_eq!(mode(&kept.keys().join("app")), shared);

    // The directories dialog makes under umask 022, which leaves the group no
    // right to write to them.
    for directory in [
        kept.keys(),
        kept.root.path().join("space/credential"),
        kept.root.path().join("space"),
    ] {
        set_mode(&directory, 0o2755);
    }
    key.save(test_credential().await)
        .perform(&kept.provider)
        .await?;
    assert_eq!(mode(&kept.keys().join("app")), shared);
    Ok(())
}

/// A public key is no secret, and stays as readable as any file.
#[dialog_common::test]
async fn it_leaves_a_public_key_as_readable_as_any_file() -> anyhow::Result<()> {
    let kept = Kept::within(0o755).await?;
    let plain = kept.root.path().join("plain");
    fs::write(&plain, b"")?;
    let public = Credential::from(
        test_credential()
            .await
            .signer()
            .expect("a signer")
            .verifier(),
    );
    let key = unique_did().await.credential().key("app");
    key.clone()
        .create(public.clone())
        .perform(&kept.provider)
        .await?;
    let path = kept.keys().join("app");
    assert_eq!(mode(&path), mode(&plain));

    set_mode(&path, 0o644);
    let loaded = key.load().perform(&kept.provider).await?;
    assert_eq!(loaded.did(), public.did());
    assert_eq!(mode(&path), 0o644);
    Ok(())
}

/// A secret left readable by everyone, by an earlier release above all, ends
/// readable by those a new one would be, and is the same secret.
#[dialog_common::test]
async fn it_takes_a_secret_from_everyone_once_it_is_loaded() -> anyhow::Result<()> {
    for (directory, left, narrowed) in [
        (0o755, 0o644, 0o600),
        (0o755, 0o664, 0o600),
        (0o2775, 0o644, 0o640),
        (0o2775, 0o664, 0o660),
        // Not readable by everyone: its owner chose who may.
        (0o755, 0o640, 0o640),
        (0o755, 0o400, 0o400),
        // Everyone may write to the directory: shared with everyone.
        (0o777, 0o644, 0o644),
        // As in `/tmp`, everyone may, but none to what is another's.
        (0o1777, 0o644, 0o600),
    ] {
        let kept = Kept::within(directory).await?;
        let did = unique_did().await;
        let key = did.clone().credential().key("app");
        let credential = test_credential().await;
        key.clone()
            .save(credential.clone())
            .perform(&kept.provider)
            .await?;
        let site = did.credential().site("example.com");
        site.clone()
            .save(Secret::from(vec![7u8]))
            .perform(&kept.provider)
            .await?;
        let path = kept.keys().join("app");
        for made in [kept.keys(), kept.sites()] {
            set_mode(&made, 0o755);
        }
        set_mode(&path, left);
        set_mode(&kept.site(), left);

        let loaded = key.load().perform(&kept.provider).await?;
        assert_eq!(loaded.did(), credential.did());
        let secret = site.load().perform(&kept.provider).await?;
        assert_eq!(secret.as_bytes(), &[7u8]);
        assert_eq!(mode(&path), narrowed, "{directory:o} {left:o}");
        assert_eq!(mode(&kept.site()), narrowed, "{directory:o} {left:o}");
    }
    Ok(())
}

/// The directory the app is given may be named by a symlink, which says
/// nothing of what is above it.
#[dialog_common::test]
async fn it_shares_a_secret_below_a_directory_named_by_a_symlink() -> anyhow::Result<()> {
    let kept = Kept::within(0o2775).await?;
    fs::create_dir(kept.root.path().join("below"))?;
    set_mode(&kept.root.path().join("below"), 0o2755);
    let elsewhere = tempfile::tempdir()?;
    let named = elsewhere.path().join("named");
    std::os::unix::fs::symlink(kept.root.path().join("below"), &named)?;
    let directory = Directory::At(named.to_string_lossy().into_owned());
    let provider = FileSystem::open(&Location::new(directory, "space")).await?;
    let key = unique_did().await.credential().key("app");
    key.clone()
        .save(test_credential().await)
        .perform(&provider)
        .await?;
    let path = kept.root.path().join("below/space/credential/key/app");
    set_mode(&path, 0o664);
    key.load().perform(&provider).await?;
    assert_eq!(mode(&path), 0o660);
    Ok(())
}

/// What does not load as a credential is not touched.
#[dialog_common::test]
async fn it_leaves_a_file_that_is_no_credential() -> anyhow::Result<()> {
    let kept = Kept::within(0o755).await?;
    fs::create_dir_all(kept.keys())?;
    let path = kept.keys().join("app");
    fs::write(&path, b"no credential")?;
    set_mode(&path, 0o644);
    let key = unique_did().await.credential().key("app");
    let loaded = key.load().perform(&kept.provider).await;
    assert!(matches!(loaded, Err(CredentialError::Corrupted(_))));
    assert_eq!(mode(&path), 0o644);
    Ok(())
}
