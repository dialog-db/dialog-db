//! CertificateStore for filesystem storage.
//!
//! Layout: `{space_root}/certificate/{audience}/{subject}/{issuer}.{hash}`

use base58::ToBase58;
use dialog_capability::access::{
    AuthorizeError, Certificate, CertificateStore, Delegation, Export, Forget, Protocol, Prove,
    Retain,
};
use dialog_capability::{Capability, Policy, Provider};
use dialog_common::{ConditionalSend, ConditionalSync};
use dialog_varsig::Did;

use super::{FileSystem, FileSystemError, FileSystemHandle};

const CERTIFICATE: &str = "certificate";

/// Whether a directory entry is a save's staging file, not a certificate:
/// [`FileSystemHandle::write_atomic`] stages beside its target, under a
/// name ending in `.tmp`, before renaming it into place. Read as a
/// certificate, a staged copy would list the certificate twice.
fn staging(entry: &str) -> bool {
    entry.ends_with(".tmp")
}

impl FileSystem {
    /// Returns the handle for this space's certificate directory.
    pub fn certificate(&self) -> Result<FileSystemHandle, FileSystemError> {
        self.resolve(CERTIFICATE)
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl<P: Protocol> CertificateStore<P> for FileSystem
where
    P::Certificate: ConditionalSend + ConditionalSync,
{
    /// List certificates where `audience` is the recipient and `subject`
    /// is either the specific subject DID or, when `None`, a
    /// [powerline](https://github.com/ucan-wg/delegation?tab=readme-ov-file#powerline)
    /// delegation that applies to any subject.
    async fn list(
        &self,
        audience: &Did,
        subject: Option<&Did>,
    ) -> Result<Vec<P::Certificate>, AuthorizeError> {
        let subject_segment = match subject {
            Some(did) => did.to_string(),
            None => "_".to_string(),
        };

        // Resolve certificate/{audience}/{subject} directory
        let dir = match self
            .certificate()
            .and_then(|c| c.resolve(audience.as_ref()))
            .and_then(|c| c.resolve(&subject_segment))
        {
            Ok(dir) => dir,
            Err(_) => return Ok(Vec::new()),
        };

        let entries = match dir.list().await {
            Ok(entries) => entries,
            Err(_) => return Ok(Vec::new()),
        };

        let mut certificates = Vec::new();
        for entry in entries.iter().filter(|entry| !staging(entry)) {
            let handle = dir.resolve(entry)?;
            if let Ok(bytes) = handle.read().await
                && let Ok(cert) = <P::Certificate as Certificate>::decode(&bytes)
            {
                certificates.push(cert);
            }
        }

        Ok(certificates)
    }

    /// Walk `certificate/{audience}/{subject}/` and decode every stored
    /// certificate, for migration.
    async fn export(&self) -> Result<Vec<P::Certificate>, AuthorizeError> {
        let root = match self.certificate() {
            Ok(root) => root,
            Err(_) => return Ok(Vec::new()),
        };
        let audiences = match root.list().await {
            Ok(entries) => entries,
            Err(_) => return Ok(Vec::new()),
        };

        let mut certificates = Vec::new();
        for audience in audiences {
            let audience_dir = root.resolve(&audience)?;
            let subjects = match audience_dir.list().await {
                Ok(entries) => entries,
                Err(_) => continue,
            };
            for subject in subjects {
                let subject_dir = audience_dir.resolve(&subject)?;
                let entries = match subject_dir.list().await {
                    Ok(entries) => entries,
                    Err(_) => continue,
                };
                for entry in entries.iter().filter(|entry| !staging(entry)) {
                    let handle = subject_dir.resolve(entry)?;
                    if let Ok(bytes) = handle.read().await
                        && let Ok(cert) = <P::Certificate as Certificate>::decode(&bytes)
                    {
                        certificates.push(cert);
                    }
                }
            }
        }

        Ok(certificates)
    }

    /// Delete each certificate's file, recomputing the same
    /// `certificate/{audience}/{subject}/{issuer}.{hash}` path `save`
    /// writes. Absent files are a no-op.
    async fn forget(&self, certificates: &[P::Certificate]) -> Result<(), AuthorizeError> {
        for cert in certificates {
            let bytes = cert.encode()?;
            let id = blake3::hash(&bytes).as_bytes().to_base58();
            let subject_segment = match cert.subject() {
                Some(did) => did.to_string(),
                None => "_".to_string(),
            };
            let filename = format!("{}.{id}", cert.issuer());
            let handle = match self
                .certificate()
                .and_then(|c| c.resolve(cert.audience().as_ref()))
                .and_then(|c| c.resolve(&subject_segment))
                .and_then(|c| c.resolve(&filename))
            {
                Ok(handle) => handle,
                Err(_) => continue,
            };
            let _ = handle.remove().await;
        }
        Ok(())
    }

    /// Store a delegation's certificates as files for future lookups.
    async fn save(&self, delegation: &P::Delegation) -> Result<(), AuthorizeError> {
        for cert in delegation.certificates() {
            let bytes = cert.encode()?;
            let id = blake3::hash(&bytes).as_bytes().to_base58();

            let audience = cert.audience();
            let subject_segment = match cert.subject() {
                Some(did) => did.to_string(),
                None => "_".to_string(),
            };
            let issuer = cert.issuer();

            // Write to certificate/{audience}/{subject}/{issuer}.{hash}.
            let filename = format!("{issuer}.{id}");
            let file_handle = self
                .certificate()?
                .resolve(audience.as_ref())?
                .resolve(&subject_segment)?
                .resolve(&filename)?;
            // The name is the content's hash, so a file under it that holds
            // these bytes is this certificate: leave it. Rewriting it would
            // rename a new file over the name, and a listing of the
            // directory running meanwhile can miss the entry on some
            // filesystems (btrfs moves a renamed entry), so a delegation
            // saved again would vanish from a concurrent `list`. A file
            // that is absent, or not whole (an older release truncated,
            // then wrote), is written: write_atomic() creates the parent
            // directories, and a reader never sees the file empty.
            if file_handle.read().await.is_ok_and(|stored| stored == bytes) {
                continue;
            }
            file_handle.write_atomic(&bytes).await?;
        }

        Ok(())
    }
}

#[dialog_capability::provider]
impl<P> Provider<Export<P>> for FileSystem
where
    P: Protocol,
    P::Certificate: ConditionalSend + ConditionalSync,
{
    async fn execute(
        &self,
        _input: Capability<Export<P>>,
    ) -> Result<Vec<P::Certificate>, AuthorizeError> {
        CertificateStore::<P>::export(self).await
    }
}

#[dialog_capability::provider]
impl<P> Provider<Forget<P>> for FileSystem
where
    P: Protocol,
    P::Certificate:
        serde::Serialize + for<'de> serde::Deserialize<'de> + ConditionalSend + ConditionalSync,
{
    async fn execute(&self, input: Capability<Forget<P>>) -> Result<(), AuthorizeError> {
        let certificates = &Forget::<P>::of(&input).certificates;
        CertificateStore::<P>::forget(self, certificates).await
    }
}

#[dialog_capability::provider]
impl<P> Provider<Prove<P>> for FileSystem
where
    P: Protocol,
    P::Access: Clone + ConditionalSend + ConditionalSync,
    P::Certificate: Clone + ConditionalSend + ConditionalSync,
    P::Proof: ConditionalSend,
{
    async fn execute(&self, input: Capability<Prove<P>>) -> Result<P::Proof, AuthorizeError> {
        let auth = Prove::<P>::of(&input);
        let mut prove = Prove::new(auth.principal.clone(), auth.access.clone());
        prove.duration = auth.duration;
        CertificateStore::<P>::prove(self, prove).await
    }
}

#[dialog_capability::provider]
impl<P> Provider<Retain<P>> for FileSystem
where
    P: Protocol,
    P::Delegation: ConditionalSend + ConditionalSync,
{
    async fn execute(&self, input: Capability<Retain<P>>) -> Result<(), AuthorizeError> {
        let delegation = &Retain::<P>::of(&input).delegation;
        CertificateStore::<P>::save(self, delegation).await
    }
}
